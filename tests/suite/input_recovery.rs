//! Port of tests/Feature/InputRecoveryTest.php. Rust steps have no service or model inputs, so a
//! failing preparation is a step whose `build` fails or whose result input cannot be read.

use std::fmt;

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    Context, InputExceptionHandler, Inputs, InvalidArgument, Node, Outcome, RecordNotFound, Scarlett, Step, StepState,
    Workflow, async_trait, clock,
};
use serde_json::{Value, json};

use crate::common::*;

#[derive(Debug)]
struct ConsumerTerminal;

impl fmt::Display for ConsumerTerminal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Consumer terminal failure.")
    }
}

impl std::error::Error for ConsumerTerminal {}

/// Fails while it is built, depending on its mode and on how often it was built before.
struct Preparing(String);

#[async_trait]
impl Step for Preparing {
    const NAME: &'static str = "preparing";

    fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        let mode: String = inputs.get("mode")?;
        probe::bump(context.workflow_id, "prepare-calls");
        let calls = probe::count(context.workflow_id, "prepare-calls");

        match mode.as_str() {
            "first-fails" if calls == 1 => Err(laravel::Error::msg("Temporary constructor failure.")),
            "after-first" if calls > 1 => Err(laravel::Error::msg("Temporary service outage.")),
            "always-fails" => Err(laravel::Error::msg("Still unavailable.")),
            "invalid" => Err(InvalidArgument("Invalid input.".to_owned()).into()),
            "not-found" => Err(RecordNotFound("Order").into()),
            "consumer" => Err(ConsumerTerminal.into()),
            _ => Ok(Self(mode)),
        }
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "prepare-actions");

        Ok(Outcome::Value(json!(42)))
    }

    async fn verify(&mut self, _context: &Context, _result: &Value) -> laravel::Result<bool> {
        Ok(self.0 != "after-first")
    }
}

/// Returns every input it was given.
struct Collect(Value);

#[async_trait]
impl Step for Collect {
    const NAME: &'static str = "collect";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(Value::Object(inputs.0.clone())))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(self.0.clone()))
    }
}

fn local(handler: Option<InputExceptionHandler>) -> Scarlett {
    let provider = provider().step::<Preparing>().step::<Collect>().configure(|config| {
        config.retry.attempts = 2;
        config.retry.backoff_seconds = vec![7];
        config.verification.attempts = 2;
        config.verification.backoff_seconds = vec![3];
    });

    match handler {
        Some(handler) => provider.input_exception_handler(handler).build(),
        None => provider.build(),
    }
}

fn preparing(key: &str, mode: &str) -> Node {
    Node::of::<Preparing>(key).input("mode", mode)
}

#[laravel::test(app = crate::common::create)]
async fn recovers_temporary_preparation_failures_after_the_configured_wait_without_running_the_action_early(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(None);

    let flow = scarlett
        .start(Workflow::new(vec![
            preparing("recover", "first-fails"),
            ok("next").stage(1),
        ]))
        .await?;
    let id = flow.id;
    assert_eq!(
        states_of(id).await,
        states([("next", "pending"), ("recover", "queued")])
    );

    run_step(&scarlett, id, "recover").await;

    let waiting = step(id, "recover").await;
    assert_eq!(waiting.state, StepState::Queued);
    assert_eq!(waiting.failures, 1);
    assert_eq!(waiting.error.as_deref(), Some("Temporary constructor failure."));
    assert_eq!(
        waiting.available_at,
        Some(Timestamp::from_microsecond(clock::now().as_microsecond() + 7_000_000).unwrap())
    );
    assert_eq!(probe::count(id, "prepare-actions"), 0);
    assert!(probe::entries(id, "constructed").is_empty());

    run_step(&scarlett, id, "recover").await;
    assert_eq!(probe::count(id, "prepare-calls"), 1);

    app.travel(7.seconds());
    run_step(&scarlett, id, "recover").await;

    assert_eq!(
        states_of(id).await,
        states([("next", "queued"), ("recover", "completed")])
    );
    assert_eq!(step(id, "recover").await.result, Some(json!(42)));

    run_step(&scarlett, id, "next").await;
    assert_eq!(status_of(id).await, "completed");
    assert_eq!(probe::count(id, "prepare-actions"), 1);
    assert_eq!(probe::counts(id, "action:"), [("next".to_owned(), 1)].into());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn exhausts_preparation_retries_and_cancels_only_dependent_work(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(None);

    let flow = scarlett
        .start(Workflow::new(vec![
            preparing("recover", "always-fails"),
            ok("next").stage(1),
            ok("beside"),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "recover").await;
    assert_eq!(
        states_of(id).await,
        states([("beside", "queued"), ("next", "pending"), ("recover", "queued")])
    );

    app.travel(7.seconds());
    run_step(&scarlett, id, "recover").await;

    assert_eq!(
        states_of(id).await,
        states([("beside", "queued"), ("next", "cancelled"), ("recover", "failed")])
    );
    let failed = step(id, "recover").await;
    assert_eq!(failed.failures, 2);
    assert_eq!(failed.error.as_deref(), Some("Still unavailable."));
    assert_eq!(probe::count(id, "prepare-actions"), 0);
    assert!(probe::counts(id, "action:").is_empty());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn fails_invalid_or_missing_inputs_without_retrying(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(None);

    for (mode, message) in [
        ("invalid", "Invalid input."),
        ("not-found", "No query results for Order."),
    ] {
        let flow = scarlett
            .start(Workflow::new(vec![preparing("invalid", mode), ok("healthy")]))
            .await?;
        let id = flow.id;
        assert_eq!(
            states_of(id).await,
            states([("healthy", "queued"), ("invalid", "queued")])
        );

        run_step(&scarlett, id, "invalid").await;
        run_step(&scarlett, id, "healthy").await;

        assert_eq!(
            states_of(id).await,
            states([("healthy", "completed"), ("invalid", "failed")]),
            "{mode}"
        );
        let failed = step(id, "invalid").await;
        assert_eq!(failed.failures, 0, "{mode}");
        assert_eq!(failed.error.as_deref(), Some(message), "{mode}");
        assert_eq!(probe::counts(id, "action:"), [("healthy".to_owned(), 1)].into());
        assert_eq!(probe::count(id, "prepare-actions"), 0);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn honors_configured_terminal_input_error_types(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    let terminal = local(Some(InputExceptionHandler::new().terminal::<ConsumerTerminal>()));
    let flow = terminal
        .start(Workflow::new(vec![preparing("invalid", "consumer")]))
        .await?;
    run_step(&terminal, flow.id, "invalid").await;

    assert_eq!(states_of(flow.id).await, states([("invalid", "failed")]));
    assert_eq!(step(flow.id, "invalid").await.failures, 0);
    assert_eq!(
        step(flow.id, "invalid").await.error.as_deref(),
        Some("Consumer terminal failure.")
    );

    // Without that type on the list the same error spends the retry budget instead.
    let retrying = local(None);
    let flow = retrying
        .start(Workflow::new(vec![preparing("invalid", "consumer")]))
        .await?;
    run_step(&retrying, flow.id, "invalid").await;

    assert_eq!(states_of(flow.id).await, states([("invalid", "queued")]));
    assert_eq!(step(flow.id, "invalid").await.failures, 1);

    // A handler with no terminal types retries even the default terminal ones.
    let lenient = local(Some(InputExceptionHandler::retrying()));
    let flow = lenient
        .start(Workflow::new(vec![preparing("invalid", "invalid")]))
        .await?;
    run_step(&lenient, flow.id, "invalid").await;

    assert_eq!(states_of(flow.id).await, states([("invalid", "queued")]));
    assert_eq!(step(flow.id, "invalid").await.failures, 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn uses_the_verification_budget_for_preparation_failures_after_an_action_was_saved(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(None);

    let flow = scarlett
        .start(Workflow::new(vec![preparing("verify", "after-first")]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "verify").await;
    let saved = step(id, "verify").await;
    assert!(saved.action_completed);
    assert_eq!(saved.verifications, 1);

    app.travel(3.seconds());
    run_step(&scarlett, id, "verify").await;

    let failed = step(id, "verify").await;
    assert_eq!(failed.state, StepState::Failed);
    assert_eq!(failed.verifications, 2);
    assert_eq!(failed.failures, 0);
    assert_eq!(failed.error.as_deref(), Some("Temporary service outage."));
    assert_eq!(probe::count(id, "prepare-actions"), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn resolves_several_result_inputs_beside_literals(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(None);
    let log = QueryLog::install();

    let echo = |key: &str| Node::of::<Echo>(key).input("value", key);
    let flow = scarlett
        .start(Workflow::new(vec![
            echo("one"),
            echo("two"),
            echo("three"),
            Node::of::<Collect>("join")
                .stage(1)
                .input_from("a", "one")
                .input_from("b", "two")
                .input_from("c", "three")
                .input("d", json!({ "literal": [1, null] })),
            Node::of::<Collect>("literal-only")
                .stage(1)
                .input("d", json!({ "literal": "only" })),
        ]))
        .await?;
    let id = flow.id;

    for key in ["one", "two", "three"] {
        run_step(&scarlett, id, key).await;
    }

    // Resolving three FromResult bindings hits scarlett_steps exactly once with IN (...).
    log.start();
    run_step(&scarlett, id, "join").await;
    let join_lookups: Vec<String> = log
        .stop()
        .into_iter()
        .filter(|sql| sql.starts_with("select key, has_result, result from scarlett_steps"))
        .collect();
    assert_eq!(join_lookups.len(), 1, "{join_lookups:?}");

    // Resolving only literal inputs issues zero result-source lookups.
    log.start();
    run_step(&scarlett, id, "literal-only").await;
    let literal_lookups: Vec<String> = log
        .stop()
        .into_iter()
        .filter(|sql| sql.starts_with("select key, has_result, result from scarlett_steps"))
        .collect();
    assert_eq!(literal_lookups.len(), 0, "{literal_lookups:?}");

    assert_eq!(status_of(id).await, "completed");
    assert_eq!(
        step(id, "join").await.result,
        Some(json!({ "a": "one", "b": "two", "c": "three", "d": { "literal": [1, null] } }))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn fails_a_step_whose_result_source_is_missing_or_produced_nothing(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(None);

    // Missing: the stored binding names a step the workflow does not have.
    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("pending").input("value", "x"),
            Node::of::<Collect>("join").stage(1).input_from("a", "pending"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "pending").await;
    let join = step(flow.id, "join").await;
    let rewritten: Value = serde_json::from_str(&join.inputs.to_string().replace("\"pending\"", "\"ghost\""))?;
    let join_id = join.id;
    db::query!("UPDATE scarlett_steps SET inputs = {rewritten} WHERE id = {join_id}")
        .update()
        .await?;
    assert_ne!(step(flow.id, "join").await.inputs, join.inputs);

    run_step(&scarlett, flow.id, "join").await;
    let failed = step(flow.id, "join").await;
    assert_eq!(failed.state, StepState::Failed);
    assert_eq!(failed.failures, 0);
    assert_eq!(failed.error.as_deref(), Some("No query results for StepRecord."));

    // Unproduced: a rescue reads the result of the failed step it rescues.
    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("owner", "fail"),
            Node::of::<Collect>("join").rescues("owner").input_from("a", "owner"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "owner").await;
    run_step(&scarlett, flow.id, "join").await;

    let failed = step(flow.id, "join").await;
    assert_eq!(failed.state, StepState::Failed);
    assert_eq!(failed.failures, 0);
    assert_eq!(failed.error.as_deref(), Some("Step owner did not produce a result."));

    Ok(())
}
