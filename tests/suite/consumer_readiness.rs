//! Port of tests/Feature/ConsumerReadinessTest.php.

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    Context, Decision, HistoryRecord, Inputs, InvalidArgument, Node, Outcome, Scarlett, Step, StepState, Workflow,
    WorkflowRecord, async_trait, clock,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::common::*;

/// Writes through its claimed context, and falls back to a result on its last attempt.
struct ContextStep {
    built_for: Uuid,
    fail: bool,
}

#[async_trait]
impl Step for ContextStep {
    const NAME: &'static str = "context-step";

    fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            built_for: context.attempt,
            fail: inputs.optional("fail")?.unwrap_or(false),
        })
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        if context.attempt != self.built_for {
            return Err(laravel::Error::msg(
                "Construction and action must share the claimed context.",
            ));
        }
        if self.fail {
            return Err(laravel::Error::msg("Temporary failure"));
        }

        let workflow_id = context.workflow_id;
        let written = context
            .while_current(move || async move {
                let metadata = json!({ "written": true });
                db::query!("UPDATE scarlett_workflows SET metadata = {metadata} WHERE id = {workflow_id}")
                    .update()
                    .await?;

                Ok(())
            })
            .await?;

        Ok(Outcome::Value(json!(written)))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        Ok(if context.can_retry().await? {
            Decision::retry()
        } else {
            Decision::complete(false)
        })
    }
}

fn local() -> Scarlett {
    provider().step::<ContextStep>().build()
}

fn shifted(seconds: i64) -> Timestamp {
    Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap()
}

async fn set_metadata(workflow_id: Uuid, metadata: Value) -> laravel::Result<()> {
    db::query!("UPDATE scarlett_workflows SET metadata = {metadata} WHERE id = {workflow_id}")
        .update()
        .await?;

    Ok(())
}

async fn workflow_count() -> i64 {
    db::query!("SELECT count(*) FROM scarlett_workflows")
        .select_one_as::<i64>()
        .await
        .unwrap()
        .unwrap()
}

#[laravel::test(app = crate::common::create)]
async fn keeps_a_scheduled_root_dormant_until_due_and_immediately_releases_its_known_children(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("root").not_before(shifted(120)),
            ok("child").parent("root"),
        ]))
        .await?;
    assert_eq!(
        states_of(flow.id).await,
        states([("child", "pending"), ("root", "queued")])
    );

    run_step(&scarlett, flow.id, "root").await;
    assert!(probe::counts(flow.id, "action:").is_empty());
    assert!(!scarlett.stalled(Some(flow.id)).await?);

    app.travel(120.seconds());
    run_step(&scarlett, flow.id, "root").await;
    assert_eq!(
        states_of(flow.id).await,
        states([("child", "queued"), ("root", "waitingforchildren")])
    );

    run_step(&scarlett, flow.id, "child").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn waits_for_both_prerequisites_and_a_scheduled_time_and_never_delays_work_already_due(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("first"),
            ok("next").stage(1).not_before(shifted(10)),
        ]))
        .await?;

    app.travel(20.seconds());
    assert_eq!(
        states_of(flow.id).await,
        states([("first", "queued"), ("next", "pending")])
    );

    run_step(&scarlett, flow.id, "first").await;
    assert_eq!(step(flow.id, "next").await.available_at, Some(clock::now()));

    run_step(&scarlett, flow.id, "next").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn snapshots_individual_execution_limits_for_dispatch_retry_heartbeat_and_crash_recovery(
    app: Application,
) -> laravel::Result<()> {
    app.freeze_second();
    let (scarlett, wire) = wired(|_| {});
    let execution = options()
        .worker_timeout(1600)
        .lease_seconds(1700)
        .attempts(2)
        .backoff_seconds(vec![13]);

    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("long", "throw").execution(execution),
            ok("ordinary"),
        ]))
        .await?;
    let long = step(flow.id, "long").await;
    let timeouts: BTreeMap<Uuid, i64> = wire
        .steps
        .lock()
        .unwrap()
        .iter()
        .map(|dispatch| (dispatch.id, dispatch.timeout))
        .collect();
    assert_eq!(timeouts[&long.id], 1600);
    assert_eq!(
        timeouts[&step(flow.id, "ordinary").await.id],
        scarlett.config().worker_timeout
    );

    // The same database under different global settings: the stored snapshot must keep winning.
    let changed = engine(|config| {
        config.lease_seconds = 30;
        config.worker_timeout = 20;
        config.retry.attempts = 8;
    });

    run_step(&changed, flow.id, "long").await;
    let failed_once = step(flow.id, "long").await;
    assert_eq!(failed_once.failures, 1);
    assert_eq!(failed_once.available_at, Some(shifted(13)));

    app.travel(13.seconds());
    let due = step(flow.id, "long").await;
    changed.claim(due.id, due.attempt.unwrap()).await?;
    assert_eq!(step(flow.id, "long").await.lease_until, Some(shifted(1700)));
    assert!(changed.heartbeat(due.id, due.attempt.unwrap()).await?);

    app.travel(1700.seconds());
    assert!(changed.recover(due.id).await?);
    assert_eq!(
        states_of(flow.id).await,
        states([("long", "failed"), ("ordinary", "queued")])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_invalid_execution_options_before_storing_any_workflow(_app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();
    let before = workflow_count().await;

    let error = scarlett
        .start(Workflow::new(vec![
            ok("invalid").execution(options().worker_timeout(30).lease_seconds(30)),
        ]))
        .await
        .unwrap_err();

    assert!(error.is::<InvalidArgument>());
    assert_eq!(
        error.to_string(),
        "The worker timeout must be shorter than the execution lease."
    );
    assert_eq!(workflow_count().await, before);
    fake.assert_nothing_pushed();

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn revokes_an_entire_workflow_including_running_work_without_invoking_its_failure_branches(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            ok("child").parent("parent"),
            ok("rescue").rescues("parent"),
        ]))
        .await?;
    let other = scarlett.start(Workflow::new(vec![ok("untouched")])).await?;
    run_step(&scarlett, flow.id, "parent").await;
    let child = step(flow.id, "child").await;
    let attempt = child.attempt.unwrap();
    scarlett.claim(child.id, attempt).await?;
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("child", "running"),
            ("parent", "waitingforchildren"),
            ("rescue", "pending")
        ])
    );

    assert!(scarlett.cancel_workflow(flow.id).await?);
    assert_eq!(
        states_of(flow.id).await,
        states([("child", "cancelled"), ("parent", "cancelled"), ("rescue", "cancelled")])
    );
    assert!(!scarlett.is_current(child.id, attempt).await?);
    assert!(!scarlett.save_action(child.id, attempt, json!("obsolete")).await?);
    assert!(!scarlett.cancel_workflow(flow.id).await?);
    assert_eq!(states_of(other.id).await, states([("untouched", "queued")]));
    assert_eq!(
        probe::counts(flow.id, "action:"),
        BTreeMap::from([("parent".to_owned(), 1)])
    );
    assert!(workflow(flow.id).await.failures().await?.is_empty());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn hands_the_attempt_context_to_construction_and_action_and_fences_transactional_consumer_writes(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<ContextStep>("write")]))
        .await?;
    let admitted = step(flow.id, "write").await;
    run_step(&scarlett, flow.id, "write").await;

    assert_eq!(workflow(flow.id).await.metadata, Some(json!({ "written": true })));
    let done = step(flow.id, "write").await;
    assert_eq!(done.state, StepState::Completed);
    assert_eq!(done.result, Some(json!(true)));

    let context = scarlett.context(flow.id, admitted.id, admitted.attempt.unwrap(), 0, None);
    let workflow_id = flow.id;
    let written = context
        .while_current(move || async move { set_metadata(workflow_id, json!({ "written": false })).await })
        .await?;
    assert!(!written);
    assert_eq!(workflow(flow.id).await.metadata, Some(json!({ "written": true })));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rolls_back_a_guarded_write_on_exception_and_refuses_an_expired_lease(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let claimed = step(flow.id, "a").await;
    scarlett.claim(claimed.id, claimed.attempt.unwrap()).await?;
    let context = scarlett.context(flow.id, claimed.id, claimed.attempt.unwrap(), 0, None);
    let workflow_id = flow.id;

    let error = context
        .while_current(move || async move {
            set_metadata(workflow_id, json!({ "invalid": true })).await?;

            Err(laravel::Error::msg("Rollback the business write"))
        })
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "Rollback the business write");
    assert_eq!(workflow(flow.id).await.metadata, Some(json!({})));

    // A lease that ends at this very instant is already over.
    let now = clock::now();
    let id = claimed.id;
    db::query!("UPDATE scarlett_steps SET lease_until = {now} WHERE id = {id}")
        .update()
        .await?;

    let written = context
        .while_current(move || async move { set_metadata(workflow_id, json!({ "invalid": true })).await })
        .await?;
    assert!(!written);
    assert_eq!(workflow(flow.id).await.metadata, Some(json!({})));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn finds_workflows_by_explicit_subject_and_deletes_only_selected_settled_history(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(
            Workflow::new(vec![ok("a")])
                .for_subject("document", "42")
                .metadata(json!({ "kind": "review" })),
        )
        .await?;
    let other = scarlett
        .start(Workflow::new(vec![ok("b")]).for_subject("document", "43"))
        .await?;

    let found: Vec<Uuid> = WorkflowRecord::for_subject("document", "42")
        .await?
        .into_iter()
        .map(|workflow| workflow.id)
        .collect();
    assert_eq!(found, vec![flow.id]);

    assert!(!scarlett.delete(flow.id, false).await?);
    assert!(scarlett.cancel_workflow(flow.id).await?);
    assert!(scarlett.delete(flow.id, false).await?);

    assert_eq!(WorkflowRecord::find(flow.id).await?, None);
    assert_eq!(step_count(flow.id).await, 0);
    assert_eq!(status_of(other.id).await, "running");
    assert!(!HistoryRecord::for_step(step(other.id, "b").await.id).await?.is_empty());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn uses_the_individual_retry_budget_to_permit_a_final_attempt_fallback(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<ContextStep>("fallback")
                .input("fail", true)
                .execution(options().attempts(2).backoff_seconds(vec![0])),
            ok("next").stage(1),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "fallback").await;
    assert_eq!(
        states_of(flow.id).await,
        states([("fallback", "queued"), ("next", "pending")])
    );

    run_step(&scarlett, flow.id, "fallback").await;
    assert_eq!(
        states_of(flow.id).await,
        states([("fallback", "completed"), ("next", "queued")])
    );
    assert_eq!(step(flow.id, "fallback").await.result, Some(json!(false)));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn honours_a_separate_verification_budget_without_repeating_the_business_action(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("verify", "verify")
                .execution(options().verification_attempts(2).verification_backoff_seconds(vec![6])),
            ok("rescue").rescues("verify"),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "verify").await;
    let waiting = step(flow.id, "verify").await;
    assert_eq!(waiting.verifications, 1);
    assert_eq!(waiting.failures, 0);
    assert_eq!(waiting.available_at, Some(shifted(6)));
    assert_eq!(waiting.finished_at, None);

    app.travel(6.seconds());
    run_step(&scarlett, flow.id, "verify").await;

    assert_eq!(
        states_of(flow.id).await,
        states([("rescue", "queued"), ("verify", "failed")])
    );
    assert_eq!(
        probe::counts(flow.id, "action:"),
        BTreeMap::from([("verify".to_owned(), 1)])
    );
    assert_eq!(step(flow.id, "verify").await.finished_at, Some(clock::now()));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn activates_durable_failure_handling_after_an_expired_final_attempt_without_reconstructing_the_failed_step(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("action").execution(options().attempts(1)),
            ok("resolver").rescues("action"),
        ]))
        .await?;
    let action = step(flow.id, "action").await;
    scarlett.claim(action.id, action.attempt.unwrap()).await?;
    let now = clock::now();
    let id = action.id;
    db::query!("UPDATE scarlett_steps SET lease_until = {now} WHERE id = {id}")
        .update()
        .await?;
    assert_eq!(
        states_of(flow.id).await,
        states([("action", "running"), ("resolver", "pending")])
    );

    assert!(scarlett.recover(action.id).await?);
    assert_eq!(
        states_of(flow.id).await,
        states([("action", "failed"), ("resolver", "queued")])
    );

    run_step(&scarlett, flow.id, "resolver").await;
    assert_eq!(
        probe::counts(flow.id, "action:"),
        BTreeMap::from([("resolver".to_owned(), 1)])
    );
    assert_eq!(probe::entries(flow.id, "constructed"), vec![json!(["resolver", null])]);
    assert_eq!(status_of(flow.id).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn requires_explicit_permission_to_revoke_an_individual_running_step(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a"), ok("b")])).await?;
    let running = step(flow.id, "a").await;
    scarlett.claim(running.id, running.attempt.unwrap()).await?;

    assert!(!scarlett.cancel(running.id, false).await?);
    assert_eq!(step(flow.id, "a").await.state, StepState::Running);
    assert!(scarlett.cancel(running.id, true).await?);
    assert_eq!(states_of(flow.id).await, states([("a", "cancelled"), ("b", "queued")]));
    assert!(!scarlett.heartbeat(running.id, running.attempt.unwrap()).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_allow_consumer_input_to_impersonate_the_execution_context(_app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();

    let error = scarlett
        .start(Workflow::new(vec![ok("context").input("context", Value::Null)]))
        .await
        .unwrap_err();

    assert!(error.is::<InvalidArgument>());
    assert_eq!(error.to_string(), "Unknown input context for context.");
    fake.assert_nothing_pushed();

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_incomplete_subjects_and_non_json_metadata_before_admission(_app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();
    let before = workflow_count().await;

    let mut type_only = Workflow::new(vec![ok("a")]);
    type_only.subject_type = Some("record".to_owned());
    let mut id_only = Workflow::new(vec![ok("a")]);
    id_only.subject_id = Some("1".to_owned());

    let rows = [
        (
            type_only,
            "A workflow subject requires both its type and its identifier.",
        ),
        (id_only, "A workflow subject requires both its type and its identifier."),
        (
            Workflow::new(vec![ok("a")]).for_subject("", "1"),
            "Workflow subject values must not be empty.",
        ),
        (
            Workflow::new(vec![ok("a")]).metadata(json!("not an object")),
            "Workflow metadata accepts JSON values only.",
        ),
    ];

    for (definition, message) in rows {
        let error = scarlett.start(definition).await.unwrap_err();
        assert!(error.is::<InvalidArgument>(), "{message}");
        assert_eq!(error.to_string(), message);
    }

    assert_eq!(workflow_count().await, before);
    fake.assert_nothing_pushed();

    Ok(())
}
