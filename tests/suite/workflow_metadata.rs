//! Port of tests/Feature/WorkflowMetadataTest.php. PHP records a constructor and a handle snapshot;
//! here a step is built from its inputs and handled with its context, so the snapshot keys are
//! `build` and `handle` (see PARITY.md).

use laravel::db::{self, Driver};
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{
    Context, Decision, Inputs, Invocation, Node, Outcome, Scarlett, Step, StepState, SubjectSlot, Workflow, async_trait,
};
use serde_json::{Value, json};

use crate::common::*;

fn echo(key: &str) -> Node {
    Node::of::<Echo>(key)
}

fn echo_signature() -> Value {
    json!({
        "build": { "parameters": { "value": { "position": 0, "optional": true, "context": false } } },
        "handle": { "parameters": { "context": { "position": 0, "optional": false, "context": true } }, "return_type": "json" },
    })
}

fn payload(value: Value) -> Value {
    json!({ "kind": "value", "payload": value })
}

/// Passes its completion check from the second look on.
struct VerifiedOnSecondLook;

#[async_trait]
impl Step for VerifiedOnSecondLook {
    const NAME: &'static str = "verified-on-second-look";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "second-look-actions");

        Ok(Outcome::Value(json!("2026-10-01T12:00:00+01:00[Europe/Lisbon]")))
    }

    async fn verify(&mut self, context: &Context, _result: &Value) -> laravel::Result<bool> {
        probe::bump(context.workflow_id, "second-look-verifications");

        Ok(probe::count(context.workflow_id, "second-look-verifications") > 1)
    }
}

#[laravel::test(app = crate::common::create)]
async fn stores_optional_labels_without_changing_identities_and_preserves_them_through_replacement(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let plain = scarlett.start(Workflow::new(vec![echo("plain")])).await?;
    let slot = SubjectSlot::new("document", "42", "generation")?;
    let make = || {
        Workflow::new(vec![
            echo("step")
                .title("Normalize")
                .description("Line one\nLine two")
                .canonical("normalize"),
        ])
        .metadata(json!({ "revision": 1 }))
        .title("Generate")
        .description("Generate the document")
        .canonical("document.generate")
    };

    let first = scarlett
        .replace(slot.clone(), async move |_previous| Ok(Some(make())))
        .await?
        .unwrap();
    let second = scarlett
        .replace(slot.clone(), async move |_previous| Ok(Some(make())))
        .await?
        .unwrap();

    assert_ne!(second.id, first.id);
    assert_eq!(status_of(first.id).await, "cancelled");

    let stored = workflow(second.id).await;
    assert_eq!(stored.title.as_deref(), Some("Generate"));
    assert_eq!(stored.description.as_deref(), Some("Generate the document"));
    assert_eq!(stored.canonical.as_deref(), Some("document.generate"));
    assert_eq!(stored.metadata, Some(json!({ "revision": 1 })));

    let labelled = step(second.id, "step").await;
    assert_eq!(step_count(second.id).await, 1);
    assert_eq!(labelled.key, "step");
    assert_eq!(labelled.title.as_deref(), Some("Normalize"));
    assert_eq!(labelled.description.as_deref(), Some("Line one\nLine two"));
    assert_eq!(labelled.canonical.as_deref(), Some("normalize"));

    let unlabelled = workflow(plain.id).await;
    assert_eq!(
        (unlabelled.title, unlabelled.description, unlabelled.canonical),
        (None, None, None)
    );
    let plain_step = step(plain.id, "plain").await;
    assert_eq!(
        (plain_step.title, plain_step.description, plain_step.canonical),
        (None, None, None)
    );
    assert_eq!(plain_step.arguments, None);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn records_signatures_without_building_steps_and_captures_the_actual_inputs_and_context_once(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for values in [json!([]), json!(["one", "two"])] {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<Controlled>("step")
                    .input("name", "step")
                    .input("value", values.clone()),
                echo("untouched"),
            ]))
            .await?;
        let admitted = step(flow.id, "step").await;

        assert!(probe::entries(flow.id, "constructed").is_empty());
        assert_eq!(admitted.arguments, None);
        assert!(!admitted.has_result);
        assert_eq!(
            admitted.signature,
            Some(json!({
                "build": { "parameters": {
                    "name": { "position": 0, "optional": false, "context": false },
                    "mode": { "position": 1, "optional": true, "context": false },
                    "value": { "position": 2, "optional": true, "context": false },
                } },
                "handle": { "parameters": { "context": { "position": 0, "optional": false, "context": true } }, "return_type": "json" },
            }))
        );

        run_step(&scarlett, flow.id, "step").await;

        let ran = step(flow.id, "step").await;
        assert_eq!(ran.state, StepState::Completed);
        assert_eq!(
            probe::entries(flow.id, "constructed"),
            vec![json!(["step", values.clone()])]
        );
        assert_eq!(probe::count(flow.id, "action:step"), 1);
        assert_eq!(
            ran.arguments,
            Some(json!({
                "attempt": admitted.attempt.unwrap().to_string(),
                "build": { "name": payload(json!("step")), "value": payload(values.clone()) },
                "handle": { "context": { "kind": "context" } },
            }))
        );
        assert_eq!(ran.attempt, admitted.attempt);
        assert_eq!(ran.result, Some(values.clone()));
        assert_eq!(step(flow.id, "untouched").await.arguments, None);

        run_step(&scarlett, flow.id, "step").await;
        assert_eq!(step(flow.id, "step").await.arguments, ran.arguments);
        assert_eq!(probe::count(flow.id, "action:step"), 1);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn records_resolved_prerequisite_values_and_preserves_empty_and_falsey_results(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for value in [
        Value::Null,
        json!(false),
        json!(0),
        json!(""),
        json!([]),
        json!({ "answer": 42 }),
    ] {
        let flow = scarlett
            .start(Workflow::new(vec![
                echo("source").input("value", value.clone()),
                echo("target").stage(1).input_from("value", "source"),
            ]))
            .await?;
        let target = step(flow.id, "target").await;
        assert_eq!(target.arguments, None, "{value}");
        assert!(!target.has_result, "{value}");

        run_step(&scarlett, flow.id, "source").await;
        run_step(&scarlett, flow.id, "target").await;

        let target = step(flow.id, "target").await;
        assert_eq!(
            target.inputs["value"],
            json!({ "kind": "result", "step": "source" }),
            "{value}"
        );
        assert_eq!(
            target.arguments.as_ref().unwrap()["build"]["value"],
            payload(value.clone()),
            "{value}"
        );
        assert!(target.has_result, "{value}");
        assert_eq!(target.result.clone().unwrap_or(Value::Null), value, "{value}");
        assert_eq!(status_of(flow.id).await, "completed", "{value}");
    }

    let result_columns = match db::default_connection()?.driver() {
        Driver::Postgres => {
            db::query!(
                "SELECT count(*) FROM information_schema.columns
                 WHERE table_schema = current_schema() AND table_name = 'scarlett_workflows' AND column_name = 'result'"
            )
            .select_one_as::<i64>()
            .await?
        }
        Driver::MySql | Driver::MariaDb => {
            db::query!(
                "SELECT count(*) FROM information_schema.columns
                 WHERE table_schema = DATABASE() AND table_name = 'scarlett_workflows' AND column_name = 'result'"
            )
            .select_one_as::<i64>()
            .await?
        }
        Driver::Sqlite => {
            db::query!("SELECT count(*) FROM pragma_table_info('scarlett_workflows') WHERE name = 'result'")
                .select_one_as::<i64>()
                .await?
        }
    };
    assert_eq!(result_columns, Some(0));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn preserves_the_action_argument_snapshot_across_verification_retries(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = provider()
        .step::<VerifiedOnSecondLook>()
        .configure(|config| config.verification.backoff_seconds = vec![5])
        .build();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<VerifiedOnSecondLook>("date")]))
        .await?;
    let first_attempt = step(flow.id, "date").await.attempt.unwrap();
    assert_eq!(step(flow.id, "date").await.arguments, None);

    run_step(&scarlett, flow.id, "date").await;

    let waiting = step(flow.id, "date").await;
    let snapshot = waiting.arguments.clone();
    assert_eq!(waiting.state, StepState::Queued);
    assert_ne!(waiting.attempt, Some(first_attempt));
    assert_eq!(
        snapshot,
        Some(
            json!({ "attempt": first_attempt.to_string(), "build": {}, "handle": { "context": { "kind": "context" } } })
        )
    );

    app.travel(5.seconds());
    run_step(&scarlett, flow.id, "date").await;

    let done = step(flow.id, "date").await;
    assert_eq!(done.state, StepState::Completed);
    assert_eq!(done.arguments, snapshot);
    assert_eq!(probe::count(flow.id, "second-look-actions"), 1);
    assert_eq!(probe::count(flow.id, "second-look-verifications"), 2);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_obsolete_argument_writes_after_cancellation(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![echo("step")])).await?;
    let claimed = step(flow.id, "step").await;
    let attempt = claimed.attempt.unwrap();
    scarlett.claim(claimed.id, attempt).await?;
    assert_eq!(claimed.arguments, None);

    assert!(scarlett.cancel_workflow(flow.id).await?);

    assert!(
        !scarlett
            .save_arguments(
                claimed.id,
                attempt,
                Invocation::Handle,
                json!({ "value": payload(json!("obsolete")) })
            )
            .await?
    );
    assert_eq!(step(flow.id, "step").await.arguments, None);
    assert_eq!(status_of(flow.id).await, "cancelled");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn preserves_labels_on_qualified_runtime_children(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![echo("parent")])).await?;
    let parent = step(flow.id, "parent").await;
    scarlett.claim(parent.id, parent.attempt.unwrap()).await?;
    assert_eq!(step_count(flow.id).await, 1);

    let children = vec![
        echo("child")
            .title("Child")
            .description("Child description")
            .canonical("child.action"),
    ];
    assert!(
        scarlett
            .decide(
                parent.id,
                parent.attempt.unwrap(),
                Decision::children(Outcome::children(children).result_from("child"))
            )
            .await?
    );

    let stored = children_of(flow.id, "parent").await;
    assert_eq!(stored.len(), 1);
    let child = &stored[0];
    assert_eq!(child.key, format!("{}/child", parent.id));
    assert_eq!(child.title.as_deref(), Some("Child"));
    assert_eq!(child.description.as_deref(), Some("Child description"));
    assert_eq!(child.canonical.as_deref(), Some("child.action"));
    assert_eq!(child.signature, Some(echo_signature()));
    assert_eq!(child.arguments, None);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_a_row_admitted_before_signatures_were_stored_without_losing_engine_data(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![echo("step").input("value", "kept")]))
        .await?;
    let id = step(flow.id, "step").await.id;
    assert_eq!(step(flow.id, "step").await.signature, Some(echo_signature()));

    db::query!("UPDATE scarlett_steps SET signature = NULL, arguments = NULL WHERE id = {id}")
        .update()
        .await?;
    let old = step(flow.id, "step").await;
    assert_eq!((old.signature.clone(), old.arguments.clone()), (None, None));

    run_step(&scarlett, flow.id, "step").await;

    let ran = step(flow.id, "step").await;
    assert_eq!(status_of(flow.id).await, "completed");
    assert!(ran.has_result);
    assert_eq!(ran.result, Some(json!("kept")));
    assert_eq!(ran.signature, None);
    assert_eq!(ran.inputs, old.inputs);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn replaces_snapshots_on_action_retries_without_retaining_arguments_from_an_older_attempt(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.retry.backoff_seconds = vec![0]);

    let flow = scarlett
        .start(Workflow::new(vec![controlled("retry", "throw")]))
        .await?;
    let first_attempt = step(flow.id, "retry").await.attempt.unwrap();

    run_step(&scarlett, flow.id, "retry").await;

    let after_first = step(flow.id, "retry").await;
    let first = after_first.arguments.clone().unwrap();
    assert_eq!(
        first,
        json!({
            "attempt": first_attempt.to_string(),
            "build": { "name": payload(json!("retry")), "mode": payload(json!("throw")) },
            "handle": { "context": { "kind": "context" } },
        })
    );
    let next_attempt = after_first.attempt.unwrap();
    assert_ne!(next_attempt, first_attempt);

    run_step(&scarlett, flow.id, "retry").await;

    let after_second = step(flow.id, "retry").await;
    let second = after_second.arguments.unwrap();
    assert_eq!(second["attempt"], json!(next_attempt.to_string()));
    assert_eq!(second["build"], first["build"]);
    assert!(!after_second.has_result);
    assert_eq!(probe::count(flow.id, "action:retry"), 2);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_claim_that_handle_ran_when_before_settled_the_step(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![controlled("skip", "skip")])).await?;
    let admitted = step(flow.id, "skip").await;
    assert_eq!(admitted.arguments, None);

    run_step(&scarlett, flow.id, "skip").await;

    let skipped = step(flow.id, "skip").await;
    assert_eq!(skipped.state, StepState::Skipped);
    assert_eq!(
        skipped.arguments,
        Some(json!({
            "attempt": admitted.attempt.unwrap().to_string(),
            "build": { "name": payload(json!("skip")), "mode": payload(json!("skip")) },
        }))
    );
    assert!(!skipped.has_result);
    assert_eq!(probe::count(flow.id, "action:skip"), 0);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn records_structured_payloads_without_changing_the_action_values(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let amount = json!({ "minor_units": 125, "currency": "CHF" });

    let flow = scarlett
        .start(Workflow::new(vec![echo("amount").input("value", amount.clone())]))
        .await?;
    assert_eq!(step(flow.id, "amount").await.arguments, None);

    run_step(&scarlett, flow.id, "amount").await;

    let ran = step(flow.id, "amount").await;
    assert_eq!(
        ran.arguments.as_ref().unwrap()["build"]["value"],
        payload(amount.clone())
    );
    assert_eq!(ran.result, Some(amount));
    assert_eq!(ran.state, StepState::Completed);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_a_snapshot_after_lease_expiry_or_replacement_without_changing_the_newer_snapshot(
    app: Application,
) -> laravel::Result<()> {
    for replace in [false, true] {
        let _queue = queue::fake();
        app.freeze_second();
        let scarlett = scarlett();

        let flow = scarlett.start(Workflow::new(vec![echo("step")])).await?;
        let original = step(flow.id, "step").await;
        let attempt = original.attempt.unwrap();
        scarlett.claim(original.id, attempt).await?;

        assert!(
            scarlett
                .save_arguments(
                    original.id,
                    attempt,
                    Invocation::Handle,
                    json!({ "value": payload(json!("original")) })
                )
                .await?
        );

        app.travel((original.execution_options(scarlett.config()).lease_seconds + 1).seconds());

        if replace {
            assert!(scarlett.recover(original.id).await?);
            let current = step(flow.id, "step").await;
            app.travel_to(current.available_at.unwrap());
            scarlett.claim(current.id, current.attempt.unwrap()).await?;
            assert!(
                scarlett
                    .save_arguments(
                        current.id,
                        current.attempt.unwrap(),
                        Invocation::Handle,
                        json!({ "value": payload(json!("replacement")) })
                    )
                    .await?
            );
        }

        let before = step(flow.id, "step").await.arguments.unwrap();
        assert_eq!(
            before["handle"]["value"]["payload"],
            json!(if replace { "replacement" } else { "original" })
        );
        assert!(before.get("attempt").is_some());

        assert!(
            !scarlett
                .save_arguments(
                    original.id,
                    attempt,
                    Invocation::Handle,
                    json!({ "value": payload(json!("obsolete")) })
                )
                .await?
        );
        assert_eq!(
            step(flow.id, "step").await.arguments,
            Some(before),
            "replace: {replace}"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_a_step_with_an_unsupplied_optional_input_executable_and_records_only_what_was_supplied(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett: Scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![echo("defaulted")])).await?;
    assert_eq!(step(flow.id, "defaulted").await.arguments, None);

    run_step(&scarlett, flow.id, "defaulted").await;

    let ran = step(flow.id, "defaulted").await;
    assert_eq!(ran.state, StepState::Completed);
    assert_eq!(ran.arguments.as_ref().unwrap()["build"], json!({}));
    assert_eq!(
        ran.arguments.as_ref().unwrap()["handle"],
        json!({ "context": { "kind": "context" } })
    );
    assert!(ran.has_result);
    assert_eq!(ran.result, Some(Value::Null));

    Ok(())
}
