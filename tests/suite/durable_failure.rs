//! Port of tests/Feature/DurableFailureTest.php: failure hooks as durable, leased, retried work.

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    Decision, Dispatch, ExecuteFailure, FailureCause, FailureRecord, FailureStatus, Node, Scarlett, SubjectSlot,
    Transport, Workflow, WorkflowRecord, async_trait, clock,
};
use serde_json::{Value, json};

use crate::common::*;

async fn failure_flow(scarlett: &Scarlett, mode: &str, attempts: i64) -> WorkflowRecord {
    scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("action")
                .input("name", "action")
                .input("mode", mode)
                .execution(
                    options()
                        .attempts(attempts)
                        .backoff_seconds(vec![3])
                        .verification_attempts(1),
                ),
        ]))
        .await
        .unwrap()
}

async fn handle_failure(scarlett: &Scarlett, step_id: Uuid) -> FailureRecord {
    let failure = FailureRecord::for_step(step_id)
        .await
        .unwrap()
        .expect("the step has no failure hook");
    scarlett
        .run_failure(failure.id, failure.attempt.unwrap_or_else(Uuid::nil))
        .await
        .unwrap();

    FailureRecord::find(failure.id).await.unwrap().unwrap()
}

async fn recorded_failures(workflow_id: Uuid) -> Vec<Value> {
    workflow(workflow_id)
        .await
        .metadata
        .and_then(|metadata| metadata.get("failures").cloned())
        .and_then(|failures| failures.as_array().cloned())
        .unwrap_or_default()
}

fn names(failures: &[Value]) -> Vec<&str> {
    failures
        .iter()
        .map(|failure| failure["name"].as_str().unwrap())
        .collect()
}

fn plus(timestamp: Timestamp, seconds: i64) -> Timestamp {
    Timestamp::from_microsecond(timestamp.as_microsecond() + seconds * 1_000_000).unwrap()
}

#[laravel::test(app = crate::common::create)]
async fn failure_jobs_carry_the_owner_steps_worker_timeout(app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.worker_timeout = 37);

    let flow = failure_flow(&scarlett, "fail", 1).await;
    run_step(&scarlett, flow.id, "action").await;

    let pushed = fake.pushed::<ExecuteFailure>();
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].job().timeout, 37);

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("action")
                .input("name", "action")
                .input("mode", "fail")
                .execution(options().worker_timeout(11)),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "action").await;

    assert_eq!(fake.pushed::<ExecuteFailure>()[1].job().timeout, 11);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn extends_only_a_current_failure_lease_and_rejects_stale_expired_and_cancelled_heartbeats(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "fail", 1).await;
    run_step(&scarlett, flow.id, "action").await;
    let failure = failure_of(flow.id, "action").await.unwrap();
    let attempt = failure.attempt.unwrap();
    let fresh = async || FailureRecord::find(failure.id).await.unwrap().unwrap();

    assert_eq!(
        scarlett
            .claim_failure(failure.id, attempt)
            .await?
            .map(|claimed| claimed.id),
        Some(failure.id)
    );
    let original_lease = fresh().await.lease_until.unwrap();
    assert_eq!(original_lease, plus(clock::now(), scarlett.config().lease_seconds));

    app.travel(10.seconds());
    let context = scarlett.context(flow.id, failure.step_id, attempt, 0, Some(failure.id));
    assert!(context.heartbeat().await?);
    assert_eq!(fresh().await.lease_until, Some(plus(original_lease, 10)));

    let before = fresh().await;
    let stale = scarlett.context(flow.id, failure.step_id, laravel::str::uuid(), 0, Some(failure.id));
    assert!(!stale.heartbeat().await?);
    assert_eq!(fresh().await, before);

    app.travel(300.seconds());
    assert!(!context.heartbeat().await?);
    assert_eq!(fresh().await, before);

    assert!(scarlett.cancel_workflow(flow.id).await?);
    let cancelled = fresh().await;
    assert!(!context.heartbeat().await?);
    assert_eq!(cancelled.status, FailureStatus::Cancelled);
    assert_eq!(fresh().await, cancelled);

    let missing = scarlett.context(flow.id, failure.step_id, attempt, 0, Some(laravel::str::uuid()));
    assert!(!missing.heartbeat().await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn durably_handles_terminal_origins_with_a_stable_cause_and_useful_reason_exactly_once_per_claimed_attempt(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let cases = [
        ("fail", "decided", "A useful failure reason."),
        ("stop", "decided", "A useful stop reason."),
        ("classified", "decided", "Readable explanation."),
        ("throw", "budget_exhausted", "test failure"),
        ("lost", "attempt_lost", "Execution lease expired."),
        ("verify", "budget_exhausted", "Completion verification did not pass."),
        ("handler-crash", "handler_crashed", "Handler crashed."),
        ("redacted", "decided", "RuntimeException (details withheld)"),
    ];

    for (mode, cause, reason) in cases {
        let flow = failure_flow(&scarlett, mode, 1).await;
        let action = step(flow.id, "action").await;
        assert!(FailureRecord::for_step(action.id).await?.is_none());

        if mode == "lost" {
            scarlett.claim(action.id, action.attempt.unwrap()).await?;
            app.travel(300.seconds());
            scarlett.resume(Some(flow.id)).await?;
        } else {
            run_step(&scarlett, flow.id, "action").await;
        }

        assert_eq!(step(flow.id, "action").await.error.as_deref(), Some(reason), "{mode}");
        assert_eq!(workflow(flow.id).await.finished_at, None, "{mode}");

        let failure = handle_failure(&scarlett, action.id).await;
        scarlett.run_failure(failure.id, failure.attempt.unwrap()).await?;

        assert_eq!(failure.status, FailureStatus::Completed, "{mode}");
        assert_eq!(failure.cause.as_str(), cause, "{mode}");
        assert_eq!(probe::count(flow.id, "hook"), 1, "{mode}");
        assert_eq!(
            recorded_failures(flow.id).await,
            vec![
                json!({ "cause": cause, "fallback": false, "id": failure.id.to_string(), "name": "action", "reason": reason })
            ],
            "{mode}"
        );
        assert_eq!(status_of(flow.id).await, "failed", "{mode}");
        assert!(workflow(flow.id).await.finished_at.is_some(), "{mode}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn stores_the_reason_the_exception_handler_chose_when_a_step_retries(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "redacted", 2).await;
    let before = step(flow.id, "action").await;
    assert_eq!(before.state.as_str(), "queued");
    assert_eq!(before.failures, 0);
    assert_eq!(before.error, None);

    run_step(&scarlett, flow.id, "action").await;

    let after = step(flow.id, "action").await;
    assert_eq!(after.state.as_str(), "queued");
    assert_eq!(after.failures, 1);
    assert_eq!(after.error.as_deref(), Some("RuntimeException (details withheld)"));

    let history = scarlett::HistoryRecord::for_step(after.id).await?;
    assert!(
        history
            .iter()
            .all(|row| { !row.reason.as_deref().unwrap_or_default().contains("Private words") })
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_failure_handling_from_stored_identifiers_when_original_construction_cannot_succeed(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "success", 1).await;
    let action = step(flow.id, "action").await;
    probe::set(flow.id, "construction_throws", true);

    run_step(&scarlett, flow.id, "action").await;
    assert_eq!(
        step(flow.id, "action").await.error.as_deref(),
        Some("Construction unavailable.")
    );

    let failure = handle_failure(&scarlett, action.id).await;
    let recorded = recorded_failures(flow.id).await;

    assert_eq!(failure.status, FailureStatus::Completed);
    assert_eq!(failure.cause, FailureCause::BudgetExhausted);
    assert_eq!(recorded[0]["fallback"], json!(true));
    assert_eq!(recorded[0]["name"], json!("action"));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn recovers_a_lost_hook_attempt_and_rejects_its_stale_guarded_writes(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "fail", 2).await;
    run_step(&scarlett, flow.id, "action").await;
    let action = step(flow.id, "action").await;
    let failure = failure_of(flow.id, "action").await.unwrap();
    let attempt = failure.attempt.unwrap();

    scarlett.claim_failure(failure.id, attempt).await?;
    let context = scarlett.context(flow.id, action.id, attempt, 0, Some(failure.id));
    assert!(context.is_current().await?);

    app.travel(300.seconds());
    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);
    assert!(!context.is_current().await?);
    assert!(
        !context
            .while_current(|| async { Err(laravel::Error::msg("stale write")) })
            .await?
    );

    let retried = failure_of(flow.id, "action").await.unwrap();
    assert_eq!(retried.status, FailureStatus::Queued);
    assert_eq!(retried.error.as_deref(), Some("Failure execution lease expired."));
    assert_eq!(retried.available_at, Some(plus(clock::now(), 3)));
    assert_ne!(retried.attempt, Some(attempt));

    app.travel(3.seconds());
    let completed = handle_failure(&scarlett, action.id).await;

    assert_eq!(completed.status, FailureStatus::Completed);
    assert_eq!(completed.failures, 1);
    assert_eq!(recorded_failures(flow.id).await.len(), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_child_failure_hooks_before_their_parent_and_preserves_rescue_behavior(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("parent").input("name", "parent"),
            Node::of::<FailureAware>("child")
                .parent("parent")
                .input("name", "child")
                .input("mode", "fail"),
            ok("rescue").rescues("parent"),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "parent").await;
    run_step(&scarlett, flow.id, "child").await;
    let parent = step(flow.id, "parent").await;
    let child = step(flow.id, "child").await;

    assert_eq!(
        failure_of(flow.id, "parent").await.unwrap().status,
        FailureStatus::Pending
    );
    assert_eq!(
        failure_of(flow.id, "child").await.unwrap().status,
        FailureStatus::Queued
    );
    assert_eq!(states_of(flow.id).await["rescue"], "queued");

    // The parent's hook cannot be claimed while the child's hook is unfinished.
    scarlett
        .run_failure(failure_of(flow.id, "parent").await.unwrap().id, Uuid::nil())
        .await?;
    assert_eq!(probe::count(flow.id, "hook"), 0);

    handle_failure(&scarlett, child.id).await;
    assert_eq!(
        failure_of(flow.id, "parent").await.unwrap().status,
        FailureStatus::Queued
    );
    handle_failure(&scarlett, parent.id).await;
    run_step(&scarlett, flow.id, "rescue").await;

    let recorded = recorded_failures(flow.id).await;
    assert_eq!(names(&recorded), vec!["child", "parent"]);
    assert_eq!(recorded[1]["cause"], json!("child_failed"));
    assert_eq!(status_of(flow.id).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn retries_hook_errors_within_their_own_budget_and_protects_unfinished_failure_history(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "fail", 2).await;
    run_step(&scarlett, flow.id, "action").await;
    let action = step(flow.id, "action").await;

    assert!(!scarlett.delete(flow.id, false).await?);

    probe::set(flow.id, "hook_throws", true);
    let first = handle_failure(&scarlett, action.id).await;
    assert_eq!(first.status, FailureStatus::Queued);
    assert_eq!(first.failures, 1);
    assert_eq!(first.error.as_deref(), Some("Temporary hook error."));
    assert_eq!(first.available_at, Some(plus(clock::now(), 3)));

    // Too early: the retry is not due yet.
    assert_eq!(handle_failure(&scarlett, action.id).await.status, FailureStatus::Queued);
    assert_eq!(probe::count(flow.id, "hook"), 1);

    app.travel(3.seconds());
    assert_eq!(handle_failure(&scarlett, action.id).await.status, FailureStatus::Failed);
    assert_eq!(probe::count(flow.id, "hook"), 2);
    assert_eq!(
        step(flow.id, "action").await.error.as_deref(),
        Some("A useful failure reason.")
    );
    assert_eq!(status_of(flow.id).await, "failed");

    assert!(scarlett.delete(flow.id, false).await?);
    assert!(FailureRecord::for_step(action.id).await?.is_none());
    assert!(WorkflowRecord::find(flow.id).await?.is_none());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn stores_a_database_error_from_a_failure_hook_without_the_text_it_quotes(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "fail", 2).await;
    run_step(&scarlett, flow.id, "action").await;
    let action = step(flow.id, "action").await;
    probe::set(flow.id, "hook_db_error", true);

    assert_eq!(failure_of(flow.id, "action").await.unwrap().error, None);

    let failure = handle_failure(&scarlett, action.id).await;

    assert_eq!(failure.status, FailureStatus::Queued);
    assert_eq!(
        failure.error.as_deref(),
        Some(
            format!(
                "Database error [SQLSTATE {}] (details in the application log)",
                expected_duplicate_sqlstate()
            )
            .as_str()
        )
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_panicking_failure_hook_is_retried_like_an_error(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "fail", 2).await;
    run_step(&scarlett, flow.id, "action").await;
    probe::set(flow.id, "hook_panics", true);

    let failure = handle_failure(&scarlett, step(flow.id, "action").await.id).await;

    assert_eq!(failure.status, FailureStatus::Queued);
    assert_eq!(failure.error.as_deref(), Some("Hook panicked."));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn never_invokes_failure_hooks_for_cancelled_skipped_or_successfully_completed_work(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for mode in ["cancel", "skip", "success"] {
        let flow = failure_flow(&scarlett, mode, 1).await;
        let action = step(flow.id, "action").await;

        if mode == "cancel" {
            scarlett.cancel_workflow(flow.id).await?;
        } else {
            run_step(&scarlett, flow.id, "action").await;
        }

        assert!(FailureRecord::for_step(action.id).await?.is_none(), "{mode}");
        assert_eq!(probe::count(flow.id, "hook"), 0, "{mode}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn uses_persisted_literals_when_an_input_can_no_longer_be_resolved(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    // The rescue binds the result of the step it rescues, which failed and so never produced one.
    let flow = scarlett
        .start(
            Workflow::new(vec![
                controlled("owner", "fail"),
                Node::of::<FailureAware>("action")
                    .rescues("owner")
                    .input("name", "persisted-id")
                    .input_from("value", "owner"),
            ])
            .for_subject("test", "retained-id")
            .metadata(json!({ "retained": true })),
        )
        .await?;

    run_step(&scarlett, flow.id, "owner").await;
    run_step(&scarlett, flow.id, "action").await;

    let action = step(flow.id, "action").await;
    assert_eq!(action.state.as_str(), "failed");
    assert_eq!(action.error.as_deref(), Some("Step owner did not produce a result."));

    let failure = handle_failure(&scarlett, action.id).await;
    let recorded = recorded_failures(flow.id).await;

    assert_eq!(failure.status, FailureStatus::Completed);
    assert_eq!(failure.cause, FailureCause::InputResolution);
    assert_eq!(failure.snapshot["subject_id"], json!("retained-id"));
    assert_eq!(failure.snapshot["subject_type"], json!("test"));
    assert_eq!(failure.snapshot["metadata"], json!({ "retained": true }));
    assert_eq!(recorded[0]["name"], json!("persisted-id"));
    assert_eq!(recorded[0]["fallback"], json!(true));
    assert_eq!(workflow(flow.id).await.metadata.unwrap()["retained"], json!(true));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn records_a_diagnostic_instead_of_silently_discarding_an_unavailable_instance_only_handler(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("owner", "fail"),
            Node::of::<InstanceFailure>("action")
                .rescues("owner")
                .input("name", "id")
                .input_from("value", "owner")
                .execution(options().attempts(1)),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "owner").await;
    run_step(&scarlett, flow.id, "action").await;
    let failure = handle_failure(&scarlett, step(flow.id, "action").await.id).await;

    assert_eq!(failure.status, FailureStatus::Failed);
    assert_eq!(
        failure.error.as_deref(),
        Some(
            "Cannot restore the step for failure handling. Implement on_failure_without_instance using persisted identifiers."
        )
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn still_settles_missing_step_types_and_preserves_a_recoverable_failure_diagnostic(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "success", 1).await;
    let action = step(flow.id, "action").await;
    let step_id = action.id;
    db::query!("UPDATE scarlett_steps SET class = 'deleted-consumer-step' WHERE id = {step_id}")
        .update()
        .await?;

    run_step(&scarlett, flow.id, "action").await;

    let failed = step(flow.id, "action").await;
    assert_eq!(failed.state.as_str(), "failed");
    assert_eq!(
        failed.error.as_deref(),
        Some("deleted-consumer-step must be a registered Scarlett step.")
    );

    let failure = handle_failure(&scarlett, step_id).await;
    assert_eq!(failure.status, FailureStatus::Failed);
    assert_eq!(failure.cause, FailureCause::InputResolution);
    assert_eq!(
        failure.error.as_deref(),
        Some("deleted-consumer-step must be a registered Scarlett step.")
    );
    assert_eq!(status_of(flow.id).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn holds_the_parent_hook_until_an_already_running_sibling_and_its_hook_settle(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("parent").input("name", "parent"),
            Node::of::<FailureAware>("first")
                .parent("parent")
                .input("name", "first")
                .input("mode", "fail"),
            Node::of::<FailureAware>("later")
                .parent("parent")
                .input("name", "later"),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "parent").await;
    let later = step(flow.id, "later").await;
    let later_attempt = later.attempt.unwrap();
    scarlett.claim(later.id, later_attempt).await?;

    run_step(&scarlett, flow.id, "first").await;
    handle_failure(&scarlett, step(flow.id, "first").await.id).await;

    let parent = step(flow.id, "parent").await;
    assert_eq!(parent.state.as_str(), "waitingforchildren");
    assert!(FailureRecord::for_step(parent.id).await?.is_none());

    assert!(
        scarlett
            .decide(later.id, later_attempt, Decision::stop().reason("Later child stopped."))
            .await?
    );
    assert_eq!(step(flow.id, "parent").await.state.as_str(), "failed");
    assert_eq!(
        failure_of(flow.id, "parent").await.unwrap().status,
        FailureStatus::Pending
    );

    handle_failure(&scarlett, later.id).await;
    handle_failure(&scarlett, parent.id).await;

    assert_eq!(
        names(&recorded_failures(flow.id).await),
        vec!["first", "later", "parent"]
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn restores_hook_ownership_after_a_replacement_veto_and_revokes_it_after_replacement_commits(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let slot = SubjectSlot::new("test", unique("id"), "current")?;

    let flow = scarlett
        .replace(slot.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![
                Node::of::<FailureAware>("action")
                    .input("name", "action")
                    .input("mode", "fail"),
            ])))
        })
        .await?
        .unwrap();

    run_step(&scarlett, flow.id, "action").await;
    let failure = failure_of(flow.id, "action").await.unwrap();
    let attempt = failure.attempt.unwrap();
    scarlett.claim_failure(failure.id, attempt).await?;

    let context = scarlett.context(flow.id, failure.step_id, attempt, 0, Some(failure.id));
    assert!(context.can_retry().await?);
    assert!(context.heartbeat().await?);

    let inside = context.clone();
    let vetoed = scarlett
        .replace(slot.clone(), async move |_previous| {
            assert!(
                !inside
                    .while_current(|| async { Err(laravel::Error::msg("revoked")) })
                    .await?
            );

            Ok(None)
        })
        .await?;
    assert!(vetoed.is_none());
    assert!(context.while_current(|| async { Ok(()) }).await?);

    let replacement = scarlett
        .replace(slot.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![ok("next")])))
        })
        .await?
        .unwrap();

    assert!(
        !context
            .while_current(|| async { Err(laravel::Error::msg("revoked")) })
            .await?
    );
    assert_eq!(
        FailureRecord::find(failure.id).await?.unwrap().status,
        FailureStatus::Cancelled
    );
    assert_eq!(scarlett.current(&slot).await?, Some(replacement.id));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn recovers_missing_failure_delivery_without_duplicating_the_durable_record(
    app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "fail", 1).await;
    run_step(&scarlett, flow.id, "action").await;
    let failure = failure_of(flow.id, "action").await.unwrap();
    let failure_id = failure.id;

    assert_eq!(failure.status, FailureStatus::Queued);
    assert!(!scarlett.stalled(Some(flow.id)).await?);

    db::query!("UPDATE scarlett_failures SET sent_at = NULL WHERE id = {failure_id}")
        .update()
        .await?;

    assert!(scarlett.stalled(Some(flow.id)).await?);
    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);
    assert_eq!(
        flow.failures()
            .await?
            .into_iter()
            .map(|record| record.id)
            .collect::<Vec<_>>(),
        vec![failure_id]
    );
    fake.assert_pushed_times::<ExecuteFailure>(2);
    assert_eq!(
        handle_failure(&scarlett, failure.step_id).await.status,
        FailureStatus::Completed
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn gives_a_dispatched_failure_hook_its_retry_grace_from_the_moment_its_backoff_elapses(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.delivery_retry_seconds = 30);
    let start = clock::now();

    let flow = failure_flow(&scarlett, "fail", 1).await;
    run_step(&scarlett, flow.id, "action").await;
    let failure_id = failure_of(flow.id, "action").await.unwrap().id;
    let due_at = plus(start, 300);

    db::query!("UPDATE scarlett_failures SET available_at = {due_at}, sent_at = {start} WHERE id = {failure_id}")
        .update()
        .await?;

    app.travel_to(plus(due_at, 29));
    assert!(!scarlett.stalled(Some(flow.id)).await?);

    app.travel_to(plus(due_at, 30));
    assert!(scarlett.stalled(Some(flow.id)).await?);
    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);
    assert_eq!(failure_of(flow.id, "action").await.unwrap().id, failure_id);

    Ok(())
}

/// Fails every failure dispatch; on the way it can let a second publisher take the hook.
struct StaleFailurePublisher {
    newer_lease: bool,
}

#[async_trait]
impl Transport for StaleFailurePublisher {
    async fn step(&self, _dispatch: &Dispatch) -> laravel::Result<()> {
        Ok(())
    }

    async fn failure(&self, dispatch: &Dispatch) -> laravel::Result<()> {
        if self.newer_lease {
            let failure_id = dispatch.id;
            let until = plus(clock::now(), 300);

            db::query!("UPDATE scarlett_failures SET publishing_until = {until} WHERE id = {failure_id}")
                .update()
                .await?;
        }

        Err(laravel::Error::msg("Transport unavailable"))
    }
}

#[laravel::test(app = crate::common::create)]
async fn keeps_a_newer_publishing_lease_when_a_stale_failure_publisher_releases_after_a_failed_dispatch(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for newer_lease in [true, false] {
        let flow = failure_flow(&scarlett, "fail", 1).await;
        run_step(&scarlett, flow.id, "action").await;
        let failure_id = failure_of(flow.id, "action").await.unwrap().id;
        db::query!("UPDATE scarlett_failures SET sent_at = NULL WHERE id = {failure_id}")
            .update()
            .await?;

        provider()
            .transport(StaleFailurePublisher { newer_lease })
            .build()
            .flush(flow.id)
            .await;

        let failure = FailureRecord::find(failure_id).await?.unwrap();
        assert_eq!(failure.publishing_until.is_some(), newer_lease);
        assert_eq!(failure.sent_at, None);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn writes_a_retried_failure_hook_in_a_single_update(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let flow = failure_flow(&scarlett, "fail", 3).await;
    run_step(&scarlett, flow.id, "action").await;
    let failure_id = failure_of(flow.id, "action").await.unwrap().id;
    let past = plus(clock::now(), -1);
    db::query!("UPDATE scarlett_failures SET status = 'running', lease_until = {past} WHERE id = {failure_id}")
        .update()
        .await?;

    log.start();
    assert!(scarlett.recover_failure(failure_id).await?);
    let statements = log.stop();
    let writes: Vec<&String> = statements
        .iter()
        .filter(|sql| sql.replace('"', "").starts_with("update scarlett_failures"))
        .collect();

    // Retry bookkeeping and the queue hand-off share one update; the other writes are the publication lease and sent mark.
    let recovered = FailureRecord::find(failure_id).await?.unwrap();
    assert_eq!(recovered.failures, 1);
    assert_eq!(recovered.status, FailureStatus::Queued);
    assert_eq!(writes.len(), 3, "{writes:#?}");

    Ok(())
}

async fn typed_failure_handling(scarlett: &Scarlett, flow: Uuid, cause: FailureCause) -> laravel::Result<()> {
    let action = step(flow, "action").await;
    assert_eq!(action.state.as_str(), "failed");
    assert!(action.error.is_some());

    let failure = handle_failure(scarlett, action.id).await;
    assert_eq!(failure.status, FailureStatus::Completed);
    assert_eq!(failure.cause, cause);

    let recorded = recorded_failures(flow).await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0]["cause"], json!(cause.as_str()));
    assert_eq!(recorded[0]["reason"].as_str(), action.error.as_deref());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn dispatches_typed_failure_handling_when_a_completion_state_rejects_the_outcome(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "ok", 1).await;
    let action = step(flow.id, "action").await;
    let attempt = action.attempt.unwrap();
    scarlett.claim(action.id, attempt).await?;
    assert!(scarlett.save_action(action.id, attempt, json!("kept")).await?);
    let action_id = action.id;
    db::query!("UPDATE scarlett_steps SET completion_state = 'approved' WHERE id = {action_id}")
        .update()
        .await?;
    assert!(scarlett.finish(action.id, attempt).await?);

    assert_eq!(
        step(flow.id, "action").await.error.as_deref(),
        Some("Completion rejected: Unknown state `approved`.")
    );
    typed_failure_handling(&scarlett, flow.id, FailureCause::CompletionRejected).await
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn dispatches_typed_failure_handling_when_result_persistence_rejects_the_outcome(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "ok", 1).await;
    block_result_save("refuse_typed_result", "action", 1_000, "23514", "kept").await;

    run_step(&scarlett, flow.id, "action").await;
    drop_trigger("refuse_typed_result", "scarlett_steps").await;

    let expected_state = expected_trigger_sqlstate("23514");
    assert_eq!(
        step(flow.id, "action").await.error.as_deref(),
        Some(format!("Database error [SQLSTATE {expected_state}] (details in the application log)").as_str())
    );
    assert_eq!(probe::count(flow.id, "action:action"), 1);
    let result = typed_failure_handling(&scarlett, flow.id, FailureCause::ResultPersistence).await;
    let _ = scarlett.delete(flow.id, true).await;
    result
}

#[laravel::test(app = crate::common::create)]
async fn a_recovered_running_hook_spends_one_failure_and_is_queued_again(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = failure_flow(&scarlett, "fail", 3).await;
    run_step(&scarlett, flow.id, "action").await;
    let failure = failure_of(flow.id, "action").await.unwrap();
    let failure_id = failure.id;
    let past = plus(clock::now(), -1);

    db::query!("UPDATE scarlett_failures SET status = 'running', lease_until = {past} WHERE id = {failure_id}")
        .update()
        .await?;

    assert!(scarlett.recover_failure(failure_id).await?);

    let recovered = FailureRecord::find(failure_id).await?.unwrap();
    assert_eq!(recovered.failures, 1);
    assert_eq!(recovered.status, FailureStatus::Queued);
    assert_ne!(recovered.attempt, failure.attempt);
    assert!(!scarlett.recover_failure(failure_id).await?);

    Ok(())
}
