//! Port of scarlett.test tests/Integration/LifecycleWorkerTest.php.

use std::time::{Duration, Instant};

use laravel::db;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    ExecutionOptions, FailureStatus, Node, Scarlett, StepState, Subject, SubjectSlot, Workflow, WorkflowRecord, clock,
};

use crate::app::fixtures::{Cascade, RetryAndVerify, RuntimeParent, SimpleValue, ThrottledStep};
use crate::common::{expire_lease, status_of, step, step_count, workflow};
use crate::support::Isolated;

async fn finished(flow: Uuid) -> bool {
    workflow(flow).await.finished_at.is_some()
}

/// Lets real workers drain the queue until the workflow settles or the passes run out.
async fn drain(isolated: &Isolated, flow: Uuid, passes: usize, pause: Duration) {
    for _ in 0..passes {
        if finished(flow).await {
            return;
        }
        isolated.work(0).await;
        if !finished(flow).await {
            tokio::time::sleep(pause).await;
        }
    }
}

#[laravel::test(app = crate::support::isolated)]
async fn executes_action_retries_and_verification_retries_through_real_queue_work_without_replaying_the_action(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;

    let flow = Scarlett::resolve()
        .await?
        .start(Workflow::new(vec![
            Node::of::<RetryAndVerify>("verify-step")
                .input("logPath", isolated.log_path.clone())
                .execution(
                    ExecutionOptions::new()
                        .attempts(2)
                        .backoff_seconds(vec![0])
                        .verification_attempts(2)
                        .verification_backoff_seconds(vec![0]),
                ),
        ]))
        .await?;

    drain(&isolated, flow.id, 3, Duration::from_millis(200)).await;

    let verified = step(flow.id, "verify-step").await;
    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(verified.state, StepState::Completed);
    assert!(verified.action_completed);
    assert_eq!(verified.failures, 1);
    assert_eq!(verified.verifications, 1);
    assert_eq!(verified.result, Some(json!("action-done")));
    assert_eq!(isolated.log(), ["action", "action", "verify", "verify"]);

    Ok(())
}

async fn honours_throttle_deadlines_without_executing_early_or_spending_retries(
    app: &Application,
    mode: &str,
    delay: i64,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(app).await;
    let scarlett = Scarlett::resolve().await?;

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<ThrottledStep>("throttled")
                .input("mode", mode)
                .input("logPath", isolated.log_path.clone())
                .input("delaySeconds", delay)
                .execution(ExecutionOptions::new().attempts(1).backoff_seconds(vec![0])),
        ]))
        .await?;
    assert_eq!(isolated.log(), Vec::<String>::new());
    let before = Timestamp::from_second(clock::now().as_second()).unwrap();

    isolated.work(1).await;

    let throttled = step(flow.id, "throttled").await;
    let expected_delay = if delay == 0 {
        scarlett.config().minimum_throttle_seconds
    } else {
        delay
    };
    let first_log = if mode == "before-throttle" {
        vec!["before"]
    } else {
        vec!["handle"]
    };
    assert_eq!(status_of(flow.id).await, "running");
    assert_eq!(throttled.state, StepState::Queued);
    assert!(!throttled.action_completed);
    assert!(!throttled.has_result);
    assert_eq!(throttled.failures, 0);
    let due = throttled.available_at.unwrap();
    assert!(
        due >= clock::after(before, expected_delay),
        "{due} is earlier than {expected_delay} s after {before}"
    );
    assert_eq!(isolated.log(), first_log);
    let step_id = throttled.id;
    let held_back = db::query!(
        "SELECT count(*) FROM jobs WHERE available_at >= (SELECT available_at FROM scarlett_steps WHERE id = {step_id})"
    )
    .select_one_as::<i64>()
    .await?;
    assert_eq!((isolated.count("jobs").await, held_back), (1, Some(1)));

    app.travel_to(due.checked_sub(Duration::from_micros(1)).unwrap());
    assert!(
        scarlett
            .claim(throttled.id, throttled.attempt.unwrap())
            .await?
            .is_none()
    );
    assert_eq!(isolated.log(), first_log);
    app.travel_back();

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        isolated.work(0).await;
        if finished(flow.id).await || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let settled = step(flow.id, "throttled").await;
    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(settled.failures, 0);
    assert!(settled.finished_at.unwrap() >= due);
    assert_eq!(settled.result, Some(json!("throttled-ok")));
    assert_eq!(
        isolated.log(),
        if mode == "before-throttle" {
            vec!["before", "before", "handle"]
        } else {
            vec!["handle", "handle"]
        }
    );

    Ok(())
}

macro_rules! rows {
    ($scenario:ident: $($name:ident($($arg:expr),*)),+ $(,)?) => {
        $(
            #[laravel::test(app = crate::support::isolated)]
            async fn $name(app: Application) -> laravel::Result<()> {
                $scenario(&app $(, $arg)*).await
            }
        )+
    };
}

rows!(honours_throttle_deadlines_without_executing_early_or_spending_retries:
    honours_a_before_throttle_minimum_delay_without_executing_early_or_spending_retries("before-throttle", 0),
    honours_an_exception_throttle_minimum_delay_without_executing_early_or_spending_retries("exception-throttled", 0),
    honours_a_before_throttle_explicit_delay_without_executing_early_or_spending_retries("before-throttle", 2),
    honours_an_exception_throttle_explicit_delay_without_executing_early_or_spending_retries("exception-throttled", 2),
);

#[laravel::test(app = crate::support::isolated)]
async fn drains_child_failures_rescues_downstream_cancellation_and_child_before_parent_durable_hooks_in_real_workers(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let log = isolated.log_path.clone();
    let cascade = |key: &str, mode: &str| {
        Node::of::<Cascade>(key)
            .input("name", key)
            .input("mode", mode)
            .input("logPath", log.clone())
    };

    let flow = Scarlett::resolve()
        .await?
        .start(Workflow::new(vec![
            cascade("parent", "ok"),
            cascade("child", "fail")
                .parent("parent")
                .execution(ExecutionOptions::new().attempts(1)),
            cascade("childRescue", "ok").rescues("child"),
            cascade("parentRescue", "ok").rescues("parent"),
            cascade("after", "ok").stage(1),
        ]))
        .await?;

    isolated.work(0).await;

    let lines = isolated.log();
    let child_hook = lines.iter().position(|line| line == "onFailure:child:budget_exhausted");
    let parent_hook = lines.iter().position(|line| line == "onFailure:parent:child_failed");
    assert_eq!(status_of(flow.id).await, "failed");
    assert_eq!(step(flow.id, "parent").await.state, StepState::Failed);
    assert_eq!(step(flow.id, "child").await.state, StepState::Failed);
    assert_eq!(step(flow.id, "childRescue").await.state, StepState::Completed);
    assert_eq!(step(flow.id, "parentRescue").await.state, StepState::Completed);
    assert_eq!(step(flow.id, "after").await.state, StepState::Cancelled);
    let failures = workflow(flow.id).await.failures().await?;
    assert_eq!(failures.len(), 2);
    assert!(
        failures
            .iter()
            .all(|failure| failure.status == FailureStatus::Completed)
    );
    assert!(child_hook.is_some() && parent_hook.is_some(), "{lines:?}");
    assert!(child_hook < parent_hook, "{lines:?}");

    Ok(())
}

#[laravel::test(app = crate::support::isolated)]
async fn expands_runtime_children_with_from_result_and_passes_the_parent_result_downstream_in_queue_work(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;

    let flow = Scarlett::resolve()
        .await?
        .start(Workflow::new(vec![
            Node::of::<RuntimeParent>("parent").input("logPath", isolated.log_path.clone()),
            Node::of::<SimpleValue>("downstream")
                .stage(1)
                .input_from("value", "parent"),
        ]))
        .await?;

    isolated.work(0).await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step_count(flow.id).await, 4);
    assert_eq!(step(flow.id, "downstream").await.result, Some(json!("beta:alpha")));
    assert_eq!(
        isolated.log(),
        [
            "parent-handle",
            "child:alpha",
            "child:beta:alpha",
            "parent-verify:\"beta:alpha\""
        ]
    );

    Ok(())
}

#[laravel::test(app = crate::support::isolated)]
async fn recovers_expired_running_executions_via_scarlett_recover_and_completes_them_in_queue_work(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let scarlett = Scarlett::resolve().await?;

    scarlett.cooldown().await?;
    let held = scarlett
        .start(Workflow::new(vec![
            Node::of::<SimpleValue>("first").input("value", "from-cooldown"),
        ]))
        .await?;
    assert_eq!(held.status, "held");
    assert_eq!(isolated.count("jobs").await, 0);
    scarlett.reopen().await?;
    assert_eq!(status_of(held.id).await, "running");
    isolated.work(0).await;
    assert_eq!(status_of(held.id).await, "completed");

    let stalled = scarlett
        .start(Workflow::new(vec![
            Node::of::<SimpleValue>("stuck")
                .input("value", "recovered-ok")
                .execution(ExecutionOptions::new().attempts(2).backoff_seconds(vec![0])),
        ]))
        .await?;
    let stuck = step(stalled.id, "stuck").await;
    let initial_attempt = stuck.attempt.unwrap();
    assert!(scarlett.claim(stuck.id, initial_attempt).await?.is_some());
    expire_lease(stuck.id).await;

    let recovered = app
        .command_args(["scarlett:recover".to_owned(), stalled.id.to_string()])
        .await;
    recovered.assert_successful();
    recovered.assert_error_output_contains("Recovered 1 execution(s).");

    drain(&isolated, stalled.id, 3, Duration::from_millis(200)).await;

    let fresh = step(stalled.id, "stuck").await;
    assert_eq!(status_of(stalled.id).await, "completed");
    assert_ne!(fresh.attempt, Some(initial_attempt));
    assert_eq!(fresh.failures, 1);
    assert_eq!(fresh.result, Some(json!("recovered-ok")));

    Ok(())
}

#[laravel::test(app = crate::support::isolated)]
async fn replaces_subject_slots_deletes_subjects_and_archives_and_purges_settled_workflows_around_queue_work(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let scarlett = Scarlett::resolve().await?;
    let work = |value: &'static str| {
        async move |_previous| {
            Ok(Some(Workflow::new(vec![
                Node::of::<SimpleValue>("work").input("value", value),
            ])))
        }
    };

    let slot = SubjectSlot::new("order", "ord-1", "sync")?;
    let first = scarlett.replace(slot.clone(), work("first")).await?.unwrap();
    let second = scarlett.replace(slot.clone(), work("second")).await?.unwrap();
    assert_eq!(status_of(first.id).await, "cancelled");
    assert_eq!(scarlett.current(&slot).await?, Some(second.id));

    isolated.work(0).await;

    assert_eq!(status_of(second.id).await, "completed");
    assert_eq!(step(second.id, "work").await.result, Some(json!("second")));

    let (second_id, long_ago) = (second.id, clock::after(clock::now(), -31 * 86_400));
    db::query!("UPDATE scarlett_workflows SET finished_at = {long_ago} WHERE id = {second_id}")
        .update()
        .await?;
    let archived = app.command_args(["scarlett:archive", "--days=30"]).await;
    archived.assert_successful();
    archived.assert_error_output_contains("Archived 1 workflow(s).");
    assert!(workflow(second.id).await.archived_at.is_some());

    db::query!("UPDATE scarlett_workflows SET archived_at = {long_ago} WHERE id = {second_id}")
        .update()
        .await?;
    let purged = app.command_args(["scarlett:purge", "--days=30"]).await;
    purged.assert_successful();
    purged.assert_error_output_contains("Purged 1 workflow(s).");
    assert!(WorkflowRecord::find(second.id).await?.is_none());

    let delete_slot = SubjectSlot::new("order", "ord-delete", "sync")?;
    let active = scarlett.replace(delete_slot.clone(), work("to-delete")).await?.unwrap();
    assert!(
        scarlett
            .delete_subject(Subject::new("order", "ord-delete")?, Vec::new(), async |_locked| Ok(
                true
            ))
            .await?
    );

    isolated.work(0).await;

    assert!(WorkflowRecord::find(active.id).await?.is_none());
    assert_eq!(scarlett.current(&delete_slot).await?, None);

    Ok(())
}
