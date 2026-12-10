//! Port of tests/Collision/RecoveryAndCooldownTest.php.

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{ExecutionOptions, FailureStatus, Node, Scarlett, StepState, Workflow, WorkflowRecord, clock};

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

/// What scarlett:recover does for one workflow, as a racing operation.
fn recovery(scarlett: &Scarlett, workflow_id: Uuid) -> harness::Operation<u64> {
    let scarlett = scarlett.clone();

    operation(async move { scarlett.resume(Some(workflow_id)).await })
}

fn one_recovery_took_the_work(results: &[u64]) {
    assert!(matches!(results, [1, 0] | [0, 1] | [1, 1]), "{results:?}");
}

#[laravel::test(app = crate::harness::create)]
async fn renews_one_expired_action_attempt_when_two_recovery_commands_race(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("a").execution(ExecutionOptions::new().attempts(2).backoff_seconds(vec![0])),
        ]))
        .await?;
    let (id, initial) = harness::claimed(&scarlett, flow.id, "a").await;
    expire_lease(id).await;

    let results = race(
        Lock::Workflow(flow.id),
        vec![recovery(&scarlett, flow.id), recovery(&scarlett, flow.id)],
    )
    .await?;

    one_recovery_took_the_work(&results);
    let fresh = step(flow.id, "a").await;
    assert_eq!(fresh.state, StepState::Queued);
    assert_ne!(fresh.attempt, Some(initial));
    assert_eq!(fresh.failures, 1);
    let attempt = fresh.attempt;
    let deliveries =
        db::query!("SELECT count(*) FROM scarlett_deliveries WHERE step_id = {id} AND attempt = {attempt}")
            .select_one_as::<i64>()
            .await?;
    assert_eq!(deliveries, Some(1));

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn preserves_one_delivery_intent_when_two_recovery_commands_race_on_a_stale_queued_delivery(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let queued = step(flow.id, "a").await;
    let (id, attempt) = (queued.id, queued.attempt);
    let stale = clock::after(clock::now(), -300);
    db::query!(
        "UPDATE scarlett_deliveries SET sent_at = {stale}, available_at = {stale}, publishing_until = NULL
         WHERE step_id = {id} AND attempt = {attempt}"
    )
    .update()
    .await?;

    let results = race(
        Lock::Workflow(flow.id),
        vec![recovery(&scarlett, flow.id), recovery(&scarlett, flow.id)],
    )
    .await?;

    one_recovery_took_the_work(&results);
    let sent =
        db::query!("SELECT sent_at IS NOT NULL FROM scarlett_deliveries WHERE step_id = {id} AND attempt = {attempt}")
            .select_as::<bool>()
            .await?;
    assert_eq!(sent, vec![true]);
    assert_eq!(harness::delivery_count(id).await, 1);

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn serializes_reopen_against_concurrent_admission_during_cooldown_without_leaving_partial_held_workflows(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    scarlett.cooldown().await?;
    let held = scarlett.start(Workflow::new(vec![ok("held")])).await?;
    assert_eq!(held.status, "held");
    let (admitter, opener) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Control,
        vec![
            operation(async move {
                Ok(Some(
                    admitter
                        .start(Workflow::new(vec![Node::of::<Echo>("admitted")]))
                        .await?
                        .id,
                ))
            }),
            operation(async move {
                opener.reopen().await?;

                Ok(None)
            }),
        ],
    )
    .await?;

    let admitted = WorkflowRecord::find(results[0].unwrap()).await?.unwrap();
    let reopened = workflow(held.id).await;
    assert_eq!(reopened.status, "running");
    assert!(reopened.started_at.is_some());
    assert_eq!(step(held.id, "held").await.state, StepState::Queued);
    assert!(
        matches!(admitted.status.as_str(), "held" | "running"),
        "{}",
        admitted.status
    );
    let still_held = admitted.status == "held";
    assert_eq!(
        step(admitted.id, "admitted").await.state,
        if still_held {
            StepState::Pending
        } else {
            StepState::Queued
        }
    );
    assert_eq!(admitted.started_at.is_none(), still_held);

    Ok(())
}

async fn preserves_one_failure_handler_attempt_when_two_recovery_commands_race(
    app: &Application,
    running: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("action")
                .input("name", "action")
                .input("mode", "fail"),
        ]))
        .await?;
    let failure = harness::failed_hook(&scarlett, flow.id, "action").await;
    let (failure_id, attempt) = (failure.id, failure.attempt.unwrap());
    if running {
        assert!(scarlett.claim_failure(failure_id, attempt).await?.is_some());
        harness::expire_failure_lease(failure_id).await;
    } else {
        let stale = clock::after(clock::now(), -300);
        db::query!("UPDATE scarlett_failures SET sent_at = {stale}, available_at = {stale}, publishing_until = NULL WHERE id = {failure_id}")
            .update()
            .await?;
    }
    assert_eq!(
        harness::failure(failure_id).await.status,
        if running {
            FailureStatus::Running
        } else {
            FailureStatus::Queued
        }
    );

    let untouched = scarlett.start(Workflow::new(vec![ok("untouched")])).await?;
    let before = format!("{:?}", step(untouched.id, "untouched").await);

    let results = race(
        Lock::Workflow(flow.id),
        vec![recovery(&scarlett, flow.id), recovery(&scarlett, flow.id)],
    )
    .await?;

    one_recovery_took_the_work(&results);
    let fresh = harness::failure(failure_id).await;
    assert_eq!(fresh.status, FailureStatus::Queued);
    assert_eq!(fresh.failures, i64::from(running));
    assert_eq!(fresh.attempt == Some(attempt), !running);
    assert_eq!(fresh.snapshot, failure.snapshot);
    assert!(fresh.sent_at.is_some());
    assert_eq!(workflow(flow.id).await.failures().await?.len(), 1);
    assert_eq!(format!("{:?}", step(untouched.id, "untouched").await), before);
    assert_eq!(scarlett.resume(Some(flow.id)).await?, 0);

    let fresh_attempt = fresh.attempt.unwrap();
    let claim = || {
        let scarlett = scarlett.clone();

        operation(async move { Ok(scarlett.claim_failure(failure_id, fresh_attempt).await?.is_some()) })
    };
    let claims = race(Lock::Workflow(flow.id), vec![claim(), claim()]).await?;
    assert_eq!(claims.iter().filter(|claimed| **claimed).count(), 1, "{claims:?}");
    assert_eq!(harness::failure(failure_id).await.status, FailureStatus::Running);

    Ok(())
}

cases!(preserves_one_failure_handler_attempt_when_two_recovery_commands_race:
    preserves_one_failure_handler_attempt_when_two_recovery_commands_race_on_an_expired_handler(true),
    preserves_one_failure_handler_attempt_when_two_recovery_commands_race_on_a_lost_handler_delivery(false),
);
