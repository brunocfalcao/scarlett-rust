//! Port of tests/Feature/PoliciesTest.php.

use std::sync::{Arc, Mutex};

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    Context, Decision, ExecuteStep, Inputs, Node, Outcome, Step, StepRecord, StepState, Throttle, Workflow,
    async_trait, clock,
};
use serde_json::Value;

use crate::common::*;

fn in_seconds(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap())
}

/// A throttle policy that settles the step it is asked about.
struct RevokingThrottle;

#[async_trait]
impl Throttle for RevokingThrottle {
    async fn delay(&self, context: &Context) -> laravel::Result<Option<u64>> {
        context
            .scarlett()
            .decide(context.step_id, context.attempt, Decision::stop())
            .await?;

        Ok(None)
    }
}

struct Ownership;

#[async_trait]
impl Step for Ownership {
    const NAME: &'static str = "ownership";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn throttle(&mut self, _context: &Context) -> laravel::Result<Option<Box<dyn Throttle>>> {
        Ok(Some(Box::new(RevokingThrottle)))
    }

    async fn before(&mut self, context: &Context) -> laravel::Result<Option<Decision>> {
        probe::bump(context.workflow_id, "ownership-prechecks");

        Ok(None)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "ownership-actions");

        Err(laravel::Error::msg("Obsolete work must not execute."))
    }
}

#[laravel::test(app = crate::common::create)]
async fn keeps_retries_bounded_and_refuses_old_deliveries_without_reconstructing_the_step(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| {
        config.retry.attempts = 2;
        config.retry.backoff_seconds = vec![7];
    });

    let flow = scarlett
        .start(Workflow::new(vec![controlled("a", "throw"), ok("b").stage(1)]))
        .await?;
    let id = flow.id;
    let first = step(id, "a").await;

    run_step(&scarlett, id, "a").await;

    let next = step(id, "a").await;
    assert_eq!(next.failures, 1);
    assert_eq!(next.state, StepState::Queued);
    assert_eq!(next.available_at, in_seconds(7));
    assert_ne!(next.attempt, first.attempt);
    assert_eq!(next.error.as_deref(), Some("test failure"));

    scarlett.run_step(first.id, first.attempt.unwrap()).await?;
    run_step(&scarlett, id, "a").await;
    assert_eq!(probe::counts(id, "action:"), [("a".to_owned(), 1)].into());
    assert_eq!(probe::entries(id, "constructed").len(), 1);

    app.travel(7.seconds());
    run_step(&scarlett, id, "a").await;

    assert_eq!(states_of(id).await, states([("a", "failed"), ("b", "cancelled")]));
    assert_eq!(probe::counts(id, "action:"), [("a".to_owned(), 2)].into());
    assert_eq!(step(id, "a").await.failures, 2);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn throttles_without_consuming_failure_retries(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![controlled("a", "throttle")])).await?;
    run_step(&scarlett, flow.id, "a").await;

    let throttled = step(flow.id, "a").await;
    assert_eq!(throttled.state, StepState::Queued);
    assert_eq!(throttled.failures, 0);
    assert_eq!(throttled.available_at, in_seconds(10));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn retries_verification_without_repeating_the_original_business_action(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| {
        config.verification.attempts = 2;
        config.verification.backoff_seconds = vec![4];
    });

    let flow = scarlett
        .start(Workflow::new(vec![controlled("a", "verify"), ok("b").stage(1)]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "a").await;
    assert_eq!(states_of(id).await, states([("a", "queued"), ("b", "pending")]));
    assert_eq!(step(id, "a").await.available_at, in_seconds(4));

    app.travel(4.seconds());
    run_step(&scarlett, id, "a").await;

    assert_eq!(states_of(id).await, states([("a", "failed"), ("b", "cancelled")]));
    assert_eq!(probe::counts(id, "action:"), [("a".to_owned(), 1)].into());
    let failed = step(id, "a").await;
    assert_eq!(failed.verifications, 2);
    assert_eq!(failed.failures, 0);
    assert_eq!(failed.error.as_deref(), Some("Completion verification did not pass."));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn ignores_duplicate_and_obsolete_outcomes_and_does_not_cancel_running_work(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a"), ok("b").stage(1)])).await?;
    let id = flow.id;
    let a = step(id, "a").await;
    let attempt = a.attempt.unwrap();

    assert_eq!(
        scarlett.claim(a.id, attempt).await?.map(|claimed| claimed.id),
        Some(a.id)
    );
    assert!(scarlett.claim(a.id, attempt).await?.is_none());
    assert!(!scarlett.cancel(a.id, false).await?);
    assert!(!scarlett.decide(a.id, laravel::str::uuid(), Decision::fail()).await?);
    assert_eq!(states_of(id).await, states([("a", "running"), ("b", "pending")]));

    assert!(scarlett.decide(a.id, attempt, Decision::stop()).await?);
    assert!(!scarlett.decide(a.id, attempt, Decision::fail()).await?);
    assert_eq!(states_of(id).await, states([("a", "stopped"), ("b", "cancelled")]));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_publish_rolled_back_workflow_work(app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let started: Arc<Mutex<Option<Uuid>>> = Arc::default();

    let seen = Arc::clone(&started);
    let engine = scarlett.clone();
    let outcome: laravel::Result<()> = db::transaction(async move |_tx| {
        let flow = engine.start(Workflow::new(vec![ok("a")])).await?;
        *seen.lock().unwrap() = Some(flow.id);
        assert_eq!(StepRecord::for_workflow(flow.id).await?.len(), 1);

        Err(laravel::Error::msg("roll back"))
    })
    .await;

    assert_eq!(outcome.unwrap_err().to_string(), "roll back");
    let id = started
        .lock()
        .unwrap()
        .expect("the workflow was started inside the transaction");
    assert!(StepRecord::for_workflow(id).await?.is_empty());
    fake.assert_nothing_pushed();
    assert!(fake.pushed::<ExecuteStep>().is_empty());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn waits_for_already_running_siblings_before_propagating_a_child_failure(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("p"),
            controlled("c", "fail").parent("p"),
            ok("s").parent("p"),
            ok("next").stage(1),
            ok("rescue").rescues("p"),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "p").await;
    let sibling = step(id, "s").await;
    let attempt = sibling.attempt.unwrap();
    scarlett.claim(sibling.id, attempt).await?;
    run_step(&scarlett, id, "c").await;

    assert_eq!(
        states_of(id).await,
        states([
            ("c", "failed"),
            ("next", "pending"),
            ("p", "waitingforchildren"),
            ("rescue", "pending"),
            ("s", "running")
        ])
    );

    scarlett.save_action(sibling.id, attempt, Value::Null).await?;
    scarlett.finish(sibling.id, attempt).await?;

    assert_eq!(
        states_of(id).await,
        states([
            ("c", "failed"),
            ("next", "cancelled"),
            ("p", "failed"),
            ("rescue", "queued"),
            ("s", "completed")
        ])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_a_settled_workflow_immutable_when_obsolete_notifications_arrive(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let a = step(flow.id, "a").await;
    run_step(&scarlett, flow.id, "a").await;
    let settled = workflow(flow.id).await;
    assert!(settled.finished_at.is_some());

    app.travel(10.seconds());
    assert!(!scarlett.decide(a.id, a.attempt.unwrap(), Decision::fail()).await?);
    assert!(!scarlett.cancel(a.id, true).await?);
    assert!(!scarlett.cancel_workflow(flow.id).await?);

    assert_eq!(workflow(flow.id).await, settled);
    assert_eq!(step(flow.id, "a").await.state, StepState::Completed);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn settles_a_cancelled_held_workflow_without_reopening_admission(app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    scarlett.cooldown().await?;
    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    assert_eq!(flow.status, "held");

    assert!(scarlett.cancel(step(flow.id, "a").await.id, false).await?);
    assert_eq!(status_of(flow.id).await, "cancelled");
    fake.assert_nothing_pushed();

    // Admission stays closed: the next workflow is still held.
    let later = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    assert_eq!(later.status, "held");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn propagates_cancellation_through_a_held_subtree_before_admission_opens(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    scarlett.cooldown().await?;
    let flow = scarlett
        .start(Workflow::new(vec![ok("parent"), ok("child").parent("parent")]))
        .await?;
    assert_eq!(
        states_of(flow.id).await,
        states([("child", "pending"), ("parent", "pending")])
    );

    scarlett.cancel(step(flow.id, "parent").await.id, false).await?;

    assert_eq!(
        states_of(flow.id).await,
        states([("child", "cancelled"), ("parent", "cancelled")])
    );
    assert_eq!(status_of(flow.id).await, "cancelled");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_enter_a_later_lifecycle_hook_after_ownership_is_lost_during_throttling(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = provider().step::<Ownership>().build();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<Ownership>("owned")]))
        .await?;
    run_step(&scarlett, flow.id, "owned").await;

    assert_eq!(states_of(flow.id).await, states([("owned", "stopped")]));
    assert_eq!(probe::count(flow.id, "ownership-prechecks"), 0);
    assert_eq!(probe::count(flow.id, "ownership-actions"), 0);

    Ok(())
}
