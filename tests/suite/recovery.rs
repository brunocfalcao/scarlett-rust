//! Port of tests/Feature/RecoveryTest.php: repair after interrupted execution or queue publication.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{Decision, Dispatch, ExecuteStep, Node, Scarlett, Transport, Workflow, async_trait, clock};
use serde_json::json;

use crate::common::*;

#[laravel::test(app = crate::common::create)]
async fn holds_new_workflows_during_cooldown_but_drains_started_workflows(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let first = scarlett.start(Workflow::new(vec![ok("a"), ok("b").stage(1)])).await?;
    scarlett.cooldown().await?;
    let held = scarlett.start(Workflow::new(vec![ok("held")])).await?;

    assert_eq!(held.status, "held");
    assert_eq!(states_of(held.id).await, states([("held", "pending")]));

    run_step(&scarlett, first.id, "a").await;
    assert_eq!(states_of(first.id).await, states([("a", "completed"), ("b", "queued")]));

    scarlett.reopen().await?;
    assert_eq!(states_of(held.id).await, states([("held", "queued")]));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn publishes_every_held_workflow_when_reopening(app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    scarlett.cooldown().await?;
    let first = scarlett.start(Workflow::new(vec![ok("held-first")])).await?;
    let second = scarlett.start(Workflow::new(vec![ok("held-second")])).await?;
    fake.assert_nothing_pushed();

    scarlett.reopen().await?;

    assert_eq!(states_of(first.id).await, states([("held-first", "queued")]));
    assert_eq!(states_of(second.id).await, states([("held-second", "queued")]));
    fake.assert_pushed_times::<ExecuteStep>(2);
    assert_eq!(status_of(first.id).await, "running");
    assert!(workflow(second.id).await.started_at.is_some());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn recovers_expired_ownership_and_rejects_the_old_worker_outcome(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| {
        config.lease_seconds = 20;
        config.worker_timeout = 10;
    });

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let before = step(flow.id, "a").await;
    let attempt = before.attempt.unwrap();
    assert!(scarlett.claim(before.id, attempt).await?.is_some());

    assert!(!scarlett.stalled(Some(flow.id)).await?);
    app.travel(21.seconds());
    assert!(scarlett.stalled(Some(flow.id)).await?);
    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);

    let after = step(flow.id, "a").await;
    assert_eq!(after.state.as_str(), "queued");
    assert_ne!(after.attempt, Some(attempt));
    assert_eq!(after.failures, 1);
    assert_eq!(after.error.as_deref(), Some("Execution lease expired."));
    assert!(!scarlett.decide(before.id, attempt, Decision::fail()).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn replays_an_unsent_delivery_without_claiming_a_healthy_running_step(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a"), ok("b")])).await?;
    let running = step(flow.id, "a").await;
    scarlett.claim(running.id, running.attempt.unwrap()).await?;
    let queued = step(flow.id, "b").await;
    forget_delivery(queued.id).await;

    assert!(scarlett.stalled(Some(flow.id)).await?);
    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);

    assert_eq!(step(flow.id, "a").await.attempt, running.attempt);
    assert_eq!(states_of(flow.id).await, states([("a", "running"), ("b", "queued")]));
    assert_eq!(sent_at(queued.id).await, Some(clock::now()));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn gives_a_dispatched_delivery_its_retry_grace_from_the_moment_it_becomes_due(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();

    for seconds_until_due in [300_i64, 0] {
        app.freeze_second();
        let scarlett = engine(|config| config.delivery_retry_seconds = 30);
        let start = clock::now();
        let due_at = Timestamp::from_microsecond(start.as_microsecond() + seconds_until_due * 1_000_000).unwrap();

        let node = if seconds_until_due > 0 {
            ok("a").not_before(due_at)
        } else {
            ok("a")
        };
        let flow = scarlett.start(Workflow::new(vec![node])).await?;

        assert!(sent_at(step(flow.id, "a").await.id).await.is_some());

        app.travel_to(Timestamp::from_microsecond(due_at.as_microsecond() + 29_000_000).unwrap());
        assert!(!scarlett.stalled(Some(flow.id)).await?, "due in {seconds_until_due}");

        app.travel_to(Timestamp::from_microsecond(due_at.as_microsecond() + 30_000_000).unwrap());
        assert!(scarlett.stalled(Some(flow.id)).await?, "due in {seconds_until_due}");
        assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_replay_a_queued_step_without_an_eligible_delivery(app: Application) -> laravel::Result<()> {
    app.freeze_second();

    for condition in ["missing", "publishing", "recently sent"] {
        let (scarlett, wire) = wired(|_| {});
        let flow = scarlett.start(Workflow::new(vec![ok("queued")])).await?;
        let before = step(flow.id, "queued").await;
        let step_id = before.id;

        if condition == "missing" {
            db::query!("DELETE FROM scarlett_deliveries WHERE step_id = {step_id}")
                .delete()
                .await?;
        } else if condition == "publishing" {
            let until = Timestamp::from_microsecond(
                clock::now().as_microsecond() + scarlett.config().delivery_retry_seconds * 1_000_000,
            )
            .unwrap();
            db::query!(
                "UPDATE scarlett_deliveries SET sent_at = NULL, publishing_until = {until} WHERE step_id = {step_id}"
            )
            .update()
            .await?;
        }

        let deliveries = scarlett::DeliveryRecord::for_step(step_id).await?;
        let sent = wire.step_count();

        assert!(!scarlett.recover(step_id).await?, "{condition}");
        assert_eq!(
            scarlett::DeliveryRecord::for_step(step_id).await?,
            deliveries,
            "{condition}"
        );

        let after = step(flow.id, "queued").await;
        assert_eq!(after.attempt, before.attempt);
        assert_eq!(after.state.as_str(), "queued");
        assert_eq!(wire.step_count(), sent, "{condition}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn resumes_confirmation_after_a_crash_without_repeating_the_saved_action(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let before = step(flow.id, "a").await;
    let attempt = before.attempt.unwrap();

    scarlett.claim(before.id, attempt).await?;
    assert!(scarlett.save_action(before.id, attempt, json!(false)).await?);
    expire_lease(before.id).await;

    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);
    assert!(step(flow.id, "a").await.action_completed);

    app.travel(5.seconds());
    run_step(&scarlett, flow.id, "a").await;

    let after = step(flow.id, "a").await;
    assert_eq!(after.state.as_str(), "completed");
    assert!(probe::counts(flow.id, "action:").is_empty());
    assert_eq!(after.result, Some(json!(false)));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_the_next_delivery_durable_when_transport_fails_after_an_outcome_commit(
    app: Application,
) -> laravel::Result<()> {
    app.freeze_second();
    let (scarlett, wire) = wired(|_| {});

    let flow = scarlett.start(Workflow::new(vec![ok("a"), ok("b").stage(1)])).await?;
    wire.cut(true);

    run_step(&scarlett, flow.id, "a").await;

    let next = step(flow.id, "b").await;
    assert_eq!(states_of(flow.id).await, states([("a", "completed"), ("b", "queued")]));
    assert_eq!(sent_at(next.id).await, None);
    assert!(scarlett.stalled(Some(flow.id)).await?);

    wire.cut(false);
    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);
    assert_eq!(sent_at(next.id).await, Some(clock::now()));
    assert_eq!(wire.step_count(), 2);

    Ok(())
}

/// Fails every dispatch; on the way it can let a second publisher take the delivery.
struct StalePublisher {
    newer_lease: bool,
}

#[async_trait]
impl Transport for StalePublisher {
    async fn step(&self, dispatch: &Dispatch) -> laravel::Result<()> {
        if self.newer_lease {
            let step_id = dispatch.id;
            let until = Timestamp::from_microsecond(clock::now().as_microsecond() + 300_000_000).unwrap();

            db::query!("UPDATE scarlett_deliveries SET publishing_until = {until} WHERE step_id = {step_id}")
                .update()
                .await?;
        }

        Err(laravel::Error::msg("Transport unavailable"))
    }

    async fn failure(&self, _dispatch: &Dispatch) -> laravel::Result<()> {
        Err(laravel::Error::msg("Transport unavailable"))
    }
}

#[laravel::test(app = crate::common::create)]
async fn keeps_a_newer_publishing_lease_when_a_stale_publisher_releases_after_a_failed_dispatch(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    for newer_lease in [true, false] {
        let flow = scarlett().start(Workflow::new(vec![ok("a")])).await?;
        let step_id = step(flow.id, "a").await.id;
        forget_delivery(step_id).await;

        let publisher = provider().transport(StalePublisher { newer_lease }).build();
        publisher.flush(flow.id).await;

        let delivery = scarlett::DeliveryRecord::for_step(step_id).await?.remove(0);
        assert_eq!(delivery.publishing_until.is_some(), newer_lease);
        assert_eq!(delivery.sent_at, None);
    }

    Ok(())
}

/// Starts a second flush of the same workflow in the middle of its first dispatch.
struct OverlappingFlush {
    dispatches: Arc<AtomicU64>,
    inner: Arc<std::sync::OnceLock<Scarlett>>,
}

#[async_trait]
impl Transport for OverlappingFlush {
    async fn step(&self, dispatch: &Dispatch) -> laravel::Result<()> {
        if self.dispatches.fetch_add(1, Ordering::SeqCst) == 0 {
            let step = scarlett::StepRecord::find(dispatch.id).await?.unwrap();

            self.inner.get().unwrap().flush(step.workflow_id).await;
        }

        Ok(())
    }

    async fn failure(&self, _dispatch: &Dispatch) -> laravel::Result<()> {
        Ok(())
    }
}

#[laravel::test(app = crate::common::create)]
async fn does_not_publish_the_same_delivery_twice_during_overlapping_flushes(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    let flow = scarlett().start(Workflow::new(vec![ok("a")])).await?;
    forget_delivery(step(flow.id, "a").await.id).await;

    let dispatches = Arc::new(AtomicU64::new(0));
    let inner = Arc::new(std::sync::OnceLock::new());
    let publisher = provider()
        .transport(OverlappingFlush {
            dispatches: Arc::clone(&dispatches),
            inner: Arc::clone(&inner),
        })
        .build();
    inner.set(publisher.clone()).ok();

    publisher.flush(flow.id).await;

    assert_eq!(dispatches.load(Ordering::SeqCst), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn returns_committed_work_when_publication_fails(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let (scarlett, wire) = wired(|_| {});
    wire.cut(true);

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Controlled>("durable").input("name", "durable"),
        ]))
        .await?;
    wire.cut(false);

    let durable = step(flow.id, "durable").await;
    assert_eq!(status_of(flow.id).await, "running");
    assert_eq!(durable.state.as_str(), "queued");
    assert_eq!(sent_at(durable.id).await, None);

    assert_eq!(scarlett.resume(Some(flow.id)).await?, 1);
    run_step(&scarlett, flow.id, "durable").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}
