//! Port of tests/Feature/ThrottleTest.php.

use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{Decision, ExecuteStep, InvalidArgument, Node, ScarlettConfig, StepState, Workflow, clock};

use crate::common::*;

fn in_seconds(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap())
}

#[laravel::test(app = crate::common::create)]
async fn waits_the_configured_minimum_for_zero_throttles_without_spending_failures(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.minimum_throttle_seconds = 7);

    for source in ["policy", "precheck", "exception", "handler"] {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<Throttling>("limited").input("source", source),
            ]))
            .await?;
        let id = flow.id;
        assert_eq!(states_of(id).await, states([("limited", "queued")]));

        run_step(&scarlett, id, "limited").await;

        let limited = step(id, "limited").await;
        assert_eq!(limited.state, StepState::Queued, "{source}");
        assert_eq!(limited.failures, 0, "{source}");
        assert_eq!(limited.verifications, 0, "{source}");
        assert_eq!(limited.available_at, in_seconds(7), "{source}");

        probe::set(id, "unblocked", true);
        run_step(&scarlett, id, "limited").await;
        assert_eq!(probe::count(id, "throttling-actions"), 0, "{source}");

        app.travel(7.seconds());
        run_step(&scarlett, id, "limited").await;

        assert_eq!(status_of(id).await, "completed", "{source}");
        assert_eq!(probe::count(id, "throttling-actions"), 1, "{source}");
        assert_eq!(step(id, "limited").await.failures, 0, "{source}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn normalizes_direct_zero_throttle_outcomes_but_preserves_ordinary_zero_retries_and_positive_waits(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.minimum_throttle_seconds = 7);

    let flow = scarlett
        .start(Workflow::new(vec![ok("throttle"), ok("retry"), ok("positive")]))
        .await?;
    let id = flow.id;

    for (key, decision) in [
        ("throttle", Decision::throttle(0)),
        ("retry", Decision::retry_after(0)),
        ("positive", Decision::throttle(2)),
    ] {
        let target = step(id, key).await;
        scarlett.claim(target.id, target.attempt.unwrap()).await?;
        assert!(scarlett.decide(target.id, target.attempt.unwrap(), decision).await?);
    }

    let throttled = step(id, "throttle").await;
    assert_eq!(throttled.available_at, in_seconds(7));
    assert_eq!(throttled.failures, 0);

    let retried = step(id, "retry").await;
    assert_eq!(retried.available_at, in_seconds(0));
    assert_eq!(retried.failures, 1);

    let positive = step(id, "positive").await;
    assert_eq!(positive.available_at, in_seconds(2));
    assert_eq!(positive.failures, 0);

    Ok(())
}

#[test]
fn supplies_a_positive_default_zero_throttle_wait() {
    assert_eq!(ScarlettConfig::default().minimum_throttle_seconds, 1);
}

#[laravel::test(app = crate::common::create)]
async fn rejects_invalid_minimum_throttle_waits_before_publication(app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();

    for seconds in [0, -1] {
        let scarlett = engine(|config| config.minimum_throttle_seconds = seconds);

        let error = scarlett.start(Workflow::new(vec![ok("invalid")])).await.unwrap_err();

        assert!(error.is::<InvalidArgument>());
        assert_eq!(
            error.to_string(),
            "scarlett.minimum_throttle_seconds must be a positive integer."
        );
        fake.assert_nothing_pushed();
        assert!(fake.pushed::<ExecuteStep>().is_empty());
    }

    Ok(())
}
