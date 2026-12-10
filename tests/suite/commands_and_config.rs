//! Port of tests/Feature/CommandsAndConfigTest.php.

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    BudgetRetryPolicy, ExecuteStep, ExecutionOptions, FailureStatus, InvalidArgument, Node, RetryPolicy, Scarlett,
    ScarlettConfig, StepState, SubjectSlot, ThrottlePolicy, Workflow, clock,
};

use crate::common::*;

fn failing(key: &str) -> Node {
    Node::of::<FailureAware>(key).input("name", key).input("mode", "fail")
}

fn shifted(seconds: i64) -> Timestamp {
    Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap()
}

#[laravel::test(app = crate::common::create)]
async fn recovers_stalled_steps_and_failure_hooks_globally_or_scoped_to_one_workflow_via_the_recover_command(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = Scarlett::resolve().await?;

    scarlett.cooldown().await?;
    let held = scarlett.start(Workflow::new(vec![ok("held")])).await?;
    scarlett.reopen().await?;
    run_step(&scarlett, held.id, "held").await;

    let healthy = scarlett.start(Workflow::new(vec![ok("healthy")])).await?;
    let healthy_step = step(healthy.id, "healthy").await;
    scarlett.claim(healthy_step.id, healthy_step.attempt.unwrap()).await?;

    let lost_delivery = scarlett.start(Workflow::new(vec![ok("lost-delivery")])).await?;
    let lost_step = step(lost_delivery.id, "lost-delivery").await;
    forget_delivery(lost_step.id).await;
    assert_eq!(sent_at(lost_step.id).await, None);

    let expired_flow = scarlett.start(Workflow::new(vec![ok("expired-step")])).await?;
    let expired = step(expired_flow.id, "expired-step").await;
    scarlett.claim(expired.id, expired.attempt.unwrap()).await?;
    expire_lease(expired.id).await;

    let failed_flow = scarlett.start(Workflow::new(vec![failing("action")])).await?;
    run_step(&scarlett, failed_flow.id, "action").await;
    let failure = failure_of(failed_flow.id, "action").await.unwrap();
    let failure_id = failure.id;
    db::query!("UPDATE scarlett_failures SET sent_at = NULL WHERE id = {failure_id}")
        .update()
        .await?;

    assert!(scarlett.stalled(None).await?);

    let scoped = app
        .command_args(["scarlett:recover".to_owned(), lost_delivery.id.to_string()])
        .await;
    scoped.assert_successful();
    scoped.assert_error_output_contains("Recovered 1 execution(s).");
    assert!(sent_at(lost_step.id).await.is_some());

    assert!(scarlett.stalled(Some(expired_flow.id)).await?);
    assert!(scarlett.stalled(Some(failed_flow.id)).await?);
    assert!(!scarlett.stalled(Some(lost_delivery.id)).await?);

    let global = app.command("scarlett:recover").await;
    global.assert_successful();
    global.assert_error_output_contains("Recovered 2 execution(s).");

    let recovered = step(expired_flow.id, "expired-step").await;
    assert_eq!(recovered.state, StepState::Queued);
    assert_eq!(recovered.failures, 1);
    assert_eq!(step(healthy.id, "healthy").await.state, StepState::Running);
    assert!(failure_of(failed_flow.id, "action").await.unwrap().sent_at.is_some());
    assert!(!scarlett.stalled(None).await?);

    let nothing = app.command("scarlett:recover").await;
    nothing.assert_successful();
    nothing.assert_error_output_contains("Recovered 0 execution(s).");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn ignores_queued_failure_hooks_that_are_delayed_or_currently_publishing_during_recovery_scans(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![failing("action")])).await?;
    run_step(&scarlett, flow.id, "action").await;
    let id = failure_of(flow.id, "action").await.unwrap().id;

    let later = shifted(60);
    db::query!("UPDATE scarlett_failures SET sent_at = NULL, available_at = {later} WHERE id = {id}")
        .update()
        .await?;
    assert!(!scarlett.stalled(Some(flow.id)).await?);

    let earlier = shifted(-1);
    db::query!("UPDATE scarlett_failures SET available_at = {earlier}, publishing_until = {later} WHERE id = {id}")
        .update()
        .await?;
    assert!(!scarlett.stalled(Some(flow.id)).await?);
    assert_eq!(
        failure_of(flow.id, "action").await.unwrap().status,
        FailureStatus::Queued
    );

    // Once the publishing claim is gone the same hook counts as stalled.
    db::query!("UPDATE scarlett_failures SET publishing_until = NULL WHERE id = {id}")
        .update()
        .await?;
    assert!(scarlett.stalled(Some(flow.id)).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn exposes_admission_cooldown_and_slot_workflows_through_the_resolved_engine(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = Scarlett::resolve().await?;
    let slot = SubjectSlot::new("order", "100", "sync")?;

    scarlett.cooldown().await?;
    let held = scarlett
        .replace(slot.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![ok("first")])))
        })
        .await?
        .unwrap();
    assert_eq!(held.status, "held");
    assert_eq!(scarlett.current(&slot).await?, Some(held.id));

    scarlett.reopen().await?;
    assert_eq!(states_of(held.id).await, states([("first", "queued")]));

    run_step(&scarlett, held.id, "first").await;
    assert_eq!(status_of(held.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_invalid_global_scarlett_configuration_values(_app: Application) -> laravel::Result<()> {
    type Change = Box<dyn Fn(&mut ScarlettConfig)>;
    let cases: Vec<(&str, Change, &str)> = vec![
        (
            "zero lease_seconds",
            Box::new(|config| config.lease_seconds = 0),
            "scarlett.lease_seconds must be a positive integer.",
        ),
        (
            "zero worker_timeout",
            Box::new(|config| config.worker_timeout = 0),
            "scarlett.worker_timeout must be a positive integer.",
        ),
        (
            "negative delivery_retry_seconds",
            Box::new(|config| config.delivery_retry_seconds = -5),
            "scarlett.delivery_retry_seconds must be a positive integer.",
        ),
        (
            "zero transaction_attempts",
            Box::new(|config| config.transaction_attempts = 0),
            "scarlett.transaction_attempts must be a positive integer.",
        ),
        (
            "empty queue",
            Box::new(|config| config.queue = String::new()),
            "scarlett.queue must be a non-empty valid UTF-8 string of at most 255 characters.",
        ),
        (
            "oversized queue",
            Box::new(|config| config.queue = "q".repeat(256)),
            "scarlett.queue must be a non-empty valid UTF-8 string of at most 255 characters.",
        ),
        (
            "empty connection",
            Box::new(|config| config.connection = Some(String::new())),
            "scarlett.connection must be null or a non-empty valid UTF-8 string of at most 255 characters.",
        ),
        (
            "oversized connection",
            Box::new(|config| config.connection = Some("c".repeat(256))),
            "scarlett.connection must be null or a non-empty valid UTF-8 string of at most 255 characters.",
        ),
    ];

    ScarlettConfig::default().validate().unwrap();
    for (name, change, message) in cases {
        let mut config = ScarlettConfig::default();
        change(&mut config);

        let error = config.validate().unwrap_err();
        assert!(error.is::<InvalidArgument>(), "{name}");
        assert_eq!(error.to_string(), message, "{name}");
    }

    let edge = ScarlettConfig {
        queue: "q".repeat(255),
        connection: Some("c".repeat(255)),
        ..ScarlettConfig::default()
    };
    edge.validate().unwrap();

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_invalid_throttle_configuration_before_admission(_app: Application) -> laravel::Result<()> {
    for (name, max_requests, per_seconds) in [("bad", 0, 60), ("bad", 1, 0), ("bad", -1, 60), ("", 1, 60)] {
        let mut config = ScarlettConfig::default();
        config.throttles.insert(
            name.to_owned(),
            ThrottlePolicy {
                max_requests,
                per_seconds,
            },
        );

        let error = config.validate().unwrap_err();
        assert!(error.is::<InvalidArgument>());
        assert_eq!(
            error.to_string(),
            "scarlett.throttles entries require a non-empty name and positive integer max_requests and per_seconds."
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_invalid_execution_options_retry_and_verification_policies_before_admission(
    _app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();

    let cases: Vec<(&str, ExecutionOptions)> = vec![
        ("zero retry attempts", options().attempts(0)),
        ("negative retry attempts", options().attempts(-1)),
        ("empty retry backoff", options().backoff_seconds(Vec::new())),
        ("negative retry backoff", options().backoff_seconds(vec![-1])),
        ("zero verification attempts", options().verification_attempts(0)),
        (
            "empty verification backoff",
            options().verification_backoff_seconds(Vec::new()),
        ),
        (
            "negative verification backoff",
            options().verification_backoff_seconds(vec![-1]),
        ),
        ("zero worker timeout", options().worker_timeout(0)),
        (
            "worker timeout not below the lease",
            options().worker_timeout(60).lease_seconds(60),
        ),
    ];

    for (name, execution) in cases {
        let error = scarlett
            .start(Workflow::new(vec![
                Node::of::<FailureAware>("bad")
                    .input("name", "bad")
                    .execution(execution),
            ]))
            .await
            .unwrap_err();

        assert!(error.is::<InvalidArgument>(), "{name}: {error}");
    }
    fake.assert_nothing_pushed();
    assert!(fake.pushed::<ExecuteStep>().is_empty());

    Ok(())
}

#[test]
fn returns_the_scheduled_delay_for_a_list_backoff_and_reuses_its_last_entry() {
    let scarlett = engine(|config| config.retry.backoff_seconds = vec![0, 5]);

    assert_eq!(BudgetRetryPolicy.delay(1, false, None, &scarlett), 0);
    assert_eq!(BudgetRetryPolicy.delay(2, false, None, &scarlett), 5);
    assert_eq!(BudgetRetryPolicy.delay(9, false, None, &scarlett), 5);
    assert_eq!(BudgetRetryPolicy.delay(0, false, None, &scarlett), 0);

    assert!(BudgetRetryPolicy.permits(2, false, None, &scarlett));
    assert!(!BudgetRetryPolicy.permits(3, false, None, &scarlett));
}
