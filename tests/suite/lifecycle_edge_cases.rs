//! Port of tests/Feature/LifecycleEdgeCasesTest.php.

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{
    Context, Decision, ExceptionHandler, Failure, FailureCause, FailureRecord, FailureStatus, InvalidArgument, Node,
    Outcome, StepRecord, StepState, Throttled, Workflow, WorkflowRecord, clock,
};
use serde_json::{Value, json};

use crate::common::*;

fn seconds_until(step: &StepRecord) -> i64 {
    (step.available_at.unwrap().as_microsecond() - clock::now().as_microsecond()) / 1_000_000
}

#[laravel::test(app = crate::common::create)]
async fn progresses_multi_entry_backoff_schedules_and_clamps_beyond_the_final_entry_for_action_and_verification_retries(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("action-retry", "throw").execution(options().attempts(5).backoff_seconds(vec![2, 5, 10])),
            controlled("verify-retry", "verify").execution(
                options()
                    .verification_attempts(4)
                    .verification_backoff_seconds(vec![3, 9]),
            ),
        ]))
        .await?;
    let id = flow.id;

    let mut action_delays = Vec::new();
    for _attempt in 1..=4 {
        run_step(&scarlett, id, "action-retry").await;
        let delay = seconds_until(&step(id, "action-retry").await);
        action_delays.push(delay);
        app.travel(delay.seconds());
    }
    run_step(&scarlett, id, "action-retry").await;

    assert_eq!(action_delays, vec![2, 5, 10, 10]);
    let failed = step(id, "action-retry").await;
    assert_eq!(failed.state, StepState::Failed);
    assert_eq!(failed.failures, 5);
    assert_eq!(probe::count(id, "action:action-retry"), 5);

    let mut verify_delays = Vec::new();
    for _attempt in 1..=3 {
        run_step(&scarlett, id, "verify-retry").await;
        let delay = seconds_until(&step(id, "verify-retry").await);
        verify_delays.push(delay);
        app.travel(delay.seconds());
    }
    run_step(&scarlett, id, "verify-retry").await;

    assert_eq!(verify_delays, vec![3, 9, 9]);
    let failed = step(id, "verify-retry").await;
    assert_eq!(failed.state, StepState::Failed);
    assert_eq!(failed.verifications, 4);
    assert_eq!(failed.failures, 0);
    assert_eq!(probe::count(id, "action:verify-retry"), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn retries_verification_on_thrown_errors_without_re_running_handle_and_exhausts_to_failed(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<LifecycleEdge>("verify-throw")
                .input("mode", "verify-throw")
                .execution(options().verification_attempts(2).verification_backoff_seconds(vec![4])),
            ok("after").stage(1),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "verify-throw").await;
    let waiting = step(id, "verify-throw").await;
    assert_eq!(waiting.state, StepState::Queued);
    assert_eq!(waiting.verifications, 1);
    assert_eq!(waiting.failures, 0);
    assert_eq!(waiting.error.as_deref(), Some("Verification exploded."));
    assert_eq!(probe::count(id, "edge-actions"), 1);

    app.travel(4.seconds());
    run_step(&scarlett, id, "verify-throw").await;

    assert_eq!(
        states_of(id).await,
        states([("after", "cancelled"), ("verify-throw", "failed")])
    );
    assert_eq!(probe::count(id, "edge-actions"), 1);
    assert_eq!(probe::count(id, "edge-verifications"), 2);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn completes_directly_from_before_without_invoking_handle_while_still_running_verify(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<LifecycleEdge>("pre-complete")
                .input("mode", "before-complete")
                .input("value", json!({ "done": true })),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "pre-complete").await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(probe::count(flow.id, "edge-actions"), 0);
    assert_eq!(probe::count(flow.id, "edge-verifications"), 1);
    assert_eq!(
        step(flow.id, "pre-complete").await.result,
        Some(json!({ "done": true }))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn settles_immediately_when_on_exception_returns_skip_stop_or_fail_without_spending_retry_budget(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let cases = [
        ("exception-skip", "skipped", "completed", None),
        ("exception-stop", "stopped", "failed", Some("Stopped by onException.")),
        ("exception-fail", "failed", "failed", Some("Failed by onException.")),
    ];

    for (mode, expected_state, expected_status, expected_error) in cases {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<LifecycleEdge>("step")
                    .input("mode", mode)
                    .execution(options().attempts(3)),
                ok("after").stage(1),
            ]))
            .await?;
        let id = flow.id;

        run_step(&scarlett, id, "step").await;

        let settled = step(id, "step").await;
        assert_eq!(settled.state.as_str(), expected_state, "{mode}");
        assert_eq!(settled.failures, 0, "{mode}");
        if let Some(expected_error) = expected_error {
            assert_eq!(settled.error.as_deref(), Some(expected_error), "{mode}");
        }
        assert_eq!(
            step(id, "after").await.state.as_str(),
            if mode == "exception-skip" {
                "queued"
            } else {
                "cancelled"
            }
        );

        if mode == "exception-skip" {
            run_step(&scarlett, id, "after").await;
        }
        assert_eq!(status_of(id).await, expected_status, "{mode}");
    }

    Ok(())
}

struct CompletingInputHandler;

impl ExceptionHandler for CompletingInputHandler {
    fn decide(&self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(Decision::complete("should-not-complete"))
    }
}

struct ExpandingInputHandler;

impl ExceptionHandler for ExpandingInputHandler {
    fn decide(&self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(Decision::children(Outcome::children(vec![ok("should-not-expand")])))
    }
}

#[laravel::test(app = crate::common::create)]
async fn rejects_input_exception_handlers_returning_complete_or_children_decisions(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    for handler in ["complete", "children"] {
        let scarlett = if handler == "complete" {
            provider().input_exception_handler(CompletingInputHandler).build()
        } else {
            provider().input_exception_handler(ExpandingInputHandler).build()
        };

        // The rescue binds the result of the failed step it rescues, which can never resolve.
        let flow = scarlett
            .start(Workflow::new(vec![
                controlled("owner", "fail"),
                Node::of::<FailureAware>("broken")
                    .rescues("owner")
                    .input("name", "broken")
                    .input_from("value", "owner"),
            ]))
            .await?;
        let id = flow.id;

        run_step(&scarlett, id, "owner").await;
        run_step(&scarlett, id, "broken").await;

        let broken = step(id, "broken").await;
        assert_eq!(broken.state, StepState::Failed, "{handler}");
        assert_eq!(
            broken.error.as_deref(),
            Some("Input exception handlers cannot complete or expand an unconstructed step."),
            "{handler}"
        );
        assert_eq!(
            failure_of(id, "broken").await.unwrap().cause,
            FailureCause::HandlerCrashed,
            "{handler}"
        );
        assert_eq!(step_count(id).await, 2, "{handler}");
    }

    Ok(())
}

#[test]
fn a_throttled_request_keeps_its_delay_and_default_message() {
    use std::error::Error as _;

    let upstream = std::io::Error::other("upstream rate limited");
    let throttled = Throttled::new(30);

    assert_eq!(throttled.seconds, 30);
    assert_eq!(throttled.to_string(), "Work temporarily throttled.");
    assert_eq!(throttled.code, None);
    assert!(throttled.source().is_none());

    let rich = Throttled::new(12)
        .with_message("Provider asked to wait.")
        .with_code(429)
        .with_source(upstream);
    assert_eq!(rich.seconds, 12);
    assert_eq!(rich.to_string(), "Provider asked to wait.");
    assert_eq!(rich.code, Some(429));
    assert_eq!(
        rich.source().map(ToString::to_string).as_deref(),
        Some("upstream rate limited")
    );

    assert_eq!(Throttled::new(0).seconds, 0);
    assert_eq!(Decision::throttle(0).delay, Some(0));
    assert_eq!(Decision::retry_after(7).delay, Some(7));
    assert_eq!(Decision::retry().delay, None);
}

#[test]
fn rejects_failure_literal_input_for_non_literal_or_missing_bindings() {
    let failure = Failure {
        id: laravel::str::uuid(),
        cause: FailureCause::Decided,
        reason: Some("Boom".to_owned()),
        step_key: "step".to_owned(),
        step_class: "controlled".to_owned(),
        bindings: json!({
            "service": { "kind": "service", "class": "stdClass" },
            "result": { "kind": "result", "step": "prev" },
            "label": { "kind": "literal", "payload": "kept" },
            "nothing": { "kind": "literal", "payload": null },
        }),
        subject_type: None,
        subject_id: None,
        metadata: json!({}),
        preparation_error: None,
    };

    for name in ["service", "result", "missing"] {
        let error = failure.literal_input(name).unwrap_err();
        assert!(error.is::<InvalidArgument>());
        assert_eq!(
            error.to_string(),
            format!("Failure input {name} is not a stored literal.")
        );
    }

    assert_eq!(failure.literal_input("label").unwrap(), json!("kept"));
    assert_eq!(failure.literal_input("nothing").unwrap(), Value::Null);
}

#[laravel::test(app = crate::common::create)]
async fn reports_can_retry_accurately_at_final_attempts_and_expired_leases_for_both_step_and_failure_hooks(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let fallback = |key: &str, label: &str| Node::of::<FallbackOnlyFailure>(key).input("label", label);

    let flow = scarlett
        .start(Workflow::new(vec![
            fallback("step", "single").execution(options().attempts(1)),
        ]))
        .await?;
    let single = step(flow.id, "step").await;
    scarlett.claim(single.id, single.attempt.unwrap()).await?;
    let step_context = scarlett.context(flow.id, single.id, single.attempt.unwrap(), 0, None);
    assert!(!step_context.can_retry().await?);

    let multi = scarlett
        .start(Workflow::new(vec![
            fallback("multi", "multi").execution(options().attempts(2).backoff_seconds(vec![0])),
        ]))
        .await?;
    let multi_step = step(multi.id, "multi").await;
    scarlett.claim(multi_step.id, multi_step.attempt.unwrap()).await?;
    let multi_context = scarlett.context(multi.id, multi_step.id, multi_step.attempt.unwrap(), 0, None);
    assert!(multi_context.can_retry().await?);

    expire_lease(multi_step.id).await;
    assert!(!multi_context.can_retry().await?);

    let failed_flow = scarlett
        .start(Workflow::new(vec![
            fallback("failing", "single").execution(options().attempts(1)),
        ]))
        .await?;
    let failed_step = step(failed_flow.id, "failing").await;
    run_step(&scarlett, failed_flow.id, "failing").await;
    let failure = failure_of(failed_flow.id, "failing").await.unwrap();
    scarlett.claim_failure(failure.id, failure.attempt.unwrap()).await?;
    let failure_context = scarlett.context(
        failed_flow.id,
        failed_step.id,
        failure.attempt.unwrap(),
        0,
        Some(failure.id),
    );
    assert!(failure_context.is_current().await?);
    assert!(!failure_context.can_retry().await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn reports_the_budget_of_the_phase_it_runs_in_when_action_and_verification_budgets_differ(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for (action_attempts, verification_attempts, action_phase, verify_phase) in
        [(1, 3, false, true), (3, 1, true, false)]
    {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<FallbackOnlyFailure>("step")
                    .input("label", "asymmetric")
                    .execution(
                        options()
                            .attempts(action_attempts)
                            .verification_attempts(verification_attempts),
                    ),
            ]))
            .await?;
        let claimed = step(flow.id, "step").await;
        let attempt = claimed.attempt.unwrap();
        scarlett.claim(claimed.id, attempt).await?;
        let context = scarlett.context(flow.id, claimed.id, attempt, 0, None);

        assert_eq!(context.can_retry().await?, action_phase);

        scarlett.save_action(claimed.id, attempt, json!("saved")).await?;
        assert_eq!(context.can_retry().await?, verify_phase);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn delegates_on_failure_to_on_failure_without_instance(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FallbackOnlyFailure>("fallback").input("label", "delegated-ok"),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "fallback").await;
    assert_eq!(
        step(flow.id, "fallback").await.error.as_deref(),
        Some("Fallback delegation.")
    );
    run_failure(&scarlett, flow.id, "fallback").await;

    assert_eq!(
        failure_of(flow.id, "fallback").await.unwrap().status,
        FailureStatus::Completed
    );
    assert_eq!(probe::entries(flow.id, "fallback"), vec![json!(["delegated-ok", null])]);
    assert_eq!(
        workflow(flow.id).await.metadata,
        Some(json!({ "delegated": "delegated-ok" }))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_runtime_child_plans_whose_result_source_is_a_nested_grandchild_or_rescue_node(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let cases = [
        (vec![ok("child"), ok("grandchild").parent("child")], "grandchild"),
        (vec![ok("child"), ok("rescue").rescues("child")], "rescue"),
    ];

    for (nodes, result_from) in cases {
        let flow = scarlett.start(Workflow::new(vec![ok("owner")])).await?;
        let owner = step(flow.id, "owner").await;
        scarlett.claim(owner.id, owner.attempt.unwrap()).await?;

        let error = scarlett
            .decide(
                owner.id,
                owner.attempt.unwrap(),
                Decision::children(Outcome::children(nodes).result_from(result_from)),
            )
            .await
            .unwrap_err();

        assert!(error.is::<InvalidArgument>());
        assert_eq!(
            error.to_string(),
            "The result source must be a direct child in this plan.",
            "{result_from}"
        );
        assert_eq!(step_count(flow.id).await, 1);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn settles_a_waiting_parent_as_cancelled_without_re_verifying_when_a_runtime_child_is_cancelled(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<LifecycleEdge>("parent").input("mode", "verify-throw"),
        ]))
        .await?;
    let parent = step(flow.id, "parent").await;
    scarlett.claim(parent.id, parent.attempt.unwrap()).await?;
    scarlett
        .decide(
            parent.id,
            parent.attempt.unwrap(),
            Decision::children(Outcome::children(vec![ok("runtime-child")])),
        )
        .await?;

    let child = step(flow.id, &format!("{}/runtime-child", parent.id)).await;
    assert!(scarlett.cancel(child.id, false).await?);

    let cancelled = step(flow.id, "parent").await;
    assert_eq!(cancelled.state, StepState::Cancelled);
    assert_eq!(cancelled.error.as_deref(), Some("A child was cancelled."));
    assert_eq!(status_of(flow.id).await, "cancelled");
    assert_eq!(probe::count(flow.id, "edge-verifications"), 0);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn waits_for_running_siblings_before_settling_a_waiting_parent_after_cancellation(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            ok("running-child").parent("parent"),
            ok("cancelled-child").parent("parent"),
            ok("pending-child").parent("parent").stage(1),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "parent").await;
    let running = step(id, "running-child").await;
    let attempt = running.attempt.unwrap();
    assert!(scarlett.claim(running.id, attempt).await?.is_some());
    assert!(scarlett.cancel(step(id, "cancelled-child").await.id, false).await?);

    assert_eq!(
        states_of(id).await,
        states([
            ("cancelled-child", "cancelled"),
            ("parent", "waitingforchildren"),
            ("pending-child", "cancelled"),
            ("running-child", "running"),
        ])
    );
    assert_eq!(status_of(id).await, "running");

    assert!(scarlett.save_action(running.id, attempt, Value::Null).await?);
    assert!(scarlett.finish(running.id, attempt).await?);

    assert_eq!(
        states_of(id).await,
        states([
            ("cancelled-child", "cancelled"),
            ("parent", "cancelled"),
            ("pending-child", "cancelled"),
            ("running-child", "completed"),
        ])
    );
    assert_eq!(status_of(id).await, "cancelled");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn deletes_an_active_workflow_including_running_and_rejects_non_positive_batch_sizes(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FallbackOnlyFailure>("fail-me").input("label", "x"),
            ok("blocked").stage(1),
        ]))
        .await?;
    let failed = step(flow.id, "fail-me").await;
    run_step(&scarlett, flow.id, "fail-me").await;

    assert!(!scarlett.delete(flow.id, false).await?);
    assert!(scarlett.delete(flow.id, true).await?);

    assert!(WorkflowRecord::find(flow.id).await?.is_none());
    assert!(StepRecord::for_workflow(flow.id).await?.is_empty());
    assert!(FailureRecord::for_workflow(flow.id).await?.is_empty());
    assert!(scarlett::HistoryRecord::for_step(failed.id).await?.is_empty());
    assert!(scarlett::DeliveryRecord::for_step(failed.id).await?.is_empty());

    for error in [
        scarlett.archive_before(clock::now(), 0).await.unwrap_err(),
        scarlett.purge(clock::now(), -1).await.unwrap_err(),
    ] {
        assert!(error.is::<InvalidArgument>());
        assert_eq!(error.to_string(), "Retention batch size must be a positive integer.");
    }

    Ok(())
}
