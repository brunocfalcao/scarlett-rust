//! Port of tests/Collision/TransactionSnapshotTest.php.

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{Decision, FailureStatus, Node, StepState, Workflow, clock};
use serde_json::json;

use crate::common::*;
use crate::harness::{self, operation};

async fn uses_current_sibling_outcomes_to_advance_a_join_or_cascade_inside_a_consumer_transaction(
    app: &Application,
    recovery: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let nodes = if recovery {
        vec![
            ok("parent"),
            controlled("child", "fail").parent("parent"),
            ok("a").rescues("child"),
            ok("b").rescues("child"),
            ok("next").rescues("parent"),
        ]
    } else {
        vec![ok("a"), ok("b"), ok("next").stage(1)]
    };
    let flow = scarlett.start(Workflow::new(nodes)).await?;
    let unrelated = scarlett.start(Workflow::new(vec![ok("unrelated")])).await?;
    if recovery {
        run_step(&scarlett, flow.id, "parent").await;
        run_step(&scarlett, flow.id, "child").await;
    }
    let a = harness::saved(&scarlett, flow.id, "a", json!(null)).await;
    let b = harness::saved(&scarlett, flow.id, "b", json!(null)).await;
    let (workflow_id, outside, inside) = (flow.id, scarlett.clone(), scarlett.clone());

    let finished = harness::outer_transaction(
        operation(async move {
            assert_eq!(step(workflow_id, "a").await.state, StepState::Running);

            Ok(())
        }),
        operation(async move {
            assert!(outside.finish(a.0, a.1).await?);

            Ok(())
        }),
        operation(async move {
            assert_eq!(step(workflow_id, "a").await.state, StepState::Completed);

            inside.finish(b.0, b.1).await
        }),
        true,
    )
    .await?;

    assert!(finished);
    assert_eq!(states_of(flow.id).await["next"], "queued");
    assert_eq!(states_of(unrelated.id).await, states([("unrelated", "queued")]));

    run_step(&scarlett, flow.id, "next").await;
    assert_eq!(status_of(flow.id).await, if recovery { "failed" } else { "completed" });

    Ok(())
}

cases!(uses_current_sibling_outcomes_to_advance_a_join_or_cascade_inside_a_consumer_transaction:
    uses_current_sibling_outcomes_to_advance_a_join_inside_a_consumer_transaction(false),
    uses_current_sibling_outcomes_to_advance_a_cascade_inside_a_consumer_transaction(true),
);

#[laravel::test(app = crate::harness::create)]
async fn uses_current_failure_hook_outcomes_for_parent_admission_and_workflow_settlement(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("parent").input("name", "parent"),
            Node::of::<FailureAware>("a").parent("parent").input("name", "a"),
            Node::of::<FailureAware>("b").parent("parent").input("name", "b"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "parent").await;
    let mut claimed = Vec::new();
    for key in ["a", "b"] {
        claimed.push(harness::claimed(&scarlett, flow.id, key).await);
    }
    for (id, attempt) in claimed {
        assert!(scarlett.decide(id, attempt, Decision::fail()).await?);
    }

    let a = failure_of(flow.id, "a").await.unwrap();
    let b = failure_of(flow.id, "b").await.unwrap();
    let parent = failure_of(flow.id, "parent").await.unwrap();
    let (a_attempt, b_attempt) = (a.attempt.unwrap(), b.attempt.unwrap());
    assert!(scarlett.claim_failure(a.id, a_attempt).await?.is_some());
    assert!(scarlett.claim_failure(b.id, b_attempt).await?.is_some());
    let (a_id, b_id, parent_id) = (a.id, b.id, parent.id);
    let (outside, inside) = (scarlett.clone(), scarlett.clone());

    harness::outer_transaction(
        operation(async move {
            assert_eq!(harness::failure(a_id).await.status, FailureStatus::Running);
            assert_eq!(harness::failure(parent_id).await.status, FailureStatus::Pending);

            Ok(())
        }),
        operation(async move {
            assert!(outside.complete_failure(a_id, a_attempt).await?);

            Ok(())
        }),
        operation(async move {
            assert!(inside.complete_failure(b_id, b_attempt).await?);

            let current_parent = harness::failure(parent_id).await;
            assert_eq!(current_parent.status, FailureStatus::Queued);
            let parent_attempt = current_parent.attempt.unwrap();
            inside.claim_failure(parent_id, parent_attempt).await?;
            assert!(inside.complete_failure(parent_id, parent_attempt).await?);

            Ok(())
        }),
        true,
    )
    .await?;

    assert_eq!(status_of(flow.id).await, "failed");
    for id in [a_id, b_id, parent_id] {
        assert_eq!(harness::failure(id).await.status, FailureStatus::Completed);
    }

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn preserves_a_concurrently_completed_step_when_cancelling_from_a_consumer_transaction(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a"), ok("b")])).await?;
    let a = harness::saved(&scarlett, flow.id, "a", json!(null)).await;
    harness::saved(&scarlett, flow.id, "b", json!(null)).await;
    let (workflow_id, outside, inside) = (flow.id, scarlett.clone(), scarlett.clone());

    let cancelled = harness::outer_transaction(
        operation(async move {
            assert_eq!(step(workflow_id, "a").await.state, StepState::Running);

            Ok(())
        }),
        operation(async move {
            outside.finish(a.0, a.1).await?;

            Ok(())
        }),
        operation(async move { inside.cancel_workflow(workflow_id).await }),
        true,
    )
    .await?;

    assert!(cancelled);
    assert_eq!(
        states_of(flow.id).await,
        states([("a", "completed"), ("b", "cancelled")])
    );
    assert_eq!(status_of(flow.id).await, "cancelled");

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn archives_settled_work_after_a_failure_hook_completes_in_another_connection(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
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
    let (failure_id, attempt, workflow_id) = (failure.id, failure.attempt.unwrap(), flow.id);
    assert!(scarlett.claim_failure(failure_id, attempt).await?.is_some());
    let (outside, inside) = (scarlett.clone(), scarlett.clone());

    let archived = harness::outer_transaction(
        operation(async move {
            assert_eq!(harness::failure(failure_id).await.status, FailureStatus::Running);

            Ok(())
        }),
        operation(async move {
            outside.complete_failure(failure_id, attempt).await?;

            Ok(())
        }),
        operation(async move { inside.archive(workflow_id).await }),
        true,
    )
    .await?;

    assert!(archived);
    let settled = workflow(flow.id).await;
    assert_eq!(settled.status, "failed");
    assert!(
        settled
            .archived_at
            .is_some_and(|at| at > clock::after(clock::now(), -86_400))
    );

    Ok(())
}
