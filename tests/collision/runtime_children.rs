//! Port of tests/Collision/RuntimeChildrenTest.php.

use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{Decision, Node, Outcome, Scarlett, StepState, Workflow};
use serde_json::json;

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

fn children(scarlett: &Scarlett, (id, attempt): (Uuid, Uuid)) -> harness::Operation<bool> {
    let scarlett = scarlett.clone();

    operation(async move {
        scarlett
            .decide(
                id,
                attempt,
                Decision::children(Outcome::children(vec![Node::of::<Echo>("child")])),
            )
            .await
    })
}

async fn admits_one_runtime_plan_when_duplicate_current_attempts_race(
    app: &Application,
    round: i64,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![ok("parent")]).metadata(json!({ "round": round })))
        .await?;
    let parent = harness::claimed(&scarlett, flow.id, "parent").await;
    assert_eq!(step(flow.id, "parent").await.state, StepState::Running);

    let mut results = race(
        Lock::Workflow(flow.id),
        vec![children(&scarlett, parent), children(&scarlett, parent)],
    )
    .await?;
    results.sort_unstable();

    assert_eq!(results, vec![false, true]);
    assert_eq!(step_count(flow.id).await, 2);
    assert_eq!(step(flow.id, "parent").await.state, StepState::WaitingForChildren);

    run_step(&scarlett, flow.id, &format!("{}/child", parent.0)).await;
    run_step(&scarlett, flow.id, "parent").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

cases!(admits_one_runtime_plan_when_duplicate_current_attempts_race:
    admits_one_runtime_plan_when_duplicate_current_attempts_race_round_1(1),
    admits_one_runtime_plan_when_duplicate_current_attempts_race_round_2(2),
    admits_one_runtime_plan_when_duplicate_current_attempts_race_round_3(3),
);

async fn fences_runtime_admission_against_workflow_revocation(app: &Application, round: i64) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![ok("parent")]).metadata(json!({ "round": round })))
        .await?;
    let parent = harness::claimed(&scarlett, flow.id, "parent").await;
    let (revoker, workflow_id) = (scarlett.clone(), flow.id);

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            children(&scarlett, parent),
            operation(async move { revoker.cancel_workflow(workflow_id).await }),
        ],
    )
    .await?;

    assert!(results[1]);
    assert_eq!(step_count(flow.id).await, if results[0] { 2 } else { 1 });
    let states = states_of(flow.id).await;
    assert!(states.values().all(|state| state == "cancelled"), "{states:?}");
    assert_eq!(status_of(flow.id).await, "cancelled");

    Ok(())
}

cases!(fences_runtime_admission_against_workflow_revocation:
    fences_runtime_admission_against_workflow_revocation_round_1(1),
    fences_runtime_admission_against_workflow_revocation_round_2(2),
    fences_runtime_admission_against_workflow_revocation_round_3(3),
);

async fn rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt(
    app: &Application,
    round: i64,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![ok("parent")]).metadata(json!({ "round": round })))
        .await?;
    let parent = harness::claimed(&scarlett, flow.id, "parent").await;
    expire_lease(parent.0).await;
    let recoverer = scarlett.clone();

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            children(&scarlett, parent),
            operation(async move { recoverer.recover(parent.0).await }),
        ],
    )
    .await?;

    assert_eq!(results, vec![false, true]);
    assert_eq!(step_count(flow.id).await, 1);
    let recovered = step(flow.id, "parent").await;
    assert_eq!(recovered.state, StepState::Queued);
    assert_ne!(recovered.attempt, Some(parent.1));

    Ok(())
}

cases!(rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt:
    rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt_round_1(1),
    rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt_round_2(2),
    rejects_an_expired_plan_while_recovery_admits_the_replacement_attempt_round_3(3),
);
