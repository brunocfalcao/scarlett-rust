//! Port of tests/Collision/ParentChildTest.php.

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{Decision, Workflow};
use serde_json::json;

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

const WAITING: &str = "waitingforchildren";

async fn settles_nested_parents_once_when_the_last_leaves_finish_concurrently(
    app: &Application,
    round: i64,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(
            Workflow::new(vec![
                ok("root"),
                ok("left").parent("root"),
                ok("right").parent("root"),
                ok("a").parent("left"),
                ok("b").parent("right"),
                ok("after").stage(1),
            ])
            .metadata(json!({ "round": round })),
        )
        .await?;
    for key in ["root", "left", "right"] {
        run_step(&scarlett, flow.id, key).await;
    }
    let mut operations = Vec::new();
    for key in ["a", "b"] {
        operations.push(harness::finish(
            &scarlett,
            harness::saved(&scarlett, flow.id, key, json!(key)).await,
        ));
    }
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("a", "running"),
            ("after", "pending"),
            ("b", "running"),
            ("left", WAITING),
            ("right", WAITING),
            ("root", WAITING)
        ])
    );

    let results = race(Lock::Workflow(flow.id), operations).await?;

    assert_eq!(results, vec![true, true]);
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("a", "completed"),
            ("after", "queued"),
            ("b", "completed"),
            ("left", "completed"),
            ("right", "completed"),
            ("root", "completed")
        ])
    );
    for key in ["root", "left", "right"] {
        assert_eq!(
            harness::history_count(step(flow.id, key).await.id, "completed").await,
            1,
            "{key}"
        );
    }
    assert_eq!(harness::delivery_count(step(flow.id, "after").await.id).await, 1);

    run_step(&scarlett, flow.id, "after").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

cases!(settles_nested_parents_once_when_the_last_leaves_finish_concurrently:
    settles_nested_parents_once_when_the_last_leaves_finish_concurrently_round_1(1),
    settles_nested_parents_once_when_the_last_leaves_finish_concurrently_round_2(2),
    settles_nested_parents_once_when_the_last_leaves_finish_concurrently_round_3(3),
);

async fn admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently(
    app: &Application,
    round: i64,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(
            Workflow::new(vec![
                ok("parent"),
                controlled("child", "fail").parent("parent"),
                ok("a").rescues("child"),
                ok("b").rescues("child"),
                ok("parent-rescue").rescues("parent"),
                ok("after").stage(1),
            ])
            .metadata(json!({ "round": round })),
        )
        .await?;
    run_step(&scarlett, flow.id, "parent").await;
    run_step(&scarlett, flow.id, "child").await;
    let mut attempts = Vec::new();
    for key in ["a", "b"] {
        attempts.push(harness::saved(&scarlett, flow.id, key, json!(null)).await);
    }
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("a", "running"),
            ("after", "pending"),
            ("b", "running"),
            ("child", "failed"),
            ("parent", WAITING),
            ("parent-rescue", "pending")
        ])
    );

    let results = race(
        Lock::Workflow(flow.id),
        attempts
            .iter()
            .map(|attempt| harness::finish(&scarlett, *attempt))
            .collect(),
    )
    .await?;

    assert_eq!(results, vec![true, true]);
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("a", "completed"),
            ("after", "cancelled"),
            ("b", "completed"),
            ("child", "failed"),
            ("parent", "failed"),
            ("parent-rescue", "queued")
        ])
    );
    assert_eq!(
        harness::history_count(step(flow.id, "parent").await.id, "failed").await,
        1
    );
    assert_eq!(
        harness::delivery_count(step(flow.id, "parent-rescue").await.id).await,
        1
    );
    for (id, attempt) in attempts {
        assert!(!scarlett.finish(id, attempt).await?);
    }

    run_step(&scarlett, flow.id, "parent-rescue").await;
    assert_eq!(status_of(flow.id).await, "failed");

    Ok(())
}

cases!(admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently:
    admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently_round_1(1),
    admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently_round_2(2),
    admits_ancestor_recovery_once_when_the_last_parallel_child_rescues_finish_concurrently_round_3(3),
);

async fn never_completes_the_parent_when_a_last_child_failure_races_another_child_completion(
    app: &Application,
    round: i64,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(
            Workflow::new(vec![
                ok("root"),
                ok("branch").parent("root"),
                ok("a").parent("branch"),
                ok("b").parent("branch"),
                ok("after").stage(1),
                ok("rescue").rescues("root"),
            ])
            .metadata(json!({ "round": round })),
        )
        .await?;
    run_step(&scarlett, flow.id, "root").await;
    run_step(&scarlett, flow.id, "branch").await;
    let a = harness::saved(&scarlett, flow.id, "a", json!("a")).await;
    let (b, b_attempt) = harness::saved(&scarlett, flow.id, "b", json!("b")).await;
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("a", "running"),
            ("after", "pending"),
            ("b", "running"),
            ("branch", WAITING),
            ("rescue", "pending"),
            ("root", WAITING)
        ])
    );
    let failing = scarlett.clone();

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            harness::finish(&scarlett, a),
            operation(async move { failing.decide(b, b_attempt, Decision::fail()).await }),
        ],
    )
    .await?;

    assert_eq!(results, vec![true, true]);
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("a", "completed"),
            ("after", "cancelled"),
            ("b", "failed"),
            ("branch", "failed"),
            ("rescue", "queued"),
            ("root", "failed")
        ])
    );
    for key in ["root", "branch"] {
        assert_eq!(
            harness::history_count(step(flow.id, key).await.id, "completed").await,
            0,
            "{key}"
        );
    }
    assert_eq!(harness::delivery_count(step(flow.id, "after").await.id).await, 0);

    run_step(&scarlett, flow.id, "rescue").await;
    assert_eq!(status_of(flow.id).await, "failed");

    Ok(())
}

cases!(never_completes_the_parent_when_a_last_child_failure_races_another_child_completion:
    never_completes_the_parent_when_a_last_child_failure_races_another_child_completion_round_1(1),
    never_completes_the_parent_when_a_last_child_failure_races_another_child_completion_round_2(2),
    never_completes_the_parent_when_a_last_child_failure_races_another_child_completion_round_3(3),
);

async fn revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish(
    app: &Application,
    round: i64,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(
            Workflow::new(vec![
                ok("root"),
                ok("branch").parent("root"),
                ok("leaf").parent("branch"),
                ok("after").stage(1),
            ])
            .metadata(json!({ "round": round })),
        )
        .await?;
    run_step(&scarlett, flow.id, "root").await;
    run_step(&scarlett, flow.id, "branch").await;
    let leaf = harness::saved(&scarlett, flow.id, "leaf", json!("saved")).await;
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("after", "pending"),
            ("branch", WAITING),
            ("leaf", "running"),
            ("root", WAITING)
        ])
    );
    let (revoker, workflow_id) = (scarlett.clone(), flow.id);

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            harness::finish(&scarlett, leaf),
            operation(async move { revoker.cancel_workflow(workflow_id).await }),
        ],
    )
    .await?;

    assert!(results[1]);
    let settled = if results[0] { "completed" } else { "cancelled" };
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("after", "cancelled"),
            ("branch", settled),
            ("leaf", settled),
            ("root", settled)
        ])
    );
    assert_eq!(status_of(flow.id).await, "cancelled");
    assert!(!scarlett.finish(leaf.0, leaf.1).await?);
    let after = step(flow.id, "after").await;
    assert!(
        scarlett
            .claim(after.id, after.attempt.unwrap_or_else(laravel::str::uuid))
            .await?
            .is_none()
    );

    Ok(())
}

cases!(revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish:
    revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish_round_1(1),
    revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish_round_2(2),
    revokes_the_whole_nested_tree_while_its_last_child_tries_to_finish_round_3(3),
);

async fn keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt(
    app: &Application,
    round: i64,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(
            Workflow::new(vec![
                ok("root"),
                ok("branch").parent("root"),
                ok("leaf").parent("branch"),
                ok("after").stage(1),
            ])
            .metadata(json!({ "round": round })),
        )
        .await?;
    run_step(&scarlett, flow.id, "root").await;
    run_step(&scarlett, flow.id, "branch").await;
    let leaf = harness::saved(&scarlett, flow.id, "leaf", json!("saved")).await;
    expire_lease(leaf.0).await;
    assert_eq!(states_of(flow.id).await["root"], WAITING);
    let recoverer = scarlett.clone();

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            operation(async move { recoverer.recover(leaf.0).await }),
            harness::finish(&scarlett, leaf),
        ],
    )
    .await?;

    assert_eq!(results, vec![true, false]);
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("after", "pending"),
            ("branch", WAITING),
            ("leaf", "queued"),
            ("root", WAITING)
        ])
    );
    assert_ne!(step(flow.id, "leaf").await.attempt, Some(leaf.1));

    app.travel(5.seconds());
    run_step(&scarlett, flow.id, "leaf").await;
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("after", "queued"),
            ("branch", "completed"),
            ("leaf", "completed"),
            ("root", "completed")
        ])
    );

    Ok(())
}

cases!(keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt:
    keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt_round_1(1),
    keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt_round_2(2),
    keeps_ancestors_waiting_while_recovery_replaces_an_expired_child_attempt_round_3(3),
);
