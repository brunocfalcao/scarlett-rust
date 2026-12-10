//! Port of tests/Feature/LifecycleTest.php: the ordinary sequence, parallel, child and rescue paths.

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{Node, Workflow};
use serde_json::json;

use crate::common::*;

#[laravel::test(app = crate::common::create)]
async fn holds_the_parallel_barrier_until_both_outcomes_and_constructs_the_successor_late(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Controlled>("a").input("name", "a").input("value", 42),
            ok("b"),
            Node::of::<Controlled>("c")
                .stage(1)
                .input("name", "c")
                .input_from("value", "a"),
        ]))
        .await?;
    let id = workflow.id;

    assert!(probe::entries(id, "constructed").is_empty());

    run_step(&scarlett, id, "a").await;
    assert_eq!(
        states_of(id).await,
        states([("a", "completed"), ("b", "queued"), ("c", "pending")])
    );

    run_step(&scarlett, id, "b").await;
    assert_eq!(states_of(id).await["c"], "queued");
    assert_eq!(
        probe::entries(id, "constructed"),
        vec![json!(["a", 42]), json!(["b", null])]
    );

    run_step(&scarlett, id, "c").await;
    assert_eq!(
        probe::entries(id, "constructed"),
        vec![json!(["a", 42]), json!(["b", null]), json!(["c", 42])]
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn waits_for_nested_children_before_releasing_the_parent_successor(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            ok("child").parent("parent"),
            ok("grandchild").parent("child"),
            ok("after").stage(1),
        ]))
        .await?;
    let id = workflow.id;

    assert_eq!(
        states_of(id).await,
        states([
            ("after", "pending"),
            ("child", "pending"),
            ("grandchild", "pending"),
            ("parent", "queued")
        ])
    );

    run_step(&scarlett, id, "parent").await;
    assert_eq!(
        states_of(id).await,
        states([
            ("after", "pending"),
            ("child", "queued"),
            ("grandchild", "pending"),
            ("parent", "waitingforchildren")
        ])
    );

    run_step(&scarlett, id, "child").await;
    run_step(&scarlett, id, "grandchild").await;
    assert_eq!(
        states_of(id).await,
        states([
            ("after", "queued"),
            ("child", "completed"),
            ("grandchild", "completed"),
            ("parent", "completed")
        ])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn propagates_failure_and_activates_only_the_applicable_recovery_path(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![
            controlled("a", "fail"),
            ok("b").stage(1),
            ok("rescue").rescues("a"),
        ]))
        .await?;
    let id = workflow.id;

    assert_eq!(
        states_of(id).await,
        states([("a", "queued"), ("b", "pending"), ("rescue", "pending")])
    );

    run_step(&scarlett, id, "a").await;
    assert_eq!(
        states_of(id).await,
        states([("a", "failed"), ("b", "cancelled"), ("rescue", "queued")])
    );
    assert!(probe::counts(id, "action:").is_empty());

    run_step(&scarlett, id, "rescue").await;
    assert_eq!(status_of(id).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn skips_work_without_executing_its_action_and_continues_the_next_stage(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![controlled("a", "skip"), ok("b").stage(1)]))
        .await?;

    run_step(&scarlett, workflow.id, "a").await;

    assert_eq!(
        states_of(workflow.id).await,
        states([("a", "skipped"), ("b", "queued")])
    );
    assert!(probe::counts(workflow.id, "action:").is_empty());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn skips_a_whole_predefined_subtree_and_leaves_unrelated_branches_untouched(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![
            controlled("parent", "skip"),
            ok("child").parent("parent"),
            ok("leaf").parent("child"),
            ok("peer"),
            ok("after").stage(1),
        ]))
        .await?;

    run_step(&scarlett, workflow.id, "parent").await;

    assert_eq!(
        states_of(workflow.id).await,
        states([
            ("after", "pending"),
            ("child", "skipped"),
            ("leaf", "skipped"),
            ("parent", "skipped"),
            ("peer", "queued")
        ])
    );
    assert!(probe::counts(workflow.id, "action:").is_empty());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn cancels_queued_children_once_their_parent_fails(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            controlled("failed", "fail").parent("parent"),
            ok("queued").parent("parent"),
        ]))
        .await?;
    let id = workflow.id;

    run_step(&scarlett, id, "parent").await;
    assert_eq!(states_of(id).await["queued"], "queued");

    run_step(&scarlett, id, "failed").await;
    assert_eq!(
        states_of(id).await,
        states([("failed", "failed"), ("parent", "failed"), ("queued", "cancelled")])
    );

    run_step(&scarlett, id, "queued").await;
    assert_eq!(probe::counts(id, "action:"), [("parent".to_owned(), 1)].into());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_numeric_looking_parent_keys_distinct(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for (root, branch) in [("1", "1.0"), ("01", "1"), ("1e1", "10"), ("a", "a.0")] {
        let leaf = format!("{branch}.leaf");
        let workflow = scarlett
            .start(Workflow::new(vec![
                ok(root),
                ok(branch).parent(root),
                ok(&leaf).parent(branch),
            ]))
            .await?;

        assert_eq!(status_of(workflow.id).await, "running");

        run_step(&scarlett, workflow.id, root).await;
        run_step(&scarlett, workflow.id, branch).await;
        run_step(&scarlett, workflow.id, &leaf).await;

        assert_eq!(status_of(workflow.id).await, "completed", "root {root}");
        assert!(states_of(workflow.id).await.values().all(|state| state == "completed"));
        assert_eq!(states_of(workflow.id).await.len(), 3);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn persists_progression_failure_reasons_for_recovery_consumers(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            controlled("child", "fail").parent("parent"),
            ok("after").stage(1),
        ]))
        .await?;

    run_step(&scarlett, workflow.id, "parent").await;
    run_step(&scarlett, workflow.id, "child").await;

    assert_eq!(
        step(workflow.id, "parent").await.error.as_deref(),
        Some("A child failed.")
    );
    assert_eq!(
        step(workflow.id, "after").await.error.as_deref(),
        Some("Prerequisite did not succeed.")
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn binds_results_from_a_zero_valued_parent_or_rescue_owner_key(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for (key, rescue) in [("0", false), ("0", true), ("owner", false), ("owner", true)] {
        let owner = Node::of::<Controlled>(key)
            .input("name", "owner")
            .input("mode", if rescue { "verify" } else { "success" })
            .input("value", 42)
            .execution(options().verification_attempts(1));
        let consumer = Node::of::<Echo>("consumer").input_from("value", key);
        let consumer = if rescue {
            consumer.rescues(key)
        } else {
            consumer.parent(key)
        };

        let workflow = scarlett.start(Workflow::new(vec![owner, consumer])).await?;
        let id = workflow.id;

        assert_eq!(step(id, "consumer").await.state.as_str(), "pending");

        run_step(&scarlett, id, key).await;
        assert_eq!(
            step(id, "consumer").await.state.as_str(),
            "queued",
            "key {key} rescue {rescue}"
        );

        run_step(&scarlett, id, "consumer").await;
        assert_eq!(step(id, "consumer").await.result, Some(json!(42)));
        assert_eq!(status_of(id).await, if rescue { "failed" } else { "completed" });
    }

    Ok(())
}
