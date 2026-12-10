//! Port of tests/Feature/RuntimeChildrenTest.php: children a step discovers while it runs.

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    ChildPhase, Decision, ExecuteStep, FailureStatus, InvalidArgument, MAX_KEY_LENGTH, Node, Outcome, Scarlett,
    StepRecord, Workflow, clock,
};
use serde_json::{Value, json};

use crate::common::*;

fn plan(nodes: Vec<Node>) -> Decision {
    Decision::children(Outcome::children(nodes))
}

fn plan_from(nodes: Vec<Node>, result_from: &str) -> Decision {
    Decision::children(Outcome::children(nodes).result_from(result_from))
}

/// Starts a workflow and claims its `parent` step, as a worker that is about to decide.
async fn claimed_parent(scarlett: &Scarlett, nodes: Vec<Node>) -> laravel::Result<(laravel::str::Uuid, StepRecord)> {
    let flow = scarlett.start(Workflow::new(nodes)).await?;
    let parent = step(flow.id, "parent").await;
    assert!(scarlett.claim(parent.id, parent.attempt.unwrap()).await?.is_some());

    Ok((flow.id, parent))
}

#[laravel::test(app = crate::common::create)]
async fn hands_off_nested_backups_and_verifies_the_effective_result_before_admitting_successors(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for entry in ["handle", "before", "exception"] {
        for value in [json!("answer"), Value::Null] {
            let flow = scarlett
                .start(Workflow::new(vec![
                    Node::of::<RuntimeParent>("original")
                        .input("depth", 2)
                        .input("entry", entry)
                        .input("value", value.clone()),
                    Node::of::<Controlled>("next")
                        .stage(1)
                        .input("name", "next")
                        .input_from("value", "original"),
                ]))
                .await?;
            let id = flow.id;
            let original = step(id, "original").await;
            let state = async |key: &str| step(id, key).await.state.as_str().to_owned();

            assert_eq!(
                states_of(id).await,
                states([("next", "pending"), ("original", "queued")])
            );

            run_step(&scarlett, id, "original").await;
            assert_eq!(state("original").await, "waitingforchildren");
            assert!(probe::entries(id, "runtime-verified").is_empty());

            let backup = children_of(id, "original").await.remove(0);
            assert_eq!(backup.key, format!("{}/backup", original.id));
            run_step(&scarlett, id, &backup.key).await;

            let leaf = children_of(id, &backup.key).await.remove(0);
            assert_eq!(leaf.key, format!("{}/backup", backup.id));
            run_step(&scarlett, id, &leaf.key).await;
            assert_eq!(state(&backup.key).await, "queued");
            assert_eq!(state("original").await, "waitingforchildren");

            run_step(&scarlett, id, &backup.key).await;
            assert_eq!(state("original").await, "queued");
            assert_eq!(state("next").await, "pending");

            run_step(&scarlett, id, "original").await;
            run_step(&scarlett, id, "next").await;

            assert_eq!(status_of(id).await, "completed", "{entry}");
            assert_eq!(step(id, "next").await.result, Some(value.clone()));
            assert_eq!(
                probe::entries(id, "runtime-verified"),
                vec![json!([0, value]), json!([1, value]), json!([2, value])],
                "{entry}"
            );
            assert_eq!(
                probe::entries(id, "runtime-actions"),
                if entry == "before" {
                    vec![json!(1), json!(0)]
                } else {
                    vec![json!(2), json!(1), json!(0)]
                },
                "{entry}"
            );

            scarlett.run_step(original.id, original.attempt.unwrap()).await?;
            assert_eq!(step_count(id).await, 4);
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn admits_staged_fanout_atomically_once_and_forwards_local_prerequisite_inputs(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let (id, parent) = claimed_parent(&scarlett, vec![ok("parent"), ok("successor").stage(1)]).await?;
    let attempt = parent.attempt.unwrap();

    let fanout = || {
        plan_from(
            vec![
                Node::of::<Controlled>("a").input("name", "a").input("value", 42),
                ok("b"),
                Node::of::<Controlled>("c")
                    .stage(1)
                    .input("name", "c")
                    .input_from("value", "a"),
            ],
            "c",
        )
    };

    assert!(scarlett.decide(parent.id, attempt, fanout()).await?);
    assert!(!scarlett.decide(parent.id, attempt, fanout()).await?);
    assert!(probe::entries(id, "constructed").is_empty());

    let children = children_of(id, "parent").await;
    assert_eq!(
        children.iter().map(|child| child.key.clone()).collect::<Vec<_>>(),
        ["a", "b", "c"].map(|local| format!("{}/{local}", parent.id))
    );
    assert_eq!(
        children.iter().map(|child| child.state.as_str()).collect::<Vec<_>>(),
        vec!["queued", "queued", "pending"]
    );

    run_step(&scarlett, id, &children[0].key).await;
    assert_eq!(step(id, &children[2].key).await.state.as_str(), "pending");

    run_step(&scarlett, id, &children[1].key).await;
    run_step(&scarlett, id, &children[2].key).await;
    run_step(&scarlett, id, "parent").await;

    assert_eq!(step(id, "parent").await.result, Some(json!(42)));
    assert_eq!(step(id, "successor").await.state.as_str(), "queued");
    assert_eq!(step_count(id).await, 5);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_stale_cancelled_and_expired_attempts_without_adding_children(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for loss in ["stale", "cancel", "expire"] {
        let (id, parent) = claimed_parent(&scarlett, vec![ok("parent")]).await?;

        if loss == "cancel" {
            scarlett.cancel_workflow(id).await?;
        } else if loss == "expire" {
            expire_lease(parent.id).await;
        }

        let attempt = if loss == "stale" {
            laravel::str::uuid()
        } else {
            parent.attempt.unwrap()
        };

        assert!(
            !scarlett.decide(parent.id, attempt, plan(vec![ok("child")])).await?,
            "{loss}"
        );
        assert_eq!(step_count(id).await, 1, "{loss}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn verifies_an_empty_child_plan_without_replaying_the_parent_action(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("empty")])).await?;
    let parent = step(flow.id, "empty").await;
    let attempt = parent.attempt.unwrap();
    scarlett.claim(parent.id, attempt).await?;

    let empty = Decision::children(Outcome::children(Vec::<Node>::new()).result(json!({ "count": 0 })));
    assert!(scarlett.decide(parent.id, attempt, empty).await?);

    let queued = step(flow.id, "empty").await;
    assert_eq!(queued.state.as_str(), "queued");
    assert_eq!(queued.child_phase, Some(ChildPhase::Verifying));

    run_step(&scarlett, flow.id, "empty").await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert!(!probe::counts(flow.id, "action:").contains_key("empty"));
    assert_eq!(step(flow.id, "empty").await.result, Some(json!({ "count": 0 })));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rolls_back_invalid_child_plans_without_changing_the_running_parent(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let cases: [(&str, &str); 5] = [
        ("duplicate", "Duplicate step identity: same"),
        (
            "external",
            "Result parent must come from a prerequisite in this child plan.",
        ),
        ("cycle", "Cycle in workflow ancestry."),
        ("long", "Runtime child identity exceeds the storage length limit."),
        ("source", "The result source must be a direct child in this plan."),
    ];

    for (invalid, expected) in cases {
        let (id, parent) = claimed_parent(&scarlett, vec![ok("parent")]).await?;

        let nodes = match invalid {
            "duplicate" => vec![ok("same"), ok("same")],
            "external" => vec![
                Node::of::<Controlled>("a")
                    .input("name", "a")
                    .input_from("value", "parent"),
            ],
            "cycle" => vec![ok("a").parent("b"), ok("b").parent("a")],
            "long" => vec![ok(&"é".repeat(MAX_KEY_LENGTH))],
            _ => vec![ok("valid")],
        };
        let decision = if invalid == "source" {
            plan_from(nodes, "missing")
        } else {
            plan(nodes)
        };

        assert_eq!(step(id, "parent").await.state.as_str(), "running");

        let error = scarlett
            .decide(parent.id, parent.attempt.unwrap(), decision)
            .await
            .unwrap_err();
        assert!(error.is::<InvalidArgument>(), "{invalid}: {error}");
        assert_eq!(error.to_string(), expected, "{invalid}");

        let after = step(id, "parent").await;
        assert_eq!(step_count(id).await, 1, "{invalid}");
        assert_eq!(after.state.as_str(), "running", "{invalid}");
        assert!(!after.action_completed);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn settles_a_rejected_handle_child_plan_once_without_replaying_the_action_or_its_classifier(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<InvalidChildPlan>("parent").input("mode", "invalid"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "parent").await;

    let parent = step(flow.id, "parent").await;
    assert_eq!(probe::count(flow.id, "plan-actions"), 1);
    assert_eq!(probe::count(flow.id, "plan-exceptions"), 0);
    assert_eq!(parent.state.as_str(), "failed");
    assert_eq!(parent.error.as_deref(), Some("Duplicate step identity: same"));
    assert_eq!(step_count(flow.id).await, 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn hands_off_a_valid_handle_child_plan_once_and_waits_for_its_child(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<InvalidChildPlan>("parent").input("mode", "valid"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "parent").await;

    let parent = step(flow.id, "parent").await;
    assert_eq!(probe::count(flow.id, "plan-actions"), 1);
    assert_eq!(probe::count(flow.id, "plan-exceptions"), 0);
    assert_eq!(parent.state.as_str(), "waitingforchildren");
    assert_eq!(parent.child_phase, Some(ChildPhase::Waiting));
    assert_eq!(step_count(flow.id).await, 2);

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn settles_a_child_handoff_that_cannot_be_saved_as_a_result_persistence_failure(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<InvalidChildPlan>("parent").input("mode", "valid"),
        ]))
        .await?;
    block_history_insert("block_handoff", "waitingforchildren", "handoff blocked").await;

    run_step(&scarlett, flow.id, "parent").await;
    drop_trigger("block_handoff", "scarlett_history").await;

    let parent = step(flow.id, "parent").await;
    assert_eq!(probe::count(flow.id, "plan-actions"), 1);
    assert_eq!(probe::count(flow.id, "plan-exceptions"), 0);
    assert_eq!(parent.state.as_str(), "failed");
    let expected_state = expected_trigger_sqlstate("P0001");
    assert_eq!(
        parent.error.as_deref(),
        Some(format!("Database error [SQLSTATE {expected_state}] (details in the application log)").as_str())
    );
    assert_eq!(step_count(flow.id).await, 1);

    let history = scarlett::HistoryRecord::for_step(parent.id).await?;
    assert_eq!(history.iter().filter(|row| row.to_state == "failed").count(), 1);
    let _ = scarlett.delete(flow.id, true).await;

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn records_a_rejected_exception_handler_child_plan_as_a_handler_crash_without_replaying_the_action(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<HandlerChildPlan>("parent")]))
        .await?;
    run_step(&scarlett, flow.id, "parent").await;

    let parent = step(flow.id, "parent").await;
    assert_eq!(probe::count(flow.id, "plan-actions"), 1);
    assert_eq!(probe::count(flow.id, "plan-exceptions"), 1);
    assert_eq!(parent.state.as_str(), "failed");
    assert_eq!(parent.error.as_deref(), Some("Duplicate step identity: same"));
    assert_eq!(step_count(flow.id).await, 1);
    assert_eq!(
        failure_of(flow.id, "parent").await.unwrap().cause.as_str(),
        "handler_crashed"
    );

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn classifies_a_passing_database_error_during_a_handle_child_handoff_so_the_step_retries_it(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.transaction_attempts = 5);

    for (label, sqlstate) in [("serialization", "40001"), ("deadlock", "40P01")] {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<InvalidChildPlan>("parent").input("mode", "valid"),
            ]))
            .await?;
        assert_eq!(step(flow.id, "parent").await.failures, 0);

        // The conflict outlasts every transaction attempt, so the step's own handler must decide.
        block_child_inserts(&format!("block_child_{label}"), "parent", 5, sqlstate).await;

        run_step(&scarlett, flow.id, "parent").await;
        drop_trigger(&format!("block_child_{label}"), "scarlett_steps").await;

        let parent = step(flow.id, "parent").await;
        assert_eq!(probe::count(flow.id, "plan-actions"), 1, "{label}");
        assert_eq!(probe::count(flow.id, "plan-exceptions"), 1, "{label}");
        assert_eq!(parent.state.as_str(), "queued", "{label}");
        assert_eq!(parent.failures, 1, "{label}");
        let expected_state = expected_trigger_sqlstate(sqlstate);
        assert_eq!(
            parent.error.as_deref(),
            Some(format!("Database error [SQLSTATE {expected_state}] (details in the application log)").as_str())
        );
        assert_eq!(step_count(flow.id).await, 1, "{label}");

        app.travel_to(parent.available_at.unwrap());
        run_step(&scarlett, flow.id, "parent").await;

        assert_eq!(probe::count(flow.id, "plan-actions"), 2, "{label}");
        assert_eq!(
            step(flow.id, "parent").await.state.as_str(),
            "waitingforchildren",
            "{label}"
        );
        assert_eq!(children_of(flow.id, "parent").await.len(), 1, "{label}");
        let _ = scarlett.delete(flow.id, true).await;
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn settles_a_rejected_child_plan_once_even_when_its_rejection_text_mentions_a_deadlock(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<InvalidChildPlan>("parent").input("mode", "deadlock-named"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "parent").await;

    let parent = step(flow.id, "parent").await;
    assert_eq!(probe::count(flow.id, "plan-exceptions"), 0);
    assert_eq!(parent.state.as_str(), "failed");
    assert_eq!(
        parent.error.as_deref(),
        Some("Duplicate step identity: deadlock detected")
    );

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn leaves_a_database_error_during_throttling_to_lease_recovery_instead_of_the_action_classifier(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<InvalidChildPlan>("parent").input("mode", "throttle"),
        ]))
        .await?;
    block_history_insert("block_requeue", "queued", "requeue blocked").await;
    let parent = step(flow.id, "parent").await;

    let error = scarlett.run_step(parent.id, parent.attempt.unwrap()).await.unwrap_err();
    drop_trigger("block_requeue", "scarlett_history").await;
    assert!(error.to_string().contains("requeue blocked"), "{error}");

    let after = step(flow.id, "parent").await;
    assert_eq!(probe::count(flow.id, "plan-actions"), 0);
    assert_eq!(probe::count(flow.id, "plan-exceptions"), 0);
    assert_eq!(after.state.as_str(), "running");
    assert!(!after.action_completed);
    let _ = scarlett.delete(flow.id, true).await;

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_a_second_plan_on_predefined_children_and_during_verification(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for predefined in [true, false] {
        let nodes = if predefined {
            vec![ok("parent"), ok("fixed").parent("parent")]
        } else {
            vec![ok("parent")]
        };
        let (id, parent) = claimed_parent(&scarlett, nodes).await?;
        let attempt = parent.attempt.unwrap();

        if !predefined {
            assert!(scarlett.save_action(parent.id, attempt, json!("saved")).await?);
        }

        let error = scarlett
            .decide(parent.id, attempt, plan(vec![ok("extra")]))
            .await
            .unwrap_err();
        assert!(error.is::<InvalidArgument>(), "{error}");
        assert_eq!(
            error.to_string(),
            if predefined {
                "A runtime child plan cannot be combined with predefined children."
            } else {
                "Children can only be handed off before the action is persisted."
            }
        );
        assert_eq!(step_count(id).await, if predefined { 2 } else { 1 });
        assert_eq!(step(id, "parent").await.state.as_str(), "running");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn inherits_routing_through_local_ancestors_while_preserving_explicit_zero_priority_and_execution_options(
    _app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();

    let (id, parent) = claimed_parent(
        &scarlett,
        vec![
            Node::of::<Controlled>("parent")
                .input("name", "parent")
                .queue("high")
                .connection("sync")
                .priority(9),
        ],
    )
    .await?;

    scarlett
        .decide(
            parent.id,
            parent.attempt.unwrap(),
            plan(vec![
                ok("nested").parent("override"),
                ok("override")
                    .queue("low")
                    .connection("null")
                    .priority(0)
                    .execution(options().attempts(7)),
                ok("inherited"),
                ok("rescue").rescues("override"),
            ]),
        )
        .await?;

    let child = async |local: &str| step(id, &format!("{}/{local}", parent.id)).await;
    let routing = |step: &StepRecord| (step.queue.clone(), step.connection.clone(), step.priority);

    for local in ["override", "nested", "rescue"] {
        assert_eq!(
            routing(&child(local).await),
            ("low".to_owned(), Some("null".to_owned()), 0),
            "{local}"
        );
    }
    assert_eq!(
        routing(&child("inherited").await),
        ("high".to_owned(), Some("sync".to_owned()), 9)
    );
    assert_eq!(
        child("override")
            .await
            .execution_options(scarlett.config())
            .retry
            .attempts,
        7
    );
    assert_eq!(
        child("nested")
            .await
            .execution_options(scarlett.config())
            .retry
            .attempts,
        scarlett.config().retry.attempts
    );

    assert_eq!(
        child("nested").await.parent_key,
        Some(format!("{}/override", parent.id))
    );
    assert_eq!(
        child("rescue").await.rescues_key,
        Some(format!("{}/override", parent.id))
    );
    assert_eq!(
        fake.pushed::<ExecuteStep>()
            .iter()
            .filter(|pushed| pushed.queue() == "high")
            .count(),
        2
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn drains_runtime_child_rescues_before_failing_the_owner_and_admitting_its_rescue(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for outcome in ["fail", "stop"] {
        let (id, parent) = claimed_parent(
            &scarlett,
            vec![
                ok("parent"),
                ok("parent-rescue").rescues("parent"),
                ok("after").stage(1),
            ],
        )
        .await?;
        let local = |key: &str| format!("{}/{key}", parent.id);
        let state = async |key: &str| step(id, key).await.state.as_str().to_owned();

        scarlett
            .decide(
                parent.id,
                parent.attempt.unwrap(),
                plan_from(
                    vec![
                        controlled("child", outcome),
                        ok("child-rescue").rescues("child"),
                        ok("later").stage(1),
                    ],
                    "child",
                ),
            )
            .await?;

        run_step(&scarlett, id, &local("child")).await;
        assert_eq!(state("parent").await, "waitingforchildren", "{outcome}");
        assert_eq!(state("parent-rescue").await, "pending");
        assert_eq!(state(&local("later")).await, "cancelled");
        assert_eq!(state(&local("child-rescue")).await, "queued");

        run_step(&scarlett, id, &local("child-rescue")).await;
        assert_eq!(state("parent").await, "failed", "{outcome}");
        assert_eq!(step(id, "parent").await.error.as_deref(), Some("A child failed."));
        assert_eq!(state("parent-rescue").await, "queued");
        assert_eq!(state("after").await, "cancelled");
        assert!(!step(id, "parent").await.has_result);

        run_step(&scarlett, id, "parent-rescue").await;
        assert_eq!(status_of(id).await, "failed");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn fails_clearly_when_the_selected_child_skips_without_producing_a_result(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let (id, parent) = claimed_parent(&scarlett, vec![ok("parent")]).await?;

    scarlett
        .decide(
            parent.id,
            parent.attempt.unwrap(),
            plan_from(vec![controlled("skipped", "skip")], "skipped"),
        )
        .await?;
    run_step(&scarlett, id, &format!("{}/skipped", parent.id)).await;

    let after = step(id, "parent").await;
    assert_eq!(after.state.as_str(), "failed");
    assert_eq!(
        after.error.as_deref(),
        Some("The selected child did not produce a result.")
    );
    assert_eq!(status_of(id).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn recovers_parent_verification_without_replaying_actions_or_adding_more_children(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine(|config| config.verification.backoff_seconds = vec![0]);

    for failure in ["lease", "verify"] {
        let flow = scarlett
            .start(Workflow::new(vec![Node::of::<RuntimeParent>("parent")]))
            .await?;
        let id = flow.id;
        run_step(&scarlett, id, "parent").await;
        let parent = step(id, "parent").await;
        run_step(&scarlett, id, &format!("{}/backup", parent.id)).await;
        assert_eq!(step(id, "parent").await.state.as_str(), "queued");

        if failure == "lease" {
            let attempt = step(id, "parent").await.attempt.unwrap();
            scarlett.claim(parent.id, attempt).await?;
            expire_lease(parent.id).await;

            assert!(scarlett.recover(parent.id).await?);
            assert!(!scarlett.decide(parent.id, attempt, plan(vec![ok("duplicate")])).await?);
        } else {
            probe::set(id, "verification_fails", true);
            run_step(&scarlett, id, "parent").await;
            probe::set(id, "verification_fails", false);
        }

        let waiting = step(id, "parent").await;
        assert_eq!(waiting.state.as_str(), "queued", "{failure}");
        assert_eq!(waiting.verifications, 1, "{failure}");
        assert_eq!(waiting.failures, 0, "{failure}");

        run_step(&scarlett, id, "parent").await;

        assert_eq!(status_of(id).await, "completed", "{failure}");
        assert_eq!(
            probe::entries(id, "runtime-actions"),
            vec![json!(1), json!(0)],
            "{failure}"
        );
        assert_eq!(step_count(id).await, 2);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn retries_before_handoff_and_recovers_lost_child_delivery_without_duplicating_the_plan(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine(|config| config.retry.backoff_seconds = vec![0]);
    let (id, parent) = claimed_parent(&scarlett, vec![ok("parent")]).await?;

    scarlett
        .decide(parent.id, parent.attempt.unwrap(), Decision::retry())
        .await?;
    let new_attempt = step(id, "parent").await.attempt.unwrap();
    assert_ne!(Some(new_attempt), parent.attempt);

    scarlett.claim(parent.id, new_attempt).await?;
    assert!(scarlett.decide(parent.id, new_attempt, plan(vec![ok("child")])).await?);

    let child = children_of(id, "parent").await.remove(0);
    forget_delivery(child.id).await;
    assert!(scarlett.recover(child.id).await?);

    run_step(&scarlett, id, &child.key).await;
    run_step(&scarlett, id, "parent").await;

    assert_eq!(status_of(id).await, "completed");
    assert_eq!(step_count(id).await, 2);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rolls_back_the_complete_handoff_with_its_enclosing_transaction(_app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();
    let (id, parent) = claimed_parent(&scarlett, vec![ok("parent")]).await?;
    let attempt = parent.attempt.unwrap();
    fake.assert_pushed_times::<ExecuteStep>(1);

    let inner = scarlett.clone();
    let undone: laravel::Result<()> = db::transaction(async move |_tx| {
        assert!(inner.decide(parent.id, attempt, plan(vec![ok("child")])).await?);

        Err(laravel::Error::msg("Undo consumer transaction"))
    })
    .await;
    assert_eq!(undone.unwrap_err().to_string(), "Undo consumer transaction");

    let after = step(id, "parent").await;
    assert_eq!(after.state.as_str(), "running");
    assert!(!after.action_completed);
    assert_eq!(step_count(id).await, 1);
    fake.assert_pushed_times::<ExecuteStep>(1);

    assert!(scarlett.decide(parent.id, attempt, plan(vec![ok("child")])).await?);
    assert_eq!(step_count(id).await, 2);
    fake.assert_pushed_times::<ExecuteStep>(2);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn preserves_child_results_and_defers_scheduled_children_at_the_exact_key_boundary(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let (id, parent) = claimed_parent(&scarlett, vec![ok("parent")]).await?;

    let key = "é".repeat(MAX_KEY_LENGTH - format!("{}/", parent.id).len());
    let dated = json!({ "at": "2040-05-06T10:20:30+00:00", "amount": 12.5, "tags": ["a", "b"] });
    let when = Timestamp::from_microsecond(clock::now().as_microsecond() + 60_000_000).unwrap();

    scarlett
        .decide(
            parent.id,
            parent.attempt.unwrap(),
            plan_from(
                vec![
                    Node::of::<Controlled>(key.as_str())
                        .input("name", "dated")
                        .input("value", dated.clone())
                        .not_before(when),
                ],
                &key,
            ),
        )
        .await?;

    let child = children_of(id, "parent").await.remove(0);
    assert_eq!(child.key.chars().count(), MAX_KEY_LENGTH);
    assert!(scarlett.claim(child.id, child.attempt.unwrap()).await?.is_none());
    assert_eq!(child.available_at, Some(when));

    app.travel_to(Timestamp::from_microsecond(when.as_microsecond() + 1_000_000).unwrap());
    run_step(&scarlett, id, &child.key).await;
    run_step(&scarlett, id, "parent").await;

    assert_eq!(step(id, "parent").await.result, Some(dated));
    assert_eq!(status_of(id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_runtime_child_failure_hooks_before_the_parent_and_preserves_the_typed_cause(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for (mode, cause) in [("fail", "child_failed"), ("skip", "child_result_missing")] {
        let (id, parent) = claimed_parent(
            &scarlett,
            vec![Node::of::<FailureAware>("parent").input("name", "parent")],
        )
        .await?;

        scarlett
            .decide(
                parent.id,
                parent.attempt.unwrap(),
                plan_from(
                    vec![
                        Node::of::<FailureAware>("child")
                            .input("name", "child")
                            .input("mode", mode),
                    ],
                    "child",
                ),
            )
            .await?;
        let child_key = format!("{}/child", parent.id);
        run_step(&scarlett, id, &child_key).await;

        let parent_failure = failure_of(id, "parent").await.unwrap();
        assert_eq!(parent_failure.cause.as_str(), cause);

        if mode == "fail" {
            assert_eq!(parent_failure.status, FailureStatus::Pending);
            run_failure(&scarlett, id, &child_key).await;
        }

        assert_eq!(
            failure_of(id, "parent").await.unwrap().status,
            FailureStatus::Queued,
            "{mode}"
        );
        run_failure(&scarlett, id, "parent").await;

        let recorded = workflow(id).await.metadata.unwrap()["failures"]
            .as_array()
            .cloned()
            .unwrap();
        let names: Vec<&str> = recorded
            .iter()
            .map(|failure| failure["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            if mode == "fail" {
                vec!["child", "parent"]
            } else {
                vec!["parent"]
            }
        );
        assert_eq!(status_of(id).await, "failed");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn hands_a_finished_runtime_child_result_to_parent_verification(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<RuntimeParent>("original")
                .input("depth", 1)
                .input("entry", "handle")
                .input("value", "backup result"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "original").await;
    let child = children_of(flow.id, "original").await.remove(0);

    log.start();
    run_step(&scarlett, flow.id, &child.key).await;
    let step_updates: Vec<String> = log
        .stop()
        .into_iter()
        .filter(|sql| sql.starts_with("update scarlett_steps set"))
        .collect();
    // Claim child, build+handle argument snapshots, save child result, finish child, and one
    // combined write moving the parent to queued/verifying with the adopted result (6 writes).
    assert_eq!(step_updates.len(), 6, "{step_updates:?}");

    let original = step(flow.id, "original").await;
    assert_eq!(original.state.as_str(), "queued");
    assert_eq!(original.child_phase, Some(ChildPhase::Verifying));
    assert_eq!(original.result, Some(json!("backup result")));
    assert!(original.action_completed);

    Ok(())
}
