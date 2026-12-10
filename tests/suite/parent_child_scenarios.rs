//! Port of tests/Feature/ParentChildScenariosTest.php: predefined trees under every ordering.

use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{Decision, DeliveryRecord, FailureStatus, Node, StepRecord, Workflow, clock};
use serde_json::json;

use crate::common::*;

fn child(key: &str, mode: &str, stage: i64, parent: Option<&str>) -> Node {
    let node = controlled(key, mode).stage(stage);

    match parent {
        Some(parent) => node.parent(parent),
        None => node,
    }
}

/// A stable pseudo-random order for a seed, so delivery order varies without flaking.
fn shuffle_key(seed: u64, key: &str) -> u64 {
    format!("{seed}{key}")
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
}

#[laravel::test(app = crate::common::create)]
async fn keeps_nested_stage_barriers_for_every_parallel_completion_order(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let orders = [
        ["a", "b", "c"],
        ["a", "c", "b"],
        ["b", "a", "c"],
        ["b", "c", "a"],
        ["c", "a", "b"],
        ["c", "b", "a"],
    ];

    for order in orders {
        for reverse_definition in [false, true] {
            let mut nodes = vec![
                ok("root"),
                child("left", "success", 0, Some("root")),
                child("right", "success", 0, Some("root")),
                child("a", "success", 0, Some("left")),
                child("b", "success", 0, Some("left")),
                child("left-next", "success", 1, Some("left")),
                child("c", "success", 0, Some("right")),
                ok("after").stage(1),
            ];
            if reverse_definition {
                nodes.reverse();
            }

            let flow = scarlett.start(Workflow::new(nodes)).await?;
            let id = flow.id;
            let unrelated = scarlett.start(Workflow::new(vec![ok("unrelated")])).await?;
            let label = format!("{order:?} reversed {reverse_definition}");

            assert_eq!(
                states_of(id).await,
                states([
                    ("a", "pending"),
                    ("after", "pending"),
                    ("b", "pending"),
                    ("c", "pending"),
                    ("left", "pending"),
                    ("left-next", "pending"),
                    ("right", "pending"),
                    ("root", "queued"),
                ])
            );

            for key in ["root", "left", "right"] {
                run_step(&scarlett, id, key).await;
            }

            let mut done: Vec<&str> = Vec::new();
            for key in order {
                run_step(&scarlett, id, key).await;
                done.push(key);
                let now = states_of(id).await;

                assert_eq!(now["root"], "waitingforchildren", "{label}");
                assert_eq!(now["after"], "pending", "{label}");
                assert_eq!(now["left"], "waitingforchildren", "{label}");
                assert_eq!(
                    now["left-next"],
                    if done.contains(&"a") && done.contains(&"b") {
                        "queued"
                    } else {
                        "pending"
                    },
                    "{label}"
                );
                assert_eq!(
                    now["right"],
                    if done.contains(&"c") {
                        "completed"
                    } else {
                        "waitingforchildren"
                    },
                    "{label}"
                );
                for leaf in ["a", "b", "c"] {
                    assert_eq!(
                        now[leaf],
                        if done.contains(&leaf) { "completed" } else { "queued" },
                        "{label}"
                    );
                }
            }

            run_step(&scarlett, id, "left-next").await;
            assert_eq!(
                states_of(id).await,
                states([
                    ("a", "completed"),
                    ("after", "queued"),
                    ("b", "completed"),
                    ("c", "completed"),
                    ("left", "completed"),
                    ("left-next", "completed"),
                    ("right", "completed"),
                    ("root", "completed"),
                ]),
                "{label}"
            );
            assert_eq!(DeliveryRecord::for_step(step(id, "after").await.id).await?.len(), 1);

            run_step(&scarlett, id, "after").await;
            let actions = probe::counts(id, "action:");
            assert_eq!(status_of(id).await, "completed");
            assert_eq!(actions.len(), 8);
            assert!(actions.values().all(|count| *count == 1));
            assert_eq!(states_of(unrelated.id).await, states([("unrelated", "queued")]));
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn propagates_leaf_outcomes_through_every_ancestor_without_releasing_forbidden_work(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for depth in [1_usize, 4, 12] {
        for outcome in ["fail", "stop", "cancel", "skip"] {
            let mut nodes = Vec::new();
            for level in 0..depth {
                let parent = (level > 0).then(|| format!("parent-{}", level - 1));
                nodes.push(child(&format!("parent-{level}"), "success", 0, parent.as_deref()));
            }
            nodes.push(child(
                "leaf",
                if outcome == "cancel" { "success" } else { outcome },
                0,
                Some(&format!("parent-{}", depth - 1)),
            ));
            nodes.push(ok("after").stage(1));
            nodes.push(ok("rescue").rescues("parent-0"));
            nodes.reverse();

            let flow = scarlett.start(Workflow::new(nodes)).await?;
            let id = flow.id;
            let label = format!("depth {depth} {outcome}");

            assert_eq!(states_of(id).await["leaf"], "pending");
            for level in 0..depth {
                run_step(&scarlett, id, &format!("parent-{level}")).await;
                assert_eq!(states_of(id).await["after"], "pending", "{label}");
            }
            assert_eq!(states_of(id).await["leaf"], "queued", "{label}");

            if outcome == "cancel" {
                assert!(scarlett.cancel(step(id, "leaf").await.id, false).await?);
            } else {
                run_step(&scarlett, id, "leaf").await;
            }

            let ancestor_state = match outcome {
                "skip" => "completed",
                "cancel" => "cancelled",
                _ => "failed",
            };
            let now = states_of(id).await;
            for level in 0..depth {
                assert_eq!(now[&format!("parent-{level}")], ancestor_state, "{label}");
            }
            assert_eq!(
                now["leaf"],
                match outcome {
                    "skip" => "skipped",
                    "cancel" => "cancelled",
                    "stop" => "stopped",
                    _ => "failed",
                },
                "{label}"
            );
            assert_eq!(
                now["after"],
                if outcome == "skip" { "queued" } else { "cancelled" },
                "{label}"
            );
            assert_eq!(
                now["rescue"],
                if matches!(outcome, "fail" | "stop") {
                    "queued"
                } else {
                    "skipped"
                },
                "{label}"
            );

            run_step(&scarlett, id, "after").await;
            run_step(&scarlett, id, "rescue").await;

            assert_eq!(
                status_of(id).await,
                match outcome {
                    "skip" => "completed",
                    "cancel" => "cancelled",
                    _ => "failed",
                },
                "{label}"
            );
            assert_eq!(probe::count(id, "action:leaf"), 0, "{label}");
            assert_eq!(
                probe::count(id, "action:after"),
                i64::from(outcome == "skip"),
                "{label}"
            );
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn never_constructs_descendants_when_the_root_declines_execution(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for mode in ["skip", "stop", "fail"] {
        let flow = scarlett
            .start(Workflow::new(vec![
                controlled("root", mode),
                child("child", "success", 0, Some("root")),
                child("grandchild", "success", 0, Some("child")),
                ok("after").stage(1),
                ok("rescue").rescues("root"),
            ]))
            .await?;
        let id = flow.id;

        assert!(probe::entries(id, "constructed").is_empty());

        run_step(&scarlett, id, "root").await;
        run_step(&scarlett, id, "child").await;
        run_step(&scarlett, id, "grandchild").await;

        let skipped = mode == "skip";
        assert_eq!(probe::entries(id, "constructed"), vec![json!(["root", null])], "{mode}");
        assert!(probe::counts(id, "action:").is_empty(), "{mode}");
        assert_eq!(
            states_of(id).await,
            states([
                ("after", if skipped { "queued" } else { "cancelled" }),
                ("child", if skipped { "skipped" } else { "cancelled" }),
                ("grandchild", if skipped { "skipped" } else { "cancelled" }),
                ("rescue", if skipped { "skipped" } else { "queued" }),
                (
                    "root",
                    match mode {
                        "skip" => "skipped",
                        "stop" => "stopped",
                        _ => "failed",
                    }
                ),
            ]),
            "{mode}"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_descendants_behind_action_and_verification_retry_barriers(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| {
        config.retry.attempts = 2;
        config.retry.backoff_seconds = vec![5];
        config.verification.attempts = 2;
        config.verification.backoff_seconds = vec![5];
    });

    for mode in ["throw", "verify"] {
        for target in ["root", "child"] {
            let flow = scarlett
                .start(Workflow::new(vec![
                    controlled("root", if target == "root" { mode } else { "success" }),
                    child(
                        "child",
                        if target == "child" { mode } else { "success" },
                        0,
                        Some("root"),
                    ),
                    child("grandchild", "success", 0, Some("child")),
                    ok("after").stage(1),
                ]))
                .await?;
            let id = flow.id;
            let label = format!("{mode} on {target}");

            assert_eq!(states_of(id).await["grandchild"], "pending");

            run_step(&scarlett, id, "root").await;
            if target == "child" {
                run_step(&scarlett, id, "child").await;
            }

            let now = states_of(id).await;
            assert_eq!(now[target], "queued", "{label}");
            assert_eq!(now["grandchild"], "pending", "{label}");
            assert_eq!(now["after"], "pending", "{label}");

            // Too early: the retry is not due, so nothing runs.
            run_step(&scarlett, id, target).await;
            assert_eq!(probe::count(id, &format!("action:{target}")), 1, "{label}");

            app.travel(5.seconds());
            run_step(&scarlett, id, target).await;

            assert_eq!(
                states_of(id).await,
                states([
                    ("after", "cancelled"),
                    ("child", if target == "child" { "failed" } else { "cancelled" }),
                    ("grandchild", "cancelled"),
                    ("root", "failed"),
                ]),
                "{label}"
            );
            assert_eq!(
                probe::count(id, &format!("action:{target}")),
                if mode == "verify" { 1 } else { 2 },
                "{label}"
            );
            assert_eq!(probe::count(id, "action:grandchild"), 0, "{label}");
            assert_eq!(status_of(id).await, "failed", "{label}");
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn holds_the_parent_until_a_delayed_or_throttled_child_actually_finishes(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for throttled in [false, true] {
        let later = Timestamp::from_microsecond(clock::now().as_microsecond() + 10_000_000).unwrap();
        let waiting_child = child("child", "success", 0, Some("root"));
        let flow = scarlett
            .start(Workflow::new(vec![
                ok("root"),
                if throttled {
                    waiting_child
                } else {
                    waiting_child.not_before(later)
                },
                ok("after").stage(1),
            ]))
            .await?;
        let id = flow.id;

        run_step(&scarlett, id, "root").await;
        let waiting = step(id, "child").await;

        if throttled {
            let attempt = waiting.attempt.unwrap();
            assert_eq!(
                scarlett.claim(waiting.id, attempt).await?.map(|claimed| claimed.id),
                Some(waiting.id)
            );
            scarlett.decide(waiting.id, attempt, Decision::throttle(10)).await?;
        }

        assert_eq!(
            states_of(id).await,
            states([
                ("after", "pending"),
                ("child", "queued"),
                ("root", "waitingforchildren")
            ])
        );
        assert_eq!(step(id, "child").await.available_at, Some(later));

        run_step(&scarlett, id, "child").await;
        assert_eq!(probe::counts(id, "action:"), [("root".to_owned(), 1)].into());

        app.travel(10.seconds());
        run_step(&scarlett, id, "child").await;

        assert_eq!(
            states_of(id).await,
            states([("after", "queued"), ("child", "completed"), ("root", "completed")])
        );
        assert_eq!(step(id, "child").await.failures, 0);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_nested_rescue_work_without_reopening_the_failed_normal_branch(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for rescue_outcome in ["success", "skip", "fail"] {
        let flow = scarlett
            .start(Workflow::new(vec![
                ok("root"),
                child("child", "fail", 0, Some("root")),
                ok("after").stage(1),
                ok("rescue").rescues("root"),
                child("repair", rescue_outcome, 0, Some("rescue")),
                child("repair-next", "success", 1, Some("rescue")),
            ]))
            .await?;
        let id = flow.id;
        let failed = rescue_outcome == "fail";

        assert_eq!(states_of(id).await["rescue"], "pending");

        run_step(&scarlett, id, "root").await;
        run_step(&scarlett, id, "child").await;
        assert_eq!(states_of(id).await["rescue"], "queued");

        run_step(&scarlett, id, "rescue").await;
        assert_eq!(states_of(id).await["rescue"], "waitingforchildren");

        run_step(&scarlett, id, "repair").await;
        assert_eq!(
            states_of(id).await["repair-next"],
            if failed { "cancelled" } else { "queued" },
            "{rescue_outcome}"
        );

        run_step(&scarlett, id, "repair-next").await;
        run_step(&scarlett, id, "after").await;

        let now = states_of(id).await;
        assert_eq!(now["root"], "failed");
        assert_eq!(now["after"], "cancelled");
        assert_eq!(
            now["rescue"],
            if failed { "failed" } else { "completed" },
            "{rescue_outcome}"
        );
        assert_eq!(probe::count(id, "action:after"), 0);
        assert_eq!(status_of(id).await, "failed");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_a_late_grandchild_outcome_after_whole_tree_revocation(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("root"),
            child("child", "success", 0, Some("root")),
            child("leaf", "success", 0, Some("child")),
            ok("after").stage(1),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "root").await;
    run_step(&scarlett, id, "child").await;
    let leaf = step(id, "leaf").await;
    let attempt = leaf.attempt.unwrap();
    scarlett.claim(leaf.id, attempt).await?;

    assert_eq!(
        states_of(id).await,
        states([
            ("after", "pending"),
            ("child", "waitingforchildren"),
            ("leaf", "running"),
            ("root", "waitingforchildren")
        ])
    );

    assert!(scarlett.cancel_workflow(id).await?);
    assert!(!scarlett.save_action(leaf.id, attempt, json!("obsolete")).await?);
    assert!(!scarlett.finish(leaf.id, attempt).await?);
    assert!(
        !scarlett
            .while_current(leaf.id, attempt, || async {
                Err(laravel::Error::msg("obsolete write"))
            })
            .await?
    );
    assert!(!scarlett.heartbeat(leaf.id, attempt).await?);
    assert!(!scarlett.is_current(leaf.id, attempt).await?);

    assert_eq!(
        states_of(id).await,
        states([
            ("after", "cancelled"),
            ("child", "cancelled"),
            ("leaf", "cancelled"),
            ("root", "cancelled")
        ])
    );
    assert!(!step(id, "leaf").await.has_result);
    assert_eq!(
        step(id, "leaf").await.error.as_deref(),
        Some("Workflow execution authority withdrawn.")
    );
    assert_eq!(status_of(id).await, "cancelled");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn drains_a_branching_tree_under_varied_delivery_order_and_duplicate_jobs(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for seed in [1_u64, 7, 19, 41] {
        for fail_leaf in [false, true] {
            let mut nodes = vec![ok("root")];
            let mut parents = vec!["root".to_owned()];
            for _level in 0..3 {
                let mut next = Vec::new();
                for parent in &parents {
                    for branch in 0..3 {
                        let key = format!("{parent}.{branch}");
                        let mode = if fail_leaf && key == "root.1.1.1" {
                            "fail"
                        } else {
                            "success"
                        };
                        nodes.push(child(&key, mode, 0, Some(parent)));
                        next.push(key);
                    }
                }
                parents = next;
            }
            nodes.push(ok("after").stage(1));
            nodes.sort_by_key(|node| shuffle_key(seed, &node.key));
            let total = nodes.len();

            let flow = scarlett.start(Workflow::new(nodes)).await?;
            let id = flow.id;
            let unrelated = scarlett.start(Workflow::new(vec![ok("unrelated")])).await?;
            let label = format!("seed {seed} fail {fail_leaf}");
            let queued = async || -> Vec<StepRecord> {
                let mut ready: Vec<StepRecord> = StepRecord::for_workflow(id)
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|step| step.state.as_str() == "queued")
                    .collect();
                ready.sort_by_key(|step| shuffle_key(seed, &step.key));

                ready
            };

            assert_eq!(
                queued().await.iter().map(|step| step.key.as_str()).collect::<Vec<_>>(),
                vec!["root"]
            );

            let mut iterations = 0;
            while workflow(id).await.finished_at.is_none() && iterations < total {
                let ready = queued().await;
                assert!(!ready.is_empty(), "{label}");
                let next = &ready[0];
                let attempt = next.attempt.unwrap();

                scarlett.run_step(next.id, attempt).await?;
                let now = states_of(id).await;
                let actions = probe::counts(id, "action:");

                // A duplicate job for the same attempt changes nothing.
                scarlett.run_step(next.id, attempt).await?;
                assert_eq!(states_of(id).await, now, "{label}");
                assert_eq!(probe::counts(id, "action:"), actions, "{label}");

                if now["after"] == "queued" {
                    assert_eq!(now["root"], "completed", "{label}");
                    for descendant in StepRecord::for_workflow(id)
                        .await?
                        .iter()
                        .filter(|step| step.parent_key.is_some())
                    {
                        assert_eq!(descendant.state.as_str(), "completed", "{label}");
                    }
                }

                iterations += 1;
            }

            let now = states_of(id).await;
            let actions = probe::counts(id, "action:");
            assert_eq!(
                status_of(id).await,
                if fail_leaf { "failed" } else { "completed" },
                "{label}"
            );
            assert_eq!(now["root"], if fail_leaf { "failed" } else { "completed" }, "{label}");
            assert_eq!(
                now["after"],
                if fail_leaf { "cancelled" } else { "completed" },
                "{label}"
            );
            assert!(
                !now.values()
                    .any(|state| matches!(state.as_str(), "pending" | "queued" | "running" | "waitingforchildren")),
                "{label}"
            );
            assert_eq!(
                actions.get("after").copied().unwrap_or(0),
                i64::from(!fail_leaf),
                "{label}"
            );
            assert!(actions.values().all(|count| *count == 1), "{label}");
            assert_eq!(states_of(unrelated.id).await, states([("unrelated", "queued")]));
            if !fail_leaf {
                assert_eq!(actions.len(), total, "{label}");
            }
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn settles_durable_failure_hooks_from_the_deepest_descendant_upward_even_after_a_hook_retry(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.retry.backoff_seconds = vec![3]);

    let keys = ["root", "child", "grandchild", "leaf"];
    let mut nodes: Vec<Node> = keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            let node = Node::of::<FailureAware>(*key)
                .input("name", *key)
                .input("mode", if *key == "leaf" { "fail" } else { "success" });

            if index == 0 { node } else { node.parent(keys[index - 1]) }
        })
        .collect();
    nodes.push(ok("after").stage(1));

    let flow = scarlett.start(Workflow::new(nodes)).await?;
    let id = flow.id;
    assert!(flow.failures().await?.is_empty());

    for key in keys {
        run_step(&scarlett, id, key).await;
    }

    assert_eq!(
        states_of(id).await,
        states([
            ("after", "cancelled"),
            ("child", "failed"),
            ("grandchild", "failed"),
            ("leaf", "failed"),
            ("root", "failed")
        ])
    );
    assert_eq!(status_of(id).await, "running");

    for key in ["root", "child", "grandchild"] {
        let failure = failure_of(id, key).await.unwrap();
        assert_eq!(failure.status, FailureStatus::Pending, "{key}");
        scarlett
            .run_failure(failure.id, failure.attempt.unwrap_or_else(Uuid::nil))
            .await?;
    }
    assert_eq!(probe::count(id, "hook"), 0);

    probe::set(id, "hook_throws", true);
    run_failure(&scarlett, id, "leaf").await;
    probe::set(id, "hook_throws", false);

    assert_eq!(failure_of(id, "leaf").await.unwrap().failures, 1);
    assert_eq!(
        failure_of(id, "grandchild").await.unwrap().status,
        FailureStatus::Pending
    );

    app.travel(3.seconds());
    let mut handled: Vec<&str> = Vec::new();
    for key in keys.iter().rev() {
        let failure = failure_of(id, key).await.unwrap();
        assert_eq!(failure.status, FailureStatus::Queued, "{key}");

        scarlett.run_failure(failure.id, failure.attempt.unwrap()).await?;
        scarlett.run_failure(failure.id, failure.attempt.unwrap()).await?;
        handled.push(key);

        let recorded = workflow(id).await.metadata.unwrap()["failures"]
            .as_array()
            .cloned()
            .unwrap();
        let names: Vec<&str> = recorded.iter().map(|entry| entry["name"].as_str().unwrap()).collect();
        assert_eq!(names, handled);
        assert_eq!(
            failure_of(id, key).await.unwrap().status,
            FailureStatus::Completed,
            "{key}"
        );
    }

    let recorded = workflow(id).await.metadata.unwrap()["failures"]
        .as_array()
        .cloned()
        .unwrap();
    let causes: Vec<&str> = recorded.iter().map(|entry| entry["cause"].as_str().unwrap()).collect();
    assert_eq!(status_of(id).await, "failed");
    assert_eq!(probe::count(id, "hook"), 5);
    assert_eq!(causes, vec!["decided", "child_failed", "child_failed", "child_failed"]);

    Ok(())
}
