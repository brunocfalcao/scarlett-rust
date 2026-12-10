//! Port of tests/Feature/CascadingRecoveryTest.php: rescue branches drain before ancestors recover.

use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{Decision, DeliveryRecord, Node, StepRecord, Workflow, clock};
use serde_json::{Value, json};

use crate::common::*;

fn node(key: &str, mode: &str, stage: i64, parent: Option<&str>, rescues: Option<&str>) -> Node {
    let mut node = controlled(key, mode).stage(stage);
    if let Some(parent) = parent {
        node = node.parent(parent);
    }
    if let Some(rescues) = rescues {
        node = node.rescues(rescues);
    }

    node
}

fn ordered(mut nodes: Vec<Node>, reversed: bool) -> Vec<Node> {
    if reversed {
        nodes.reverse();
    }

    nodes
}

fn constructed_names(workflow: laravel::str::Uuid) -> Vec<String> {
    probe::entries(workflow, "constructed")
        .iter()
        .map(|entry| entry[0].as_str().unwrap().to_owned())
        .collect()
}

#[laravel::test(app = crate::common::create)]
async fn drains_mixed_skipped_and_successful_rescues_before_releasing_ancestor_recovery(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for parallel in [true, false] {
        for reversed in [false, true] {
            let unrelated = scarlett.start(Workflow::new(vec![ok("unrelated")])).await?;
            let nodes = vec![
                ok("parent"),
                node("child", "fail", 0, Some("parent"), None),
                node("first", "success", 0, None, Some("child")),
                node("skip", "skip", if parallel { 0 } else { 1 }, None, Some("child")),
                node("last", "success", if parallel { 0 } else { 2 }, None, Some("child")),
                node("join", "success", 3, None, Some("child")),
                node("parent-rescue", "success", 0, None, Some("parent")),
                ok("after").stage(1),
            ];
            let flow = scarlett.start(Workflow::new(ordered(nodes, reversed))).await?;
            let id = flow.id;
            let label = format!("parallel {parallel} reversed {reversed}");

            run_step(&scarlett, id, "parent").await;
            run_step(&scarlett, id, "child").await;
            let failure: StepRecord = step(id, "child").await;
            let waiting = if parallel { "queued" } else { "pending" };

            assert_eq!(
                states_of(id).await,
                states([
                    ("after", "pending"),
                    ("child", "failed"),
                    ("first", "queued"),
                    ("join", "pending"),
                    ("last", waiting),
                    ("parent", "waitingforchildren"),
                    ("parent-rescue", "pending"),
                    ("skip", waiting),
                ]),
                "{label}"
            );

            for key in if parallel { ["skip", "first"] } else { ["first", "skip"] } {
                run_step(&scarlett, id, key).await;
                let now = states_of(id).await;
                assert_eq!(now["parent"], "waitingforchildren", "{label}");
                assert_eq!(now["parent-rescue"], "pending", "{label}");
                assert_eq!(now["join"], "pending", "{label}");
            }

            let now = states_of(id).await;
            assert_eq!(now["skip"], "skipped");
            assert_eq!(now["last"], "queued");
            assert_eq!(probe::count(id, "action:skip"), 0);

            run_step(&scarlett, id, "last").await;
            let now = states_of(id).await;
            assert_eq!(now["join"], "queued", "{label}");
            assert_eq!(now["parent-rescue"], "pending", "{label}");

            run_step(&scarlett, id, "join").await;
            let now = states_of(id).await;
            assert_eq!(now["parent"], "failed", "{label}");
            assert_eq!(now["parent-rescue"], "queued", "{label}");
            assert_eq!(now["after"], "cancelled", "{label}");

            run_step(&scarlett, id, "parent-rescue").await;
            for key in ["skip", "last", "join", "parent-rescue", "after"] {
                run_step(&scarlett, id, key).await;
            }

            assert_eq!(
                states_of(id).await,
                states([
                    ("after", "cancelled"),
                    ("child", "failed"),
                    ("first", "completed"),
                    ("join", "completed"),
                    ("last", "completed"),
                    ("parent", "failed"),
                    ("parent-rescue", "completed"),
                    ("skip", "skipped"),
                ]),
                "{label}"
            );
            assert_eq!(status_of(id).await, "failed");
            assert_eq!(step(id, "child").await, failure);
            assert_eq!(
                probe::counts(id, "action:"),
                ["first", "join", "last", "parent", "parent-rescue"]
                    .into_iter()
                    .map(|key| (key.to_owned(), 1))
                    .collect()
            );
            assert_eq!(states_of(unrelated.id).await, states([("unrelated", "queued")]));
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn drains_parallel_and_sequential_child_rescues_before_activating_parent_recovery(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for outcome in ["fail", "stop"] {
        for reversed in [false, true] {
            let unrelated = scarlett.start(Workflow::new(vec![ok("unrelated")])).await?;
            let nodes = vec![
                ok("0"),
                node("child", outcome, 0, Some("0"), None),
                node("unused", "success", 0, Some("0"), None),
                node("later-child", "success", 1, Some("0"), None),
                node("parallel-a", "success", 0, None, Some("child")),
                node("parallel-b", "success", 0, None, Some("child")),
                node("repair", "success", 0, Some("parallel-a"), None),
                node("join", "success", 1, None, Some("child")),
                node("parent-rescue", "success", 0, None, Some("0")),
                ok("after").stage(1),
            ];
            let flow = scarlett.start(Workflow::new(ordered(nodes, reversed))).await?;
            let id = flow.id;
            let label = format!("{outcome} reversed {reversed}");

            run_step(&scarlett, id, "0").await;
            assert_eq!(states_of(id).await["parent-rescue"], "pending");
            let unused = step(id, "unused").await;

            run_step(&scarlett, id, "child").await;
            assert_eq!(
                states_of(id).await,
                states([
                    ("0", "waitingforchildren"),
                    ("after", "pending"),
                    ("child", if outcome == "fail" { "failed" } else { "stopped" }),
                    ("join", "pending"),
                    ("later-child", "cancelled"),
                    ("parallel-a", "queued"),
                    ("parallel-b", "queued"),
                    ("parent-rescue", "pending"),
                    ("repair", "pending"),
                    ("unused", "cancelled"),
                ]),
                "{label}"
            );
            assert_eq!(step(id, "unused").await.error.as_deref(), Some("A sibling failed."));
            assert!(scarlett.claim(unused.id, unused.attempt.unwrap()).await?.is_none());

            run_step(&scarlett, id, "parallel-a").await;
            run_step(&scarlett, id, "parallel-b").await;
            assert_eq!(states_of(id).await["join"], "pending", "{label}");

            run_step(&scarlett, id, "repair").await;
            let now = states_of(id).await;
            assert_eq!(now["join"], "queued", "{label}");
            assert_eq!(now["parent-rescue"], "pending", "{label}");

            run_step(&scarlett, id, "join").await;
            let now = states_of(id).await;
            assert_eq!(now["0"], "failed", "{label}");
            assert_eq!(now["parent-rescue"], "queued", "{label}");
            assert_eq!(now["after"], "cancelled", "{label}");

            run_step(&scarlett, id, "parent-rescue").await;
            run_step(&scarlett, id, "parent-rescue").await;

            assert_eq!(status_of(id).await, "failed");
            assert_eq!(probe::count(id, "action:parent-rescue"), 1);
            let constructed = constructed_names(id);
            for never in ["unused", "later-child", "after"] {
                assert!(
                    !constructed.iter().any(|name| name == never),
                    "{label}: {never} was constructed"
                );
            }
            assert_eq!(states_of(unrelated.id).await, states([("unrelated", "queued")]));
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn waits_for_recovery_of_a_failed_rescue_and_cancels_its_later_stages(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for reversed in [false, true] {
        let nodes = vec![
            ok("parent"),
            node("child", "fail", 0, Some("parent"), None),
            node("rescue", "success", 0, None, Some("child")),
            node("repair", "fail", 0, Some("rescue"), None),
            node("repair-fallback", "success", 0, None, Some("repair")),
            node("rescue-fallback", "success", 0, None, Some("rescue")),
            node("later-rescue", "success", 1, None, Some("child")),
            node("parent-rescue", "success", 0, None, Some("parent")),
        ];
        let flow = scarlett.start(Workflow::new(ordered(nodes, reversed))).await?;
        let id = flow.id;

        for key in ["parent", "child", "rescue", "repair"] {
            run_step(&scarlett, id, key).await;
        }

        assert_eq!(
            states_of(id).await,
            states([
                ("child", "failed"),
                ("later-rescue", "pending"),
                ("parent", "waitingforchildren"),
                ("parent-rescue", "pending"),
                ("repair", "failed"),
                ("repair-fallback", "queued"),
                ("rescue", "waitingforchildren"),
                ("rescue-fallback", "pending"),
            ]),
            "reversed {reversed}"
        );

        run_step(&scarlett, id, "repair-fallback").await;
        let now = states_of(id).await;
        assert_eq!(now["rescue"], "failed");
        assert_eq!(now["rescue-fallback"], "queued");
        assert_eq!(now["later-rescue"], "cancelled");
        assert_eq!(now["parent-rescue"], "pending");

        run_step(&scarlett, id, "rescue-fallback").await;
        let now = states_of(id).await;
        assert_eq!(now["parent"], "failed");
        assert_eq!(now["parent-rescue"], "queued");

        run_step(&scarlett, id, "parent-rescue").await;
        assert_eq!(status_of(id).await, "failed");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn waits_for_already_running_siblings_and_their_own_recovery_before_parent_recovery(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for sibling_fails in [false, true] {
        let flow = scarlett
            .start(Workflow::new(vec![
                ok("parent"),
                node("first", "fail", 0, Some("parent"), None),
                node("sibling", "success", 0, Some("parent"), None),
                node("first-rescue", "success", 0, None, Some("first")),
                node("sibling-rescue", "success", 0, None, Some("sibling")),
                node("parent-rescue", "success", 0, None, Some("parent")),
            ]))
            .await?;
        let id = flow.id;

        run_step(&scarlett, id, "parent").await;
        let sibling = step(id, "sibling").await;
        let attempt = sibling.attempt.unwrap();
        scarlett.claim(sibling.id, attempt).await?;

        run_step(&scarlett, id, "first").await;
        run_step(&scarlett, id, "first-rescue").await;
        let now = states_of(id).await;
        assert_eq!(now["parent"], "waitingforchildren");
        assert_eq!(now["sibling"], "running");
        assert_eq!(now["parent-rescue"], "pending");

        if sibling_fails {
            scarlett
                .decide(sibling.id, attempt, Decision::fail().reason("Another child failed."))
                .await?;
            let now = states_of(id).await;
            assert_eq!(now["sibling-rescue"], "queued");
            assert_eq!(now["parent-rescue"], "pending");
            run_step(&scarlett, id, "sibling-rescue").await;
        } else {
            scarlett.save_action(sibling.id, attempt, Value::Null).await?;
            scarlett.finish(sibling.id, attempt).await?;
            assert_eq!(states_of(id).await["sibling-rescue"], "skipped");
            let history = scarlett::HistoryRecord::for_step(step(id, "sibling-rescue").await.id).await?;
            assert_eq!(
                history.last().unwrap().reason.as_deref(),
                Some("Recovery not required.")
            );
        }

        assert_eq!(
            states_of(id).await["parent-rescue"],
            "queued",
            "sibling fails {sibling_fails}"
        );
        run_step(&scarlett, id, "parent-rescue").await;
        assert_eq!(status_of(id).await, "failed");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_activate_recovery_for_successful_skipped_or_cancelled_children(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for outcome in ["success", "skip", "cancel"] {
        let flow = scarlett
            .start(Workflow::new(vec![
                ok("parent"),
                node("child", outcome, 0, Some("parent"), None),
                node("child-rescue", "success", 0, None, Some("child")),
                node("parent-rescue", "success", 0, None, Some("parent")),
            ]))
            .await?;
        let id = flow.id;

        run_step(&scarlett, id, "parent").await;
        assert_eq!(states_of(id).await["child"], "queued");

        if outcome == "cancel" {
            assert!(scarlett.cancel(step(id, "child").await.id, false).await?);
        } else {
            run_step(&scarlett, id, "child").await;
        }

        let cancelled = outcome == "cancel";
        assert_eq!(
            states_of(id).await,
            states([
                (
                    "child",
                    match outcome {
                        "success" => "completed",
                        "skip" => "skipped",
                        _ => "cancelled",
                    }
                ),
                ("child-rescue", "skipped"),
                ("parent", if cancelled { "cancelled" } else { "completed" }),
                ("parent-rescue", "skipped"),
            ]),
            "{outcome}"
        );
        assert_eq!(
            status_of(id).await,
            if cancelled { "cancelled" } else { "completed" },
            "{outcome}"
        );

        let constructed = constructed_names(id);
        assert!(
            !constructed
                .iter()
                .any(|name| name == "child-rescue" || name == "parent-rescue")
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_ancestors_waiting_through_a_throttled_resolver_without_consuming_its_retries(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            node("child", "fail", 0, Some("parent"), None),
            Node::of::<Throttling>("rescue")
                .input("source", "policy")
                .input("seconds", 7)
                .rescues("child"),
            node("parent-rescue", "success", 0, None, Some("parent")),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "parent").await;
    run_step(&scarlett, id, "child").await;
    assert_eq!(states_of(id).await["parent-rescue"], "pending");

    run_step(&scarlett, id, "rescue").await;
    let rescue = step(id, "rescue").await;
    assert_eq!(rescue.failures, 0);
    assert_eq!(
        rescue.available_at,
        Some(Timestamp::from_microsecond(clock::now().as_microsecond() + 7_000_000).unwrap())
    );

    probe::set(id, "unblocked", true);
    run_step(&scarlett, id, "rescue").await;
    assert_eq!(states_of(id).await["parent"], "waitingforchildren");

    app.travel(7.seconds());
    run_step(&scarlett, id, "rescue").await;
    assert_eq!(states_of(id).await["parent-rescue"], "queued");
    assert_eq!(probe::count(id, "throttling-actions"), 1);

    run_step(&scarlett, id, "parent-rescue").await;
    assert_eq!(status_of(id).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn revokes_a_recovering_subtree_without_admitting_ancestor_rescues_or_accepting_stale_outcomes(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            node("child", "fail", 0, Some("parent"), None),
            node("rescue", "success", 0, None, Some("child")),
            node("parent-rescue", "success", 0, None, Some("parent")),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "parent").await;
    run_step(&scarlett, id, "child").await;
    let rescue = step(id, "rescue").await;
    let attempt = rescue.attempt.unwrap();
    scarlett.claim(rescue.id, attempt).await?;
    scarlett.save_action(rescue.id, attempt, Value::Null).await?;
    assert_eq!(states_of(id).await["parent"], "waitingforchildren");

    assert!(scarlett.cancel_workflow(id).await?);
    assert!(!scarlett.finish(rescue.id, attempt).await?);

    assert_eq!(
        states_of(id).await,
        states([
            ("child", "failed"),
            ("parent", "cancelled"),
            ("parent-rescue", "cancelled"),
            ("rescue", "cancelled")
        ])
    );
    assert_eq!(status_of(id).await, "failed");
    assert!(
        DeliveryRecord::for_step(step(id, "parent-rescue").await.id)
            .await?
            .is_empty()
    );
    assert!(!scarlett.cancel_workflow(id).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn drains_every_level_of_a_deep_cascade_exactly_once_regardless_of_declaration_order(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for depth in [1_usize, 4, 12] {
        for reversed in [false, true] {
            let mut nodes = Vec::new();
            for level in 0..depth {
                let parent = (level > 0).then(|| format!("parent-{}", level - 1));
                nodes.push(node(&format!("parent-{level}"), "success", 0, parent.as_deref(), None));
                nodes.push(node(
                    &format!("rescue-{level}"),
                    "success",
                    0,
                    None,
                    Some(&format!("parent-{level}")),
                ));
            }
            nodes.push(node("leaf", "fail", 0, Some(&format!("parent-{}", depth - 1)), None));
            nodes.push(node("leaf-rescue", "success", 0, None, Some("leaf")));
            nodes.push(ok("after").stage(1));

            let flow = scarlett.start(Workflow::new(ordered(nodes, reversed))).await?;
            let id = flow.id;
            let label = format!("depth {depth} reversed {reversed}");

            for level in 0..depth {
                run_step(&scarlett, id, &format!("parent-{level}")).await;
            }
            run_step(&scarlett, id, "leaf").await;
            assert_eq!(
                states_of(id)
                    .await
                    .values()
                    .filter(|state| *state == "waitingforchildren")
                    .count(),
                depth,
                "{label}"
            );

            let mut rescues = vec!["leaf-rescue".to_owned()];
            rescues.extend((0..depth).rev().map(|level| format!("rescue-{level}")));

            for (index, key) in rescues.iter().enumerate() {
                let queued: Vec<String> = states_of(id)
                    .await
                    .into_iter()
                    .filter(|(_, state)| state == "queued")
                    .map(|(key, _)| key)
                    .collect();
                assert_eq!(queued, vec![key.clone()], "{label}");

                if let Some(next) = rescues.get(index + 1) {
                    run_step(&scarlett, id, next).await;
                    assert_eq!(states_of(id).await[next], "pending", "{label}");
                }

                run_step(&scarlett, id, key).await;
                run_step(&scarlett, id, key).await;

                assert_eq!(probe::count(id, &format!("action:{key}")), 1, "{label} {key}");
                assert_eq!(
                    DeliveryRecord::for_step(step(id, key).await.id).await?.len(),
                    1,
                    "{label} {key}"
                );
            }

            assert_eq!(status_of(id).await, "failed", "{label}");
            assert_eq!(states_of(id).await["after"], "cancelled", "{label}");
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_recovery_cascading_after_resolver_retry_or_verification_exhaustion(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| {
        config.retry.attempts = 2;
        config.retry.backoff_seconds = vec![3];
        config.verification.attempts = 2;
        config.verification.backoff_seconds = vec![3];
    });

    for mode in ["throw", "verify"] {
        let flow = scarlett
            .start(Workflow::new(vec![
                ok("parent"),
                node("child", "fail", 0, Some("parent"), None),
                node("rescue", mode, 0, None, Some("child")),
                node("fallback", "success", 0, None, Some("rescue")),
                node("parent-rescue", "success", 0, None, Some("parent")),
            ]))
            .await?;
        let id = flow.id;

        run_step(&scarlett, id, "parent").await;
        run_step(&scarlett, id, "child").await;
        assert_eq!(states_of(id).await["rescue"], "queued");

        run_step(&scarlett, id, "rescue").await;
        assert_eq!(
            states_of(id).await,
            states([
                ("child", "failed"),
                ("fallback", "pending"),
                ("parent", "waitingforchildren"),
                ("parent-rescue", "pending"),
                ("rescue", "queued"),
            ]),
            "{mode}"
        );

        app.travel(3.seconds());
        run_step(&scarlett, id, "rescue").await;
        assert_eq!(
            states_of(id).await,
            states([
                ("child", "failed"),
                ("fallback", "queued"),
                ("parent", "waitingforchildren"),
                ("parent-rescue", "pending"),
                ("rescue", "failed"),
            ]),
            "{mode}"
        );
        assert_eq!(
            probe::count(id, "action:rescue"),
            if mode == "throw" { 2 } else { 1 },
            "{mode}"
        );

        run_step(&scarlett, id, "fallback").await;
        assert_eq!(states_of(id).await["parent-rescue"], "queued");

        run_step(&scarlett, id, "parent-rescue").await;
        assert_eq!(status_of(id).await, "failed");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn resumes_cascading_recovery_after_an_exhausted_resolver_lease_without_accepting_its_old_worker(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.retry.attempts = 1);

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            node("child", "fail", 0, Some("parent"), None),
            node("rescue", "success", 0, None, Some("child")),
            node("fallback", "success", 0, None, Some("rescue")),
            node("parent-rescue", "success", 0, None, Some("parent")),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "parent").await;
    run_step(&scarlett, id, "child").await;
    let rescue = step(id, "rescue").await;
    let attempt = rescue.attempt.unwrap();
    scarlett.claim(rescue.id, attempt).await?;
    assert_eq!(states_of(id).await["parent"], "waitingforchildren");

    app.travel((rescue.execution_options(scarlett.config()).lease_seconds + 1).seconds());
    assert_eq!(scarlett.resume(Some(id)).await?, 1);

    assert_eq!(
        states_of(id).await,
        states([
            ("child", "failed"),
            ("fallback", "queued"),
            ("parent", "waitingforchildren"),
            ("parent-rescue", "pending"),
            ("rescue", "failed"),
        ])
    );
    assert!(!scarlett.save_action(rescue.id, attempt, json!(null)).await?);

    run_step(&scarlett, id, "fallback").await;
    assert_eq!(states_of(id).await["parent-rescue"], "queued");

    run_step(&scarlett, id, "parent-rescue").await;
    assert_eq!(status_of(id).await, "failed");

    Ok(())
}
