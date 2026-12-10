//! Port of tests/Feature/DispatcherParityTest.php.

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    ChildPlan, Context, Decision, Failure, Inputs, Node, Outcome, Scarlett, ScarlettConfig, Step, StepRecord,
    StepState, SubjectSlot, Workflow, WorkflowRecord, async_trait, clock,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::common::*;

/// Logs every lifecycle call, and can decide in `before`, recover in `on_exception`, or discover
/// one child per level.
struct DispatcherParity {
    name: String,
    mode: String,
    value: Value,
    spawn_depth: i64,
}

impl DispatcherParity {
    fn from(inputs: &Inputs) -> laravel::Result<Self> {
        Ok(Self {
            name: inputs.get("name")?,
            mode: inputs.optional("mode")?.unwrap_or_else(|| "value".to_owned()),
            value: inputs.raw("value").cloned().unwrap_or(Value::Null),
            spawn_depth: inputs.optional("spawn_depth")?.unwrap_or(0),
        })
    }

    fn event(&self, context: &Context, kind: &str, detail: &str) {
        probe::log(context.workflow_id, "events", json!([kind, self.name, detail]));
    }

    fn precheck(&self, context: &Context) -> Option<Decision> {
        self.event(context, "before", &self.mode);

        match self.mode.as_str() {
            "before-skip" => Some(Decision::skip()),
            "before-stop" => Some(Decision::stop().reason("Stopped in before")),
            "before-fail" => Some(Decision::fail().reason("Failed in before")),
            "before-retry-once" if context.failures == 0 => Some(Decision::retry_after(0)),
            _ => None,
        }
    }

    fn act(&self, context: &Context) -> laravel::Result<Outcome> {
        self.event(context, "handle", &self.mode);

        match self.mode.as_str() {
            "throw-resolve" | "throw-children" => {
                Err(laravel::Error::msg(format!("Recovered exception in {}", self.name)))
            }
            "fail" => Err(laravel::Error::msg(format!("Fatal error in {}", self.name))),
            "spawn" if self.spawn_depth > 0 => {
                let key = format!("child-{}", self.spawn_depth);
                let child = Node::of::<Self>(key.clone())
                    .input("name", key.clone())
                    .input("mode", if self.spawn_depth > 1 { "spawn" } else { "value" })
                    .input("value", self.value.clone())
                    .input("spawn_depth", self.spawn_depth - 1);

                Ok(Outcome::children(vec![child]).result_from(key).into())
            }
            _ => Ok(Outcome::Value(self.value.clone())),
        }
    }

    fn fallback(&self) -> ChildPlan {
        Outcome::children(vec![
            Node::of::<Echo>("fallback-leaf").input("value", self.value.clone()),
        ])
        .result_from("fallback-leaf")
    }
}

#[async_trait]
impl Step for DispatcherParity {
    const NAME: &'static str = "dispatcher-parity";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Self::from(inputs)
    }

    async fn before(&mut self, context: &Context) -> laravel::Result<Option<Decision>> {
        Ok(self.precheck(context))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        self.act(context)
    }

    async fn on_exception(&mut self, _error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        self.event(context, "onException", &self.mode);

        Ok(match self.mode.as_str() {
            "throw-resolve" => Decision::complete(self.value.clone()),
            "throw-children" => Decision::children(self.fallback()),
            _ => Decision::retry(),
        })
    }

    async fn on_failure(&mut self, context: &Context, failure: &Failure) -> laravel::Result<()> {
        probe::bump(context.workflow_id, "parity-hooks");
        self.event(context, "onFailure", failure.cause.as_str());

        Ok(())
    }
}

/// Starts the admission cooldown from inside its own running action, then discovers children.
struct CooldownRuntimeParent(DispatcherParity);

#[async_trait]
impl Step for CooldownRuntimeParent {
    const NAME: &'static str = "cooldown-runtime-parent";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(DispatcherParity::from(inputs)?))
    }

    async fn before(&mut self, context: &Context) -> laravel::Result<Option<Decision>> {
        Ok(self.0.precheck(context))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        let state = StepRecord::find(context.step_id)
            .await?
            .expect("the running step exists")
            .state;
        self.0.event(context, "cooldown", state.as_str());
        context.scarlett().cooldown().await?;

        self.0.act(context)
    }
}

fn local(change: impl FnOnce(&mut ScarlettConfig)) -> Scarlett {
    provider()
        .step::<DispatcherParity>()
        .step::<CooldownRuntimeParent>()
        .configure(change)
        .build()
}

fn local_wired() -> (Scarlett, Arc<Wire>) {
    let wire = Arc::new(Wire::default());
    let scarlett = provider()
        .step::<DispatcherParity>()
        .step::<CooldownRuntimeParent>()
        .transport(WireTransport(Arc::clone(&wire)))
        .build();

    (scarlett, wire)
}

fn parity(key: &str, mode: &str) -> Node {
    Node::of::<DispatcherParity>(key).input("name", key).input("mode", mode)
}

fn echo(key: &str) -> Node {
    Node::of::<Echo>(key)
}

fn events(workflow: laravel::str::Uuid) -> Vec<Value> {
    probe::entries(workflow, "events")
}

async fn cooling_down() -> bool {
    db::query!("SELECT cooldown FROM scarlett_control WHERE id = 'admission'")
        .select_one_as::<bool>()
        .await
        .unwrap()
        .unwrap()
}

fn shifted(seconds: i64) -> Timestamp {
    Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap()
}

#[laravel::test(app = crate::common::create)]
async fn persists_falsy_scalar_empty_array_zero_float_and_null_results_and_passes_them_downstream_via_from_result(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    let rows = [
        ("integer zero", json!(0)),
        ("boolean false", json!(false)),
        ("empty string", json!("")),
        ("empty array", json!([])),
        ("float zero", json!(0.0)),
        ("null", Value::Null),
    ];

    for (name, expected) in rows {
        let flow = scarlett
            .start(Workflow::new(vec![
                parity("producer", "value").input("value", expected.clone()),
                echo("consumer").stage(1).input_from("value", "producer"),
            ]))
            .await?;

        run_step(&scarlett, flow.id, "producer").await;
        run_step(&scarlett, flow.id, "consumer").await;

        let producer = step(flow.id, "producer").await;
        let consumer = step(flow.id, "consumer").await;
        assert_eq!(status_of(flow.id).await, "completed", "{name}");
        assert!(producer.has_result, "{name}");
        assert_eq!(producer.result, Some(expected.clone()), "{name}");
        assert_eq!(
            producer.result.as_ref().unwrap().to_string(),
            expected.to_string(),
            "{name}"
        );
        assert!(consumer.has_result, "{name}");
        assert_eq!(consumer.result, Some(expected.clone()), "{name}");
        assert_eq!(
            consumer.result.as_ref().unwrap().to_string(),
            expected.to_string(),
            "{name}"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn completes_a_parent_when_one_parallel_child_skips_while_another_completes_and_keeps_rescues_skipped(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            ok("done").parent("parent"),
            controlled("skipped", "skip").parent("parent"),
            ok("rescue").rescues("parent"),
            ok("after").stage(1),
        ]))
        .await?;

    for key in ["parent", "done", "skipped", "parent", "after"] {
        run_step(&scarlett, flow.id, key).await;
    }

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("after", "completed"),
            ("done", "completed"),
            ("parent", "completed"),
            ("rescue", "skipped"),
            ("skipped", "skipped")
        ])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn refuses_non_forced_cancellation_of_a_waiting_parent_and_isolates_stage_failures_across_parallel_work_and_workflows(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let parent_flow = scarlett
        .start(Workflow::new(vec![ok("parent"), ok("child").parent("parent")]).for_subject("order", "101"))
        .await?;
    run_step(&scarlett, parent_flow.id, "parent").await;
    let child = step(parent_flow.id, "child").await;
    scarlett.claim(child.id, child.attempt.unwrap()).await?;
    let parent = step(parent_flow.id, "parent").await;

    assert!(!scarlett.cancel(parent.id, false).await?);
    assert_eq!(
        step(parent_flow.id, "parent").await.state,
        StepState::WaitingForChildren
    );

    let isolated = scarlett
        .start(
            Workflow::new(vec![
                controlled("fail-left", "fail"),
                controlled("fail-right", "fail"),
                ok("running-sibling"),
                ok("stage-1").stage(1),
            ])
            .for_subject("order", "101"),
        )
        .await?;
    let unrelated = scarlett
        .start(Workflow::new(vec![ok("independent")]).for_subject("order", "101"))
        .await?;

    let sibling = step(isolated.id, "running-sibling").await;
    let sibling_attempt = sibling.attempt.unwrap();
    scarlett.claim(sibling.id, sibling_attempt).await?;
    run_step(&scarlett, isolated.id, "fail-left").await;
    run_step(&scarlett, isolated.id, "fail-right").await;

    assert_eq!(step(isolated.id, "running-sibling").await.state, StepState::Running);
    assert_eq!(step(isolated.id, "stage-1").await.state, StepState::Cancelled);
    assert_eq!(status_of(isolated.id).await, "running");

    assert!(scarlett.save_action(sibling.id, sibling_attempt, json!("done")).await?);
    assert!(scarlett.finish(sibling.id, sibling_attempt).await?);
    run_step(&scarlett, unrelated.id, "independent").await;

    assert_eq!(status_of(isolated.id).await, "failed");
    assert_eq!(step(isolated.id, "running-sibling").await.state, StepState::Completed);
    assert_eq!(status_of(unrelated.id).await, "completed");
    assert_eq!(status_of(parent_flow.id).await, "running");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn orders_deliveries_by_priority_within_a_stage_and_inherits_queue_connection_and_priority_onto_runtime_children(
    app: Application,
) -> laravel::Result<()> {
    app.freeze_second();
    let (scarlett, wire) = local_wired();

    let flow = scarlett
        .start(Workflow::new(vec![
            echo("low").priority(1).queue("low-q").input("value", "low"),
            parity("high", "spawn")
                .priority(10)
                .queue("priority-q")
                .connection("sync")
                .input("value", "deep")
                .input("spawn_depth", 2),
        ]))
        .await?;

    let high = step(flow.id, "high").await;
    let low = step(flow.id, "low").await;
    let pushed: Vec<_> = wire
        .steps
        .lock()
        .unwrap()
        .iter()
        .map(|dispatch| (dispatch.id, dispatch.queue.clone(), dispatch.connection.clone()))
        .collect();
    assert_eq!(
        pushed,
        vec![
            (high.id, "priority-q".to_owned(), Some("sync".to_owned())),
            (low.id, "low-q".to_owned(), None)
        ]
    );

    scarlett.run_step(high.id, high.attempt.unwrap()).await?;

    let child = step(flow.id, &format!("{}/child-2", high.id)).await;
    assert_eq!(
        (child.queue.as_str(), child.connection.as_deref(), child.priority),
        ("priority-q", Some("sync"), 10)
    );

    scarlett.run_step(child.id, child.attempt.unwrap()).await?;

    let grandchild = step(flow.id, &format!("{}/child-1", child.id)).await;
    assert_eq!(
        (
            grandchild.queue.as_str(),
            grandchild.connection.as_deref(),
            grandchild.priority
        ),
        ("priority-q", Some("sync"), 10)
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn allows_already_running_multi_stage_and_runtime_child_workflows_to_finish_during_cooldown_while_new_work_stays_held(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    let running = scarlett
        .start(Workflow::new(vec![
            parity("stage-0", "spawn")
                .input("value", "expanded")
                .input("spawn_depth", 1),
            echo("stage-1").stage(1).input_from("value", "stage-0"),
        ]))
        .await?;
    run_step(&scarlett, running.id, "stage-0").await;

    scarlett.cooldown().await?;
    let held = scarlett
        .start(Workflow::new(vec![echo("held-step").input("value", "later")]))
        .await?;
    assert_eq!(status_of(held.id).await, "held");
    assert_eq!(states_of(held.id).await, states([("held-step", "pending")]));

    let stage_0 = step(running.id, "stage-0").await;
    run_step(&scarlett, running.id, &format!("{}/child-1", stage_0.id)).await;
    run_step(&scarlett, running.id, "stage-0").await;
    run_step(&scarlett, running.id, "stage-1").await;

    assert_eq!(status_of(running.id).await, "completed");
    assert_eq!(step(running.id, "stage-1").await.result, Some(json!("expanded")));
    assert_eq!(status_of(held.id).await, "held");

    scarlett.reopen().await?;
    run_step(&scarlett, held.id, "held-step").await;
    assert_eq!(status_of(held.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_children_and_grandchildren_created_after_cooldown_begins_inside_a_running_parent_while_unrelated_work_stays_held(
    app: Application,
) -> laravel::Result<()> {
    app.freeze_second();
    let (scarlett, wire) = local_wired();
    let sent = |id| wire.steps.lock().unwrap().iter().any(|dispatch| dispatch.id == id);

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<CooldownRuntimeParent>("parent")
                .input("name", "parent")
                .input("mode", "spawn")
                .input("spawn_depth", 2)
                .input("value", "during cooldown"),
        ]))
        .await?;
    let parent = step(flow.id, "parent").await;

    assert_eq!(states_of(flow.id).await, states([("parent", "queued")]));
    assert!(events(flow.id).is_empty());
    assert!(!cooling_down().await);

    run_step(&scarlett, flow.id, "parent").await;

    let children = children_of(flow.id, "parent").await;
    assert_eq!(children.len(), 1);
    let child = children[0].clone();
    assert_eq!(
        events(flow.id),
        vec![
            json!(["before", "parent", "spawn"]),
            json!(["cooldown", "parent", "running"]),
            json!(["handle", "parent", "spawn"])
        ]
    );
    assert!(cooling_down().await);
    assert_eq!(step(flow.id, "parent").await.state, StepState::WaitingForChildren);
    assert_eq!(child.state, StepState::Queued);
    assert_eq!(step_count(flow.id).await, 2);
    assert!(sent(child.id));

    let held = scarlett
        .start(Workflow::new(vec![
            parity("unrelated", "value").input("value", "blocked"),
        ]))
        .await?;
    let held_step = step(held.id, "unrelated").await;
    assert_eq!(held.status, "held");
    assert_eq!(states_of(held.id).await, states([("unrelated", "pending")]));

    run_step(&scarlett, held.id, "unrelated").await;
    assert_eq!(step(held.id, "unrelated").await, held_step);

    run_step(&scarlett, flow.id, &child.key).await;

    let grandchildren = children_of(flow.id, &child.key).await;
    assert_eq!(grandchildren.len(), 1);
    let grandchild = grandchildren[0].clone();
    assert_eq!(step(flow.id, &child.key).await.state, StepState::WaitingForChildren);
    assert_eq!(grandchild.state, StepState::Queued);
    assert_eq!(step_count(flow.id).await, 3);
    assert!(cooling_down().await);
    assert!(sent(grandchild.id));

    run_step(&scarlett, flow.id, &grandchild.key).await;
    run_step(&scarlett, flow.id, &child.key).await;
    run_step(&scarlett, flow.id, "parent").await;
    run_step(&scarlett, held.id, "unrelated").await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step(flow.id, "parent").await.state, StepState::Completed);
    assert_eq!(step(flow.id, &child.key).await.state, StepState::Completed);
    assert_eq!(step(flow.id, &grandchild.key).await.state, StepState::Completed);
    assert_eq!(step(flow.id, "parent").await.result, Some(json!("during cooldown")));
    assert_eq!(parent.result, None);

    let handled: Vec<Value> = events(flow.id)
        .into_iter()
        .filter(|event| event[0] == "handle")
        .collect();
    assert_eq!(
        handled,
        vec![
            json!(["handle", "parent", "spawn"]),
            json!(["handle", "child-2", "spawn"]),
            json!(["handle", "child-1", "value"])
        ]
    );

    let still_held = workflow(held.id).await;
    assert_eq!(still_held.status, "held");
    assert_eq!(still_held.started_at, None);
    assert_eq!(step(held.id, "unrelated").await, held_step);
    assert!(events(held.id).is_empty());
    assert!(cooling_down().await);
    assert!(!sent(held_step.id));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn handles_before_skip_stop_fail_and_retry_decisions_without_prematurely_executing_handle(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    let rows = [
        ("before-skip", "skipped", "completed"),
        ("before-stop", "stopped", "failed"),
        ("before-fail", "failed", "failed"),
        ("before-retry-once", "completed", "completed"),
    ];

    for (mode, expected_state, expected_status) in rows {
        let flow = scarlett
            .start(Workflow::new(vec![
                parity("guarded", mode).execution(options().attempts(2).backoff_seconds(vec![0])),
                echo("after").stage(1).input("value", "next"),
            ]))
            .await?;

        run_step(&scarlett, flow.id, "guarded").await;

        if expected_state == "completed" {
            assert_eq!(states_of(flow.id).await["guarded"], "queued", "{mode}");
            assert_eq!(events(flow.id), vec![json!(["before", "guarded", mode])], "{mode}");

            run_step(&scarlett, flow.id, "guarded").await;
            assert_eq!(
                events(flow.id),
                vec![
                    json!(["before", "guarded", mode]),
                    json!(["before", "guarded", mode]),
                    json!(["handle", "guarded", mode])
                ],
                "{mode}"
            );
        } else {
            assert_eq!(events(flow.id), vec![json!(["before", "guarded", mode])], "{mode}");
        }

        if matches!(expected_state, "skipped" | "completed") {
            run_step(&scarlett, flow.id, "after").await;
            assert!(workflow(flow.id).await.failures().await?.is_empty(), "{mode}");
        } else {
            assert_eq!(workflow(flow.id).await.failures().await?.len(), 1, "{mode}");
            run_failure(&scarlett, flow.id, "guarded").await;
            assert_eq!(probe::count(flow.id, "parity-hooks"), 1, "{mode}");
        }

        assert_eq!(states_of(flow.id).await["guarded"], expected_state, "{mode}");
        assert_eq!(status_of(flow.id).await, expected_status, "{mode}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn recovers_exceptions_in_on_exception_via_complete_or_children_without_activating_failure_hooks(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    for (mode, expected) in [
        ("throw-resolve", "from-complete"),
        ("throw-children", "from-fallback-child"),
    ] {
        let flow = scarlett
            .start(Workflow::new(vec![
                parity("worker", mode).input("value", expected),
                echo("rescue").rescues("worker").input("value", "unused-rescue"),
                echo("after").stage(1).input_from("value", "worker"),
            ]))
            .await?;

        run_step(&scarlett, flow.id, "worker").await;
        if mode == "throw-children" {
            let worker = step(flow.id, "worker").await;
            assert_eq!(worker.state, StepState::WaitingForChildren);
            run_step(&scarlett, flow.id, &format!("{}/fallback-leaf", worker.id)).await;
            run_step(&scarlett, flow.id, "worker").await;
        }
        run_step(&scarlett, flow.id, "after").await;

        assert_eq!(status_of(flow.id).await, "completed", "{mode}");
        assert_eq!(states_of(flow.id).await["rescue"], "skipped", "{mode}");
        assert_eq!(probe::count(flow.id, "parity-hooks"), 0, "{mode}");
        assert!(workflow(flow.id).await.failures().await?.is_empty(), "{mode}");
        assert_eq!(step(flow.id, "after").await.result, Some(json!(expected)), "{mode}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn ignores_obsolete_or_duplicate_deliveries_on_settled_or_recovered_steps(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    let flow = scarlett
        .start(Workflow::new(vec![
            parity("step", "value")
                .input("value", "ok")
                .execution(options().attempts(2).backoff_seconds(vec![0])),
        ]))
        .await?;
    let original = step(flow.id, "step").await;
    let first_attempt = original.attempt.unwrap();
    scarlett.claim(original.id, first_attempt).await?;
    expire_lease(original.id).await;
    assert!(scarlett.recover(original.id).await?);

    let second_attempt = step(flow.id, "step").await.attempt.unwrap();
    assert_ne!(second_attempt, first_attempt);

    scarlett.run_step(original.id, first_attempt).await?;
    assert_eq!(step(flow.id, "step").await.state, StepState::Queued);
    assert!(events(flow.id).is_empty());

    scarlett.run_step(original.id, second_attempt).await?;
    scarlett.run_step(original.id, second_attempt).await?;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        events(flow.id),
        vec![json!(["before", "step", "value"]), json!(["handle", "step", "value"])]
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn executes_past_due_and_immediate_parallel_siblings_while_holding_future_not_before_siblings_and_blocking_stage_1(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("past").not_before(shifted(-5)),
            ok("now"),
            ok("future").not_before(shifted(30)),
            ok("after").stage(1),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "past").await;
    run_step(&scarlett, flow.id, "now").await;
    run_step(&scarlett, flow.id, "future").await;

    assert_eq!(
        states_of(flow.id).await,
        states([
            ("after", "pending"),
            ("future", "queued"),
            ("now", "completed"),
            ("past", "completed")
        ])
    );
    assert_eq!(
        probe::counts(flow.id, "action:"),
        BTreeMap::from([("now".to_owned(), 1), ("past".to_owned(), 1)])
    );

    app.travel(30.seconds());
    run_step(&scarlett, flow.id, "future").await;
    run_step(&scarlett, flow.id, "after").await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        probe::counts(flow.id, "action:"),
        BTreeMap::from([
            ("after".to_owned(), 1),
            ("future".to_owned(), 1),
            ("now".to_owned(), 1),
            ("past".to_owned(), 1)
        ])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn queries_workflows_across_statuses_and_batch_reads_active_slot_assignments_without_cross_subject_leakage(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let subject = unique("pos");
    let (one, two, missing) = (
        format!("{subject}-1"),
        format!("{subject}-2"),
        format!("{subject}-missing"),
    );

    let completed = scarlett
        .start(Workflow::new(vec![ok("a")]).for_subject("position", one.clone()))
        .await?;
    run_step(&scarlett, completed.id, "a").await;
    let failed = scarlett
        .start(Workflow::new(vec![controlled("a", "fail")]).for_subject("position", one.clone()))
        .await?;
    run_step(&scarlett, failed.id, "a").await;

    let make = async |_previous| Ok(Some(Workflow::new(vec![ok("a")])));
    let running = scarlett
        .replace(SubjectSlot::new("position", one.clone(), "sync")?, make)
        .await?
        .unwrap();
    let other = scarlett
        .replace(SubjectSlot::new("position", two.clone(), "sync")?, make)
        .await?
        .unwrap();
    let other_type = scarlett
        .replace(SubjectSlot::new("account", one.clone(), "sync")?, make)
        .await?
        .unwrap();

    let for_one: BTreeMap<_, _> = WorkflowRecord::for_subject("position", &one)
        .await?
        .into_iter()
        .map(|workflow| (workflow.id, workflow.status))
        .collect();
    assert_eq!(
        for_one,
        BTreeMap::from([
            (completed.id, "completed".to_owned()),
            (failed.id, "failed".to_owned()),
            (running.id, "running".to_owned()),
        ])
    );
    assert_eq!(
        scarlett
            .current_for_subjects("position", &[one.clone(), two.clone(), missing], "sync")
            .await?,
        HashMap::from([(one.clone(), running.id), (two, other.id)])
    );
    assert_eq!(
        scarlett.current(&SubjectSlot::new("account", one, "sync")?).await?,
        Some(other_type.id)
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn refuses_to_archive_or_purge_workflows_while_an_unfinished_durable_failure_hook_keeps_the_graph_unsettled(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = Scarlett::resolve().await?;

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("parent")
                .input("name", "parent")
                .input("mode", "fail"),
        ]))
        .await?;
    let id = flow.id;
    run_step(&scarlett, id, "parent").await;
    assert_eq!(workflow(id).await.finished_at, None);

    let long_ago = shifted(-40 * 86_400);
    db::query!("UPDATE scarlett_workflows SET updated_at = {long_ago}, created_at = {long_ago} WHERE id = {id}")
        .update()
        .await?;

    let early = app.command_args(["scarlett:archive", "--days=1"]).await;
    early.assert_successful();
    early.assert_error_output_contains("Archived 0 workflow(s).");
    assert_eq!(workflow(id).await.archived_at, None);

    run_failure(&scarlett, id, "parent").await;
    assert!(workflow(id).await.finished_at.is_some());

    let two_days_ago = shifted(-2 * 86_400);
    db::query!("UPDATE scarlett_workflows SET finished_at = {two_days_ago} WHERE id = {id}")
        .update()
        .await?;
    let archived = app.command_args(["scarlett:archive", "--days=1"]).await;
    archived.assert_successful();
    archived.assert_error_output_contains("Archived 1 workflow(s).");

    db::query!("UPDATE scarlett_workflows SET archived_at = {two_days_ago} WHERE id = {id}")
        .update()
        .await?;
    let purged = app.command_args(["scarlett:purge", "--days=1"]).await;
    purged.assert_successful();
    purged.assert_error_output_contains("Purged 1 workflow(s).");
    assert_eq!(WorkflowRecord::find(id).await?, None);

    Ok(())
}
