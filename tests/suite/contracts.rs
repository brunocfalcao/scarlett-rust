//! Port of tests/Feature/ContractsTest.php. PHP Scarlett lets an application register extra step
//! states, transitions and transition guards; here the states are a closed set, so those cases are
//! covered by the closed-set tests at the end of this file (see PARITY.md).

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{
    Context, Decision, ExecuteFailure, ExecuteStep, FailureCause, FailureStatus, Inputs, InvalidArgument, Node,
    Outcome, Scarlett, ScarlettConfig, Step, StepState, ThrottlePolicy, Workflow, async_trait,
};
use serde_json::{Value, json};

use crate::common::*;

/// Its action always throws, and its exception handler accepts the work as done with result 0.
struct Accepting;

#[async_trait]
impl Step for Accepting {
    const NAME: &'static str = "accepting";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "accepting-actions");

        Err(laravel::Error::msg("Already performed."))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(Decision::complete(0))
    }

    async fn verify(&mut self, context: &Context, _result: &Value) -> laravel::Result<bool> {
        Ok(probe::on(context.workflow_id, "verified"))
    }
}

/// Its precheck supplies a result together with the state named by its input.
struct Completion {
    state: StepState,
    value: Value,
}

#[async_trait]
impl Step for Completion {
    const NAME: &'static str = "completion";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        let state: String = inputs.get("state")?;

        Ok(Self {
            state: StepState::parse(&state).ok_or_else(|| laravel::Error::msg("Unknown state."))?,
            value: inputs.raw("value").cloned().unwrap_or(Value::Null),
        })
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok(Some(Decision {
            state: Some(self.state),
            ..Decision::complete(self.value.clone())
        }))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Err(laravel::Error::msg("The precheck supplies the result."))
    }
}

fn local() -> Scarlett {
    provider().step::<Accepting>().step::<Completion>().build()
}

async fn set_completion_state(step_id: laravel::str::Uuid, state: &str) -> laravel::Result<()> {
    db::query!("UPDATE scarlett_steps SET completion_state = {state} WHERE id = {step_id}")
        .update()
        .await?;

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn coordinates_action_and_failure_attempts_however_the_engine_was_obtained(
    _app: Application,
) -> laravel::Result<()> {
    for construction in ["built directly", "container"] {
        let fake = queue::fake();
        let scarlett = if construction == "container" {
            Scarlett::resolve().await?
        } else {
            scarlett()
        };

        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<FailureAware>("action").input("name", "compatibility"),
            ]))
            .await?;
        let action = step(flow.id, "action").await;
        assert_eq!(action.state, StepState::Queued, "{construction}");

        let attempt = action.attempt.unwrap();
        assert_eq!(
            scarlett.claim(action.id, attempt).await?.map(|claimed| claimed.id),
            Some(action.id),
            "{construction}"
        );
        assert!(
            scarlett
                .decide(action.id, attempt, Decision::fail().reason("compatibility"))
                .await?,
            "{construction}"
        );

        let failure = failure_of(flow.id, "action").await.unwrap();
        assert_eq!(failure.status, FailureStatus::Queued, "{construction}");
        assert_eq!(failure.cause, FailureCause::Decided, "{construction}");

        scarlett.flush(flow.id).await;

        let hook_attempt = failure.attempt.unwrap();
        assert_eq!(
            scarlett
                .claim_failure(failure.id, hook_attempt)
                .await?
                .map(|claimed| claimed.id),
            Some(failure.id),
            "{construction}"
        );
        assert_eq!(
            failure_of(flow.id, "action").await.unwrap().status,
            FailureStatus::Running,
            "{construction}"
        );
        assert_eq!(
            scarlett.claim_failure(failure.id, hook_attempt).await?,
            None,
            "{construction}"
        );
        assert_eq!(status_of(flow.id).await, "running", "{construction}");

        fake.assert_pushed_times::<ExecuteStep>(1);
        fake.assert_pushed_times::<ExecuteFailure>(1);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn completes_a_failed_workflow_once_its_failure_hook_ran(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("action").input("name", "compatibility"),
        ]))
        .await?;
    let action = step(flow.id, "action").await;
    scarlett.claim(action.id, action.attempt.unwrap()).await?;
    assert!(
        scarlett
            .decide(
                action.id,
                action.attempt.unwrap(),
                Decision::fail().reason("compatibility")
            )
            .await?
    );
    assert_eq!(status_of(flow.id).await, "running");

    run_failure(&scarlett, flow.id, "action").await;

    assert_eq!(
        failure_of(flow.id, "action").await.unwrap().status,
        FailureStatus::Completed
    );
    assert_eq!(status_of(flow.id).await, "failed");
    assert_eq!(probe::count(flow.id, "hook"), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_accepted_exceptions_behind_mandatory_verification_and_preserves_zero_results(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Accepting>("accepted"),
            ok("after").stage(1),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "accepted").await;
    assert_eq!(
        states_of(flow.id).await,
        states([("accepted", "queued"), ("after", "pending")])
    );
    assert_eq!(probe::count(flow.id, "accepting-actions"), 1);

    probe::set(flow.id, "verified", true);
    app.travel(5.seconds());
    run_step(&scarlett, flow.id, "accepted").await;

    assert_eq!(
        states_of(flow.id).await,
        states([("accepted", "completed"), ("after", "queued")])
    );
    assert_eq!(probe::count(flow.id, "accepting-actions"), 1);
    assert_eq!(step(flow.id, "accepted").await.result, Some(json!(0)));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn applies_the_completion_state_only_after_its_descendants_conclude(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![ok("parent"), ok("child").parent("parent")]))
        .await?;

    run_step(&scarlett, flow.id, "parent").await;
    assert_eq!(
        states_of(flow.id).await,
        states([("child", "queued"), ("parent", "waitingforchildren")])
    );
    assert_eq!(
        step(flow.id, "parent").await.completion_state.as_deref(),
        Some("completed")
    );

    run_step(&scarlett, flow.id, "child").await;
    assert_eq!(
        states_of(flow.id).await,
        states([("child", "completed"), ("parent", "completed")])
    );
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_unsafe_timing_before_work_starts(_app: Application) -> laravel::Result<()> {
    let fake = queue::fake();

    let mut config = ScarlettConfig::default();
    config.worker_timeout = config.lease_seconds;
    let error = config.validate().unwrap_err();
    assert!(error.is::<InvalidArgument>());
    assert_eq!(
        error.to_string(),
        "The worker timeout must be shorter than the execution lease."
    );

    let unsafe_engine = engine(|config| config.worker_timeout = config.lease_seconds);
    let refused = unsafe_engine.start(Workflow::new(vec![ok("a")])).await.unwrap_err();
    assert_eq!(
        refused.to_string(),
        "The worker timeout must be shorter than the execution lease."
    );
    fake.assert_nothing_pushed();

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_ordered_recovery_stages_behind_all_parallel_recovery_outcomes(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("failed", "fail"),
            ok("r1").rescues("failed"),
            ok("r2").rescues("failed"),
            ok("join").stage(1).rescues("failed"),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "failed").await;
    run_step(&scarlett, flow.id, "r1").await;
    assert_eq!(
        states_of(flow.id).await,
        states([
            ("failed", "failed"),
            ("join", "pending"),
            ("r1", "completed"),
            ("r2", "queued")
        ])
    );

    run_step(&scarlett, flow.id, "r2").await;
    assert_eq!(states_of(flow.id).await["join"], "queued");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn attributes_an_unusable_completion_state_to_the_step_that_stored_it(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    // Without children the owner fails when it finishes; with a child it fails once the child settled.
    for with_child in [false, true] {
        let mut nodes = vec![ok("owner")];
        if with_child {
            nodes.push(ok("child").parent("owner"));
        }
        let flow = scarlett.start(Workflow::new(nodes)).await?;
        let owner = step(flow.id, "owner").await;
        assert_eq!(owner.state, StepState::Queued);

        let attempt = owner.attempt.unwrap();
        scarlett.claim(owner.id, attempt).await?;
        assert!(scarlett.save_action(owner.id, attempt, json!("kept")).await?);
        set_completion_state(owner.id, "approved").await?;
        assert!(scarlett.finish(owner.id, attempt).await?);

        if with_child {
            assert_eq!(step(flow.id, "owner").await.state, StepState::WaitingForChildren);
            run_step(&scarlett, flow.id, "child").await;
            assert_eq!(states_of(flow.id).await["child"], "completed");
        }

        let owner = step(flow.id, "owner").await;
        assert_eq!(owner.state, StepState::Failed, "with child: {with_child}");
        assert_eq!(
            owner.error.as_deref(),
            Some("Completion rejected: Unknown state `approved`."),
            "with child: {with_child}"
        );
        assert_eq!(status_of(flow.id).await, "failed", "with child: {with_child}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn completes_an_owner_with_and_without_children_when_its_completion_state_is_usable(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for with_child in [false, true] {
        let mut nodes = vec![ok("owner")];
        if with_child {
            nodes.push(ok("child").parent("owner"));
        }
        let flow = scarlett.start(Workflow::new(nodes)).await?;

        run_step(&scarlett, flow.id, "owner").await;
        if with_child {
            run_step(&scarlett, flow.id, "child").await;
            assert_eq!(states_of(flow.id).await["child"], "completed");
        }

        assert_eq!(
            states_of(flow.id).await["owner"],
            "completed",
            "with child: {with_child}"
        );
        assert_eq!(status_of(flow.id).await, "completed", "with child: {with_child}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_result_producing_completion_with_skip_semantics(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = local();

    for state in ["skipped", "failed", "stopped", "cancelled"] {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<Completion>("invalid")
                    .input("state", state)
                    .input("value", "kept"),
                ok("child").parent("invalid"),
                controlled("skip", "skip"),
            ]))
            .await?;

        run_step(&scarlett, flow.id, "invalid").await;
        run_step(&scarlett, flow.id, "skip").await;

        assert_eq!(
            states_of(flow.id).await,
            states([("child", "cancelled"), ("invalid", "failed"), ("skip", "skipped")]),
            "{state}"
        );
        let invalid = step(flow.id, "invalid").await;
        assert!(!invalid.has_result, "{state}");
        assert_eq!(
            invalid.error.as_deref(),
            Some("An acceptable result requires a successful state."),
            "{state}"
        );
        assert!(!step(flow.id, "skip").await.has_result, "{state}");
    }

    let accepted = scarlett
        .start(Workflow::new(vec![
            Node::of::<Completion>("valid")
                .input("state", "completed")
                .input("value", "kept"),
        ]))
        .await?;
    run_step(&scarlett, accepted.id, "valid").await;
    assert_eq!(status_of(accepted.id).await, "completed");
    assert_eq!(step(accepted.id, "valid").await.result, Some(json!("kept")));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_configuration_mistakes_before_admitting_any_workflow(_app: Application) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = engine(|config| {
        config.throttles.insert(
            "broken".to_owned(),
            ThrottlePolicy {
                max_requests: 0,
                per_seconds: 60,
            },
        );
    });

    let error = scarlett.start(Workflow::new(vec![ok("scalar")])).await.unwrap_err();

    assert!(error.is::<InvalidArgument>());
    assert_eq!(
        error.to_string(),
        "scarlett.throttles entries require a non-empty name and positive integer max_requests and per_seconds."
    );
    fake.assert_nothing_pushed();

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn settles_each_descendant_rescue_branch_before_failing_its_parent(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("grandparent"),
            ok("parent").parent("grandparent"),
            controlled("child", "fail").parent("parent"),
            ok("child-rescue").rescues("child"),
            ok("parent-rescue").rescues("parent"),
            ok("grandparent-rescue").rescues("grandparent"),
            ok("after").stage(1),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "grandparent").await;
    run_step(&scarlett, id, "parent").await;
    assert_eq!(
        states_of(id).await,
        states([
            ("after", "pending"),
            ("child", "queued"),
            ("child-rescue", "pending"),
            ("grandparent", "waitingforchildren"),
            ("grandparent-rescue", "pending"),
            ("parent", "waitingforchildren"),
            ("parent-rescue", "pending"),
        ])
    );

    run_step(&scarlett, id, "child").await;
    assert_eq!(
        states_of(id).await,
        states([
            ("after", "pending"),
            ("child", "failed"),
            ("child-rescue", "queued"),
            ("grandparent", "waitingforchildren"),
            ("grandparent-rescue", "pending"),
            ("parent", "waitingforchildren"),
            ("parent-rescue", "pending"),
        ])
    );

    run_step(&scarlett, id, "grandparent-rescue").await;
    run_step(&scarlett, id, "parent-rescue").await;
    run_step(&scarlett, id, "child-rescue").await;
    assert_eq!(
        states_of(id).await,
        states([
            ("after", "pending"),
            ("child", "failed"),
            ("child-rescue", "completed"),
            ("grandparent", "waitingforchildren"),
            ("grandparent-rescue", "pending"),
            ("parent", "failed"),
            ("parent-rescue", "queued"),
        ])
    );
    assert_eq!(status_of(id).await, "running");

    run_step(&scarlett, id, "parent-rescue").await;
    assert_eq!(
        states_of(id).await,
        states([
            ("after", "cancelled"),
            ("child", "failed"),
            ("child-rescue", "completed"),
            ("grandparent", "failed"),
            ("grandparent-rescue", "queued"),
            ("parent", "failed"),
            ("parent-rescue", "completed"),
        ])
    );

    run_step(&scarlett, id, "grandparent-rescue").await;
    assert_eq!(status_of(id).await, "failed");
    assert_eq!(states_of(id).await["after"], "cancelled");

    Ok(())
}

#[test]
fn keeps_the_step_states_a_closed_set_with_fixed_failure_semantics() {
    let names: Vec<&str> = StepState::ALL.iter().map(|state| state.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "pending",
            "queued",
            "running",
            "waitingforchildren",
            "completed",
            "skipped",
            "failed",
            "stopped",
            "cancelled"
        ]
    );

    for state in StepState::ALL {
        assert_eq!(StepState::parse(state.as_str()), Some(*state));
        assert!(!state.as_str().is_empty() && state.as_str().len() <= 255);
        assert!(!(state.satisfies_dependency() && state.activates_recovery()), "{state}");
    }

    for unknown in ["approved", "", "Completed", "caf\u{e9}", &"a".repeat(256)] {
        assert_eq!(StepState::parse(unknown), None, "{unknown}");
    }

    assert!(StepState::Skipped.skips_children());
    assert!(StepState::Skipped.satisfies_dependency());
    assert!(StepState::Completed.satisfies_dependency() && !StepState::Completed.skips_children());
    assert!(StepState::Failed.activates_recovery() && StepState::Stopped.activates_recovery());
    assert!(!StepState::Cancelled.activates_recovery() && !StepState::Cancelled.satisfies_dependency());
}

#[test]
fn allows_only_the_listed_state_transitions() {
    use StepState::{Cancelled, Completed, Failed, Pending, Queued, Running, Skipped, Stopped, WaitingForChildren};

    let allowed = [
        (Pending, Queued),
        (Pending, Skipped),
        (Pending, Cancelled),
        (Queued, Skipped),
        (Queued, Running),
        (Queued, Cancelled),
        (WaitingForChildren, Queued),
        (Running, Queued),
        (Running, WaitingForChildren),
        (Running, Completed),
        (Running, Skipped),
        (Running, Failed),
        (Running, Stopped),
        (Running, Cancelled),
        (WaitingForChildren, Completed),
        (WaitingForChildren, Skipped),
        (WaitingForChildren, Failed),
        (WaitingForChildren, Stopped),
        (WaitingForChildren, Cancelled),
    ];

    for from in StepState::ALL {
        for to in StepState::ALL {
            assert_eq!(
                from.can_transition_to(*to),
                allowed.contains(&(*from, *to)),
                "{from} -> {to}"
            );
        }
    }
}
