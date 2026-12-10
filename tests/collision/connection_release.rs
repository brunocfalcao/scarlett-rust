//! Port of tests/Collision/ConnectionReleaseTest.php. PHP Scarlett drops its one database handle
//! around slow work. Here connections are pooled, so the same promise reads: the engine holds no
//! connection while a step's own code runs. The application under test has a pool of one, and each
//! step phase checks that this one connection is free (see PARITY.md for the PHP-only cases).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{
    Context, ExecutionOptions, Failure, FailureStatus, Inputs, Node, Outcome, Scarlett, ScarlettServiceProvider, Step,
    StepState, ThrottlePolicy, Workflow, WorkflowRecord, async_trait,
};
use serde_json::{Value, json};

use crate::common::*;
use crate::harness;

/// Records, in each phase, whether the pool's only connection is free, then makes a guarded write.
struct ConnectionAware {
    fail: bool,
}

async fn observe(context: &Context, phase: &str) {
    probe::log(
        context.workflow_id,
        "observations",
        json!([phase, harness::connection_is_free().await]),
    );
}

async fn mark(context: &Context, metadata: Value) -> laravel::Result<bool> {
    let workflow_id = context.workflow_id;

    context
        .while_current(move || {
            let metadata = metadata.clone();

            async move {
                db::query!("UPDATE scarlett_workflows SET metadata = {metadata} WHERE id = {workflow_id}")
                    .update()
                    .await?;

                Ok(())
            }
        })
        .await
}

#[async_trait]
impl Step for ConnectionAware {
    const NAME: &'static str = "connection-aware";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            fail: inputs.optional("fail")?.unwrap_or(false),
        })
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        observe(context, "action").await;
        if self.fail {
            return Err(laravel::Error::msg("Action failed."));
        }
        mark(context, json!({ "saved": true })).await?;

        Ok(Outcome::value("saved"))
    }

    async fn verify(&mut self, context: &Context, result: &Value) -> laravel::Result<bool> {
        observe(context, "verify").await;
        let metadata = WorkflowRecord::find(context.workflow_id)
            .await?
            .and_then(|workflow| workflow.metadata);

        Ok(!probe::on(context.workflow_id, "verification_fails")
            && result == &json!("saved")
            && metadata == Some(json!({ "saved": true })))
    }

    async fn on_failure(&mut self, context: &Context, _failure: &Failure) -> laravel::Result<()> {
        observe(context, "failure").await;
        mark(context, json!({ "handled": true })).await?;

        Ok(())
    }
}

fn provider() -> ScarlettServiceProvider {
    harness::provider().step::<ConnectionAware>().configure(|config| {
        config.throttles.insert(
            "one".to_owned(),
            ThrottlePolicy {
                max_requests: 1,
                per_seconds: 60,
            },
        );
    })
}

pub fn create() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", harness::database_url())
        .with_env("DB_MAX_CONNECTIONS", "1")
        .with_providers(|providers| {
            providers.add(provider());
        })
        .create()
}

fn scarlett() -> Scarlett {
    provider().build()
}

async fn connection_workflow(scarlett: &Scarlett, fail: bool) -> laravel::Result<WorkflowRecord> {
    scarlett
        .start(Workflow::new(vec![
            Node::of::<ConnectionAware>("action")
                .input("fail", fail)
                .execution(ExecutionOptions::new().attempts(1)),
            Node::of::<ConnectionAware>("next").stage(1),
        ]))
        .await
}

#[laravel::test(app = crate::connection_release::create)]
async fn returns_the_connection_to_the_pool_without_losing_committed_data(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = connection_workflow(&scarlett, false).await?;

    assert!(harness::connection_is_free().await);
    assert_eq!(status_of(flow.id).await, "running");
    assert!(harness::connection_is_free().await);

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn preserves_nested_transactions_and_their_after_commit_callbacks(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = connection_workflow(&scarlett, false).await?;
    let committed = Arc::new(AtomicBool::new(false));
    let (flag, seen, workflow_id) = (Arc::clone(&committed), Arc::clone(&committed), flow.id);

    db::transaction(async move |_outer| {
        db::after_commit(async move || {
            flag.store(true, Ordering::SeqCst);

            Ok(())
        })
        .await?;
        db::transaction(async move |_inner| {
            let metadata = json!({ "inside": true });
            db::query!("UPDATE scarlett_workflows SET metadata = {metadata} WHERE id = {workflow_id}")
                .update()
                .await?;
            assert!(!harness::connection_is_free().await);

            Ok(())
        })
        .await?;
        assert!(!seen.load(Ordering::SeqCst));
        assert!(!harness::connection_is_free().await);

        Ok(())
    })
    .await?;

    assert!(committed.load(Ordering::SeqCst));
    assert_eq!(workflow(flow.id).await.metadata, Some(json!({ "inside": true })));
    assert!(harness::connection_is_free().await);

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn holds_no_connection_around_actions_and_verification_while_preserving_guarded_writes_and_sequential_progression(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = connection_workflow(&scarlett, false).await?;
    assert_eq!(
        states_of(flow.id).await,
        states([("action", "queued"), ("next", "pending")])
    );

    run_step(&scarlett, flow.id, "action").await;

    assert!(harness::connection_is_free().await);
    assert_eq!(
        probe::entries(flow.id, "observations"),
        vec![json!(["action", true]), json!(["verify", true])]
    );
    assert_eq!(
        states_of(flow.id).await,
        states([("action", "completed"), ("next", "queued")])
    );
    assert_eq!(workflow(flow.id).await.metadata, Some(json!({ "saved": true })));

    run_step(&scarlett, flow.id, "next").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn holds_no_connection_around_durable_failure_handling_without_losing_failure_reasons_or_guarded_writes(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = connection_workflow(&scarlett, true).await?;
    run_step(&scarlett, flow.id, "action").await;

    assert!(harness::connection_is_free().await);
    let failure = failure_of(flow.id, "action").await.unwrap();
    assert_eq!(failure.status, FailureStatus::Queued);
    assert_eq!(step(flow.id, "action").await.error.as_deref(), Some("Action failed."));

    run_failure(&scarlett, flow.id, "action").await;

    assert!(harness::connection_is_free().await);
    assert_eq!(
        probe::entries(flow.id, "observations"),
        vec![json!(["action", true]), json!(["failure", true])]
    );
    assert_eq!(harness::failure(failure.id).await.status, FailureStatus::Completed);
    assert_eq!(workflow(flow.id).await.metadata, Some(json!({ "handled": true })));

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn retains_cancellation_protection_between_input_preparation_and_the_action(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = connection_workflow(&scarlett, false).await?;
    let (id, attempt) = harness::claimed(&scarlett, flow.id, "action").await;
    let context = scarlett.context(flow.id, id, attempt, 0, None);
    assert!(context.is_current().await?);
    assert!(harness::connection_is_free().await);

    scarlett.cancel_workflow(flow.id).await?;

    let written = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&written);
    let accepted = context
        .while_current(move || {
            let flag = Arc::clone(&flag);

            async move {
                flag.store(true, Ordering::SeqCst);

                Ok(())
            }
        })
        .await?;
    assert!(!accepted);
    assert!(!written.load(Ordering::SeqCst));
    assert!(!context.heartbeat().await?);

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn verifies_again_without_repeating_a_completed_action(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = connection_workflow(&scarlett, false).await?;
    probe::set(flow.id, "verification_fails", true);
    run_step(&scarlett, flow.id, "action").await;

    let unverified = step(flow.id, "action").await;
    assert!(unverified.action_completed);
    assert_eq!(unverified.state, StepState::Queued);
    assert_eq!(states_of(flow.id).await["next"], "pending");

    probe::set(flow.id, "verification_fails", false);
    app.travel_to(unverified.available_at.unwrap());
    run_step(&scarlett, flow.id, "action").await;

    assert_eq!(
        probe::entries(flow.id, "observations"),
        vec![
            json!(["action", true]),
            json!(["verify", true]),
            json!(["verify", true])
        ]
    );
    assert_eq!(
        states_of(flow.id).await,
        states([("action", "completed"), ("next", "queued")])
    );

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn preserves_shared_quota_waits_separately_from_bounded_retries(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<RateLimited>("action")
                .input("policy", "one")
                .input("account", unique("release"))
                .input("fail", true)
                .execution(ExecutionOptions::new().attempts(2)),
        ]))
        .await?;
    let id = json!(step(flow.id, "action").await.id.to_string());

    run_step(&scarlett, flow.id, "action").await;
    assert_eq!(step(flow.id, "action").await.failures, 1);
    assert_eq!(probe::entries(flow.id, "rate-calls"), vec![id.clone()]);

    app.travel(5.seconds());
    run_step(&scarlett, flow.id, "action").await;
    assert_eq!(step(flow.id, "action").await.failures, 1);
    assert_eq!(probe::entries(flow.id, "rate-calls"), vec![id.clone()]);

    app.travel(55.seconds());
    run_step(&scarlett, flow.id, "action").await;
    let failed = step(flow.id, "action").await;
    assert_eq!(failed.failures, 2);
    assert_eq!(failed.state, StepState::Failed);
    assert_eq!(probe::entries(flow.id, "rate-calls"), vec![id.clone(), id]);

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn preserves_nested_runtime_backup_results_and_successor_barriers(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<RuntimeParent>("parent").input("depth", 2),
            Node::of::<ConnectionAware>("next").stage(1),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "parent").await;
    let backups = children_of(flow.id, "parent").await;
    assert_eq!(backups.len(), 1);
    let backup = backups[0].key.clone();
    run_step(&scarlett, flow.id, &backup).await;
    let leaves = children_of(flow.id, &backup).await;
    assert_eq!(leaves.len(), 1);
    run_step(&scarlett, flow.id, &leaves[0].key).await;
    assert_eq!(states_of(flow.id).await["next"], "pending");

    run_step(&scarlett, flow.id, &backup).await;
    run_step(&scarlett, flow.id, "parent").await;

    assert_eq!(
        probe::entries(flow.id, "runtime-actions"),
        vec![json!(2), json!(1), json!(0)]
    );
    assert_eq!(
        probe::entries(flow.id, "runtime-verified"),
        vec![
            json!([0, "backup result"]),
            json!([1, "backup result"]),
            json!([2, "backup result"])
        ]
    );
    assert_eq!(states_of(flow.id).await["next"], "queued");

    run_step(&scarlett, flow.id, "next").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::connection_release::create)]
async fn keeps_rollback_and_after_commit_cancellation_intact_inside_a_guarded_write(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = connection_workflow(&scarlett, false).await?;
    let (id, attempt) = harness::claimed(&scarlett, flow.id, "action").await;
    let context = scarlett.context(flow.id, id, attempt, 0, None);
    let committed = Arc::new(AtomicBool::new(false));
    let (flag, workflow_id) = (Arc::clone(&committed), flow.id);

    let refused = context
        .while_current(move || {
            let flag = Arc::clone(&flag);

            async move {
                let metadata = json!({ "must_rollback": true });
                db::query!("UPDATE scarlett_workflows SET metadata = {metadata} WHERE id = {workflow_id}")
                    .update()
                    .await?;
                db::after_commit(async move || {
                    flag.store(true, Ordering::SeqCst);

                    Ok(())
                })
                .await?;
                // Inside the guarded write the engine's transaction holds the pool's connection.
                assert!(!harness::connection_is_free().await);

                Err(laravel::Error::msg("Rollback guarded write."))
            }
        })
        .await
        .unwrap_err();

    assert_eq!(refused.to_string(), "Rollback guarded write.");
    assert_eq!(workflow(flow.id).await.metadata, Some(json!({})));
    assert!(!committed.load(Ordering::SeqCst));
    assert!(context.is_current().await?);
    assert!(context.heartbeat().await?);

    Ok(())
}
