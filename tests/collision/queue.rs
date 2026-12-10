//! Port of tests/Collision/QueueTest.php: steps travel through the real database queue and a real
//! queue worker instead of being run by the test.

use std::time::Duration;

use laravel::db;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    Context, Decision, ExecutionOptions, Failure, FailureStatus, Inputs, Node, Outcome, Parameter, Scarlett,
    ScarlettServiceProvider, Step, StepState, Workflow, async_trait, clock,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::common::*;
use crate::harness;

#[derive(Deserialize)]
struct Amount {
    minor_units: i64,
}

/// Takes a structured amount from an earlier step and a whole-number multiplier.
struct Typed {
    amount: Amount,
    multiplier: i64,
}

#[async_trait]
impl Step for Typed {
    const NAME: &'static str = "typed";

    fn parameters() -> Option<Vec<Parameter>> {
        Some(vec![Parameter::required("amount"), Parameter::optional("multiplier")])
    }

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            amount: inputs.get("amount")?,
            multiplier: inputs.optional("multiplier")?.unwrap_or(1),
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(
            json!({ "minor_units": self.amount.minor_units * self.multiplier }),
        ))
    }
}

/// Keeps a real queue worker busy for a caller-selected number of seconds.
struct Slow(u64);

#[async_trait]
impl Step for Slow {
    const NAME: &'static str = "slow";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(inputs.get("seconds")?))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        tokio::time::sleep(Duration::from_secs(self.0)).await;

        Ok(Outcome::none())
    }
}

/// Waits in either the action or the failure hook long enough to outlast the worker timeout.
pub(crate) struct SlowFailureAware {
    name: String,
    mode: String,
}

#[async_trait]
impl Step for SlowFailureAware {
    const NAME: &'static str = "slow-failure-aware";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            name: inputs.get("name")?,
            mode: inputs.get("mode")?,
        })
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok((self.mode == "slow-hook").then(|| Decision::fail().reason("Hook timeout scenario.")))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        tokio::time::sleep(Duration::from_secs(3)).await;

        Ok(Outcome::none())
    }

    async fn on_failure(&mut self, context: &Context, failure: &Failure) -> laravel::Result<()> {
        if self.mode == "slow-hook" {
            tokio::time::sleep(Duration::from_secs(3)).await;
        }

        record_failure(context, failure, self.name.clone(), false).await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Status {
    Pending,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "i64", into = "i64")]
pub(crate) enum Priority {
    Low,
    High,
}

impl TryFrom<i64> for Priority {
    type Error = String;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Low),
            3 => Ok(Self::High),
            other => Err(format!("{other} is not a priority")),
        }
    }
}

impl From<Priority> for i64 {
    fn from(priority: Priority) -> Self {
        match priority {
            Priority::Low => 1,
            Priority::High => 3,
        }
    }
}

/// Accepts a text-backed and a number-backed enum and returns them together.
pub(crate) struct Enums {
    status: Status,
    priority: Priority,
}

#[async_trait]
impl Step for Enums {
    const NAME: &'static str = "enums";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            status: inputs.get("status")?,
            priority: inputs.get("priority")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(
            json!({ "status": self.status, "priority": self.priority }),
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct RecordReference {
    model: String,
    id: i64,
}

/// Loads the referenced source record and returns a reference to the live row.
struct RecordEcho(RecordReference);

#[async_trait]
impl Step for RecordEcho {
    const NAME: &'static str = "record-echo";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(inputs.get("record")?))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        let id = self.0.id;
        let found = db::query!("SELECT id FROM source_records WHERE id = {id}")
            .select_as::<i64>()
            .await?;
        let id = found
            .into_iter()
            .next()
            .ok_or_else(|| laravel::Error::msg("The source record is gone."))?;

        Ok(Outcome::Value(json!(RecordReference {
            model: self.0.model.clone(),
            id
        })))
    }
}

pub(crate) fn provider() -> ScarlettServiceProvider {
    harness::provider()
        .step::<Typed>()
        .step::<Slow>()
        .step::<SlowFailureAware>()
        .step::<Enums>()
        .step::<RecordEcho>()
}

pub fn create() -> Application {
    harness::configure()
        .with_env("QUEUE_CONNECTION", "database")
        .with_providers(|providers| {
            providers.add(provider());
        })
        .create()
}

fn scarlett() -> Scarlett {
    provider().build()
}

/// One pass of an independent queue worker over the Scarlett queue.
async fn work(app: &Application, max_jobs: Option<u32>) {
    let mut arguments = vec![
        "queue:work".to_owned(),
        "database".to_owned(),
        "--queue=scarlett".to_owned(),
        "--stop-when-empty".to_owned(),
        "--sleep=0".to_owned(),
    ];
    if let Some(max_jobs) = max_jobs {
        arguments.push(format!("--max-jobs={max_jobs}"));
    }

    app.command_args(arguments).await.assert_successful();
}

#[derive(Debug)]
struct QueuedJob {
    id: i64,
    payload: String,
    attempts: i32,
    available_at: Timestamp,
}

async fn jobs() -> Vec<QueuedJob> {
    db::query!("SELECT id, payload, attempts, available_at FROM jobs WHERE queue = 'scarlett' ORDER BY id")
        .select_as::<(i64, String, i32, Timestamp)>()
        .await
        .unwrap()
        .into_iter()
        .map(|(id, payload, attempts, available_at)| QueuedJob {
            id,
            payload,
            attempts,
            available_at,
        })
        .collect()
}

async fn sole_job() -> QueuedJob {
    let mut queued = jobs().await;
    assert_eq!(queued.len(), 1, "{queued:?}");

    queued.remove(0)
}

fn seconds_apart(left: Timestamp, right: Timestamp) -> i64 {
    (left.as_second() - right.as_second()).abs()
}

async fn make_due(step_id: laravel::str::Uuid, job_id: i64) {
    let past = clock::after(clock::now(), -1);
    db::query!("UPDATE scarlett_steps SET not_before = {past}, available_at = {past} WHERE id = {step_id}")
        .update()
        .await
        .unwrap();
    db::query!("UPDATE jobs SET available_at = {past} WHERE id = {job_id}")
        .update()
        .await
        .unwrap();
}

#[laravel::test(app = crate::queue::create)]
async fn round_trips_a_structured_result_through_a_real_database_queue_and_independent_worker(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("source").input("value", json!({ "minor_units": 123 })),
            Node::of::<Typed>("typed")
                .stage(1)
                .input_from("amount", "source")
                .input("multiplier", 2),
        ]))
        .await?;
    assert_eq!(
        states_of(flow.id).await,
        states([("source", "queued"), ("typed", "pending")])
    );
    let payload = sole_job().await.payload;
    assert!(
        !payload.contains("minor_units") && !payload.contains("typed"),
        "{payload}"
    );

    work(&app, None).await;

    assert_eq!(
        states_of(flow.id).await,
        states([("source", "completed"), ("typed", "completed")])
    );
    assert_eq!(step(flow.id, "typed").await.result, Some(json!({ "minor_units": 246 })));

    Ok(())
}

#[laravel::test(app = crate::queue::create)]
async fn keeps_delayed_jobs_in_the_real_queue_until_due_and_preserves_primitive_timeout_routing(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("delayed")
                .input("value", "due-result")
                .not_before(clock::after(clock::now(), 3600))
                .execution(ExecutionOptions::new().worker_timeout(900).lease_seconds(1000)),
        ]))
        .await?;
    let delayed = step(flow.id, "delayed").await;
    let job = sole_job().await;
    let payload: Value = serde_json::from_str(&job.payload)?;
    assert!(job.payload.contains("\"timeout\":900"), "{payload}");
    assert!(
        seconds_apart(job.available_at, delayed.not_before.unwrap()) <= 1,
        "{job:?}"
    );

    work(&app, None).await;
    assert_eq!(states_of(flow.id).await, states([("delayed", "queued")]));
    assert_eq!(sole_job().await.attempts, 0);

    make_due(delayed.id, job.id).await;
    work(&app, None).await;

    assert_eq!(states_of(flow.id).await, states([("delayed", "completed")]));
    assert_eq!(step(flow.id, "delayed").await.result, Some(json!("due-result")));
    assert!(jobs().await.is_empty());

    Ok(())
}

#[laravel::test(app = crate::queue::create)]
async fn releases_an_early_delivery_and_executes_its_later_transport_attempt_without_recovery(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("early")
                .input("value", "once-due")
                .not_before(clock::after(clock::now(), 60)),
        ]))
        .await?;
    let early = step(flow.id, "early").await;
    let past = clock::after(clock::now(), -1);
    db::query!("UPDATE jobs SET available_at = {past} WHERE queue = 'scarlett'")
        .update()
        .await?;

    work(&app, None).await;

    assert_eq!(states_of(flow.id).await, states([("early", "queued")]));
    let released = sole_job().await;
    assert_eq!(released.attempts, 1);
    assert!(
        seconds_apart(released.available_at, early.available_at.unwrap()) <= 1,
        "{released:?}"
    );

    make_due(early.id, released.id).await;
    work(&app, None).await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step(flow.id, "early").await.failures, 0);

    Ok(())
}

#[laravel::test(app = crate::queue::create)]
async fn fails_unexpected_transport_errors_and_retains_recoverable_engine_intent(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("recoverable").input("value", "after-transport-failure"),
        ]))
        .await?;
    let recoverable = step(flow.id, "recoverable").await;
    let id = recoverable.id;
    assert_eq!(sole_job().await.attempts, 0);

    // The worker cannot read the step: its lookup fails as an unexpected transport error.
    ddl("ALTER TABLE scarlett_steps RENAME TO scarlett_steps_hidden".to_owned()).await;
    let exit = app
        .command_args([
            "queue:work",
            "database",
            "--queue=scarlett",
            "--stop-when-empty",
            "--sleep=0",
            "--max-jobs=1",
        ])
        .await;
    ddl("ALTER TABLE scarlett_steps_hidden RENAME TO scarlett_steps".to_owned()).await;
    exit.assert_successful();

    assert!(jobs().await.iter().all(|job| !job.payload.contains(&id.to_string())));
    let failed = db::query!("SELECT count(*) FROM failed_jobs")
        .select_one_as::<i64>()
        .await?;
    assert_eq!(failed, Some(1));
    assert_eq!(states_of(flow.id).await, states([("recoverable", "queued")]));
    assert_eq!(step(flow.id, "recoverable").await.failures, 0);

    let stale = clock::after(clock::now(), -scarlett.config().delivery_retry_seconds);
    db::query!("UPDATE scarlett_deliveries SET sent_at = {stale}, available_at = {stale} WHERE step_id = {id}")
        .update()
        .await?;
    scarlett.resume(Some(flow.id)).await?;
    work(&app, None).await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        step(flow.id, "recoverable").await.result,
        Some(json!("after-transport-failure"))
    );

    Ok(())
}

#[laravel::test(app = crate::queue::create)]
async fn cuts_off_timed_out_transport_work_and_leaves_the_attempt_to_recovery(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Slow>("timeout")
                .input("seconds", 3)
                .execution(ExecutionOptions::new().worker_timeout(1).lease_seconds(5)),
        ]))
        .await?;
    let id = step(flow.id, "timeout").await.id;
    assert_eq!(states_of(flow.id).await, states([("timeout", "queued")]));

    let started = std::time::Instant::now();
    work(&app, Some(1)).await;

    assert!(
        started.elapsed() < Duration::from_millis(2500),
        "{:?}",
        started.elapsed()
    );
    assert!(jobs().await.iter().all(|job| !job.payload.contains(&id.to_string())));
    let timed_out = step(flow.id, "timeout").await;
    assert_eq!(timed_out.state, StepState::Running);
    assert!(!timed_out.action_completed);

    Ok(())
}

#[laravel::test(app = crate::queue::create)]
async fn delivers_terminal_failure_hooks_through_an_independent_database_queue_worker(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("action")
                .input("name", "action")
                .input("mode", "fail"),
        ]))
        .await?;
    assert!(workflow(flow.id).await.failures().await?.is_empty());

    work(&app, None).await;

    let settled = workflow(flow.id).await;
    assert_eq!(settled.status, "failed");
    let failures = settled.failures().await?;
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].status, FailureStatus::Completed);
    assert_eq!(
        settled.metadata.unwrap()["failures"][0]["reason"],
        json!("A useful failure reason.")
    );

    Ok(())
}

async fn recovers_terminal_failure_effects_after_real_action_or_handler_worker_timeouts(
    app: &Application,
    mode: &str,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<SlowFailureAware>("timeout")
                .input("name", "timeout")
                .input("mode", mode)
                .execution(ExecutionOptions::new().worker_timeout(1).lease_seconds(5).attempts(1)),
        ]))
        .await?;

    work(app, None).await;

    if mode == "slow-hook" {
        let failure = failure_of(flow.id, "timeout").await.unwrap();
        assert_eq!(failure.status, FailureStatus::Running, "{:?}", failure.error);
        harness::expire_failure_lease(failure.id).await;
        scarlett.resume(Some(flow.id)).await?;

        let abandoned = harness::failure(failure.id).await;
        assert_eq!(abandoned.status, FailureStatus::Failed);
        assert_eq!(abandoned.error.as_deref(), Some("Failure execution lease expired."));
    } else {
        let timed_out = step(flow.id, "timeout").await;
        assert_eq!(timed_out.state, StepState::Running, "{:?}", timed_out.error);
        expire_lease(timed_out.id).await;
        scarlett.resume(Some(flow.id)).await?;
        work(app, None).await;

        let settled = workflow(flow.id).await;
        let failures = settled.failures().await?;
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].status, FailureStatus::Completed);
        assert_eq!(settled.metadata.unwrap()["failures"][0]["cause"], json!("attempt_lost"));
    }
    assert_eq!(status_of(flow.id).await, "failed");

    Ok(())
}

cases!(crate::queue::create => recovers_terminal_failure_effects_after_real_action_or_handler_worker_timeouts:
    recovers_terminal_failure_effects_after_a_real_action_worker_timeout("slow-action"),
    recovers_terminal_failure_effects_after_a_real_handler_worker_timeout("slow-hook"),
);

#[laravel::test(app = crate::queue::create)]
async fn executes_nested_runtime_backups_and_parent_verification_through_an_independent_queue_worker(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<RuntimeParent>("parent").input("depth", 3),
            Node::of::<Echo>("after").stage(1).input_from("value", "parent"),
        ]))
        .await?;
    assert_eq!(
        states_of(flow.id).await,
        states([("after", "pending"), ("parent", "queued")])
    );

    work(&app, None).await;

    assert_eq!(status_of(flow.id).await, "completed");
    let all = states_of(flow.id).await;
    assert_eq!(all.len(), 5);
    assert!(all.values().all(|state| state == "completed"), "{all:?}");
    assert_eq!(step(flow.id, "after").await.result, Some(json!("backup result")));

    Ok(())
}

#[laravel::test(app = crate::queue::create)]
async fn round_trips_enum_and_record_reference_payloads_through_an_independent_queue_worker(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    harness::create_job_tables().await;
    let scarlett = scarlett();
    ddl("CREATE TABLE source_records (id bigserial PRIMARY KEY, name varchar(255) NOT NULL)".to_owned()).await;
    let record = db::query!("INSERT INTO source_records (name) VALUES ('queued-record') RETURNING id")
        .select_one_as::<i64>()
        .await?
        .unwrap();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Enums>("enums")
                .input("status", json!(Status::Pending))
                .input("priority", json!(Priority::High)),
            Node::of::<RecordEcho>("model")
                .stage(1)
                .input("record", json!({ "model": "source_record", "id": record })),
        ]))
        .await?;

    work(&app, None).await;

    assert_eq!(status_of(flow.id).await, "completed");
    let enums = step(flow.id, "enums").await.result.unwrap();
    assert_eq!(enums, json!({ "status": "pending", "priority": 3 }));
    assert_eq!(
        serde_json::from_value::<Status>(enums["status"].clone())?,
        Status::Pending
    );
    assert_eq!(
        serde_json::from_value::<Priority>(enums["priority"].clone())?,
        Priority::High
    );
    assert_ne!(Status::Pending, Status::Done);
    assert_ne!(Priority::High, Priority::Low);

    let reference: RecordReference = serde_json::from_value(step(flow.id, "model").await.result.unwrap())?;
    assert_eq!(
        reference,
        RecordReference {
            model: "source_record".to_owned(),
            id: record
        }
    );
    let id = reference.id;
    let name = db::query!("SELECT name FROM source_records WHERE id = {id}")
        .select_one_as::<String>()
        .await?;
    assert_eq!(name.as_deref(), Some("queued-record"));

    Ok(())
}
