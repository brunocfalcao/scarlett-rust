use std::future::Future;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use laravel::db::sqlx::Connection as _;
use laravel::db::{self, sqlx};
use laravel::str::Uuid;
use laravel::task;
use laravel::testing::prelude::*;
use scarlett::{FailureRecord, Scarlett, ScarlettConfig, clock};
use serde_json::Value;
use tokio::sync::{Mutex, MutexGuard, oneshot};

use crate::common;

pub const DATABASE: &str = "scarlett_rust_collision";

static GATE: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

static DATABASE_URL: LazyLock<String> = LazyLock::new(|| {
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL must point at a PostgreSQL server");
    let base = base.split('?').next().unwrap_or_default().to_owned();
    let (server, _) = base.rsplit_once('/').expect("DATABASE_URL must name a database");
    let admin = format!("{server}/postgres");

    // The database may exist from an earlier run; only a missing server is an error, and the first
    // query reports that.
    let _ = std::thread::spawn(move || {
        if let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() {
            rt.block_on(async move {
                if let Ok(mut conn) = sqlx::PgConnection::connect(&admin).await {
                    let _ = sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {DATABASE}")))
                        .execute(&mut conn)
                        .await;
                }
            });
        }
    })
    .join();

    format!("{server}/{DATABASE}")
});

pub fn database_url() -> &'static str {
    DATABASE_URL.as_str()
}

pub fn provider() -> scarlett::ScarlettServiceProvider {
    common::provider().configure(|config| config.retry.backoff_seconds = vec![0])
}

/// The application every collision test starts from, before its providers are added.
pub fn configure() -> laravel::foundation::ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", DATABASE_URL.as_str())
        .with_env("DB_MAX_CONNECTIONS", "40")
}

pub fn create() -> Application {
    configure()
        .with_providers(|providers| {
            providers.add(provider());
        })
        .create()
}

pub fn scarlett() -> Scarlett {
    provider().build()
}

pub fn engine(change: impl FnOnce(&mut ScarlettConfig)) -> Scarlett {
    provider().configure(change).build()
}

/// Takes the shared database for one test and empties it. Refuses any database but its own.
pub async fn reset(app: &Application) -> MutexGuard<'static, ()> {
    let guard = GATE.lock().await;

    let name = db::query!("SELECT current_database()::text")
        .select_one_as::<String>()
        .await
        .unwrap();
    assert_eq!(
        name.as_deref(),
        Some(DATABASE),
        "Refusing to reset a database outside the Scarlett collision suite."
    );

    app.command("migrate").await.assert_successful();
    // A test that hid the steps table and then failed must not break the tests after it.
    common::ddl("ALTER TABLE IF EXISTS scarlett_steps_hidden RENAME TO scarlett_steps".to_owned()).await;
    common::ddl("DROP TABLE IF EXISTS jobs, failed_jobs, source_records".to_owned()).await;
    common::ddl(
        "TRUNCATE scarlett_history, scarlett_deliveries, scarlett_failures, scarlett_subject_slots, scarlett_throttles, scarlett_step_locks, \
         scarlett_steps, scarlett_workflows"
            .to_owned(),
    )
    .await;
    common::ddl("UPDATE scarlett_control SET cooldown = false".to_owned()).await;
    common::ddl("DROP TABLE IF EXISTS consumer_records".to_owned()).await;

    guard
}

pub async fn create_consumer_records() {
    common::ddl("CREATE TABLE consumer_records (id uuid PRIMARY KEY, writes integer NOT NULL DEFAULT 0)".to_owned())
        .await;
}

pub async fn consumer_record() -> Uuid {
    let id = laravel::str::uuid();
    db::query!("INSERT INTO consumer_records (id, writes) VALUES ({id}, 0)")
        .insert()
        .await
        .unwrap();

    id
}

pub async fn writes(record: Uuid) -> Option<i64> {
    db::query!("SELECT writes::bigint FROM consumer_records WHERE id = {record}")
        .select_one_as::<i64>()
        .await
        .unwrap()
}

pub async fn increment(record: Uuid) -> laravel::Result<()> {
    db::query!("UPDATE consumer_records SET writes = writes + 1 WHERE id = {record}")
        .update()
        .await?;

    Ok(())
}

/// The row every racing operation must queue behind.
pub enum Lock {
    Workflow(Uuid),
    Control,
    Slot(String),
    Throttle(String),
    Named(String),
}

impl Lock {
    async fn take(&self) -> laravel::Result<()> {
        let locked = match self {
            Self::Workflow(id) => {
                db::query!("SELECT 1 FROM scarlett_workflows WHERE id = {id} FOR UPDATE")
                    .select_as::<i32>()
                    .await?
            }
            Self::Control => {
                db::query!("SELECT 1 FROM scarlett_control WHERE id = 'admission' FOR UPDATE")
                    .select_as::<i32>()
                    .await?
            }
            Self::Slot(id) => {
                db::query!("SELECT 1 FROM scarlett_subject_slots WHERE id = {id} FOR UPDATE")
                    .select_as::<i32>()
                    .await?
            }
            Self::Throttle(id) => {
                db::query!("SELECT 1 FROM scarlett_throttles WHERE id = {id} FOR UPDATE")
                    .select_as::<i32>()
                    .await?
            }
            Self::Named(name) => {
                db::query!("SELECT 1 FROM scarlett_step_locks WHERE name = {name} FOR UPDATE")
                    .select_as::<i32>()
                    .await?
            }
        };

        if locked.len() == 1 {
            Ok(())
        } else {
            Err(laravel::Error::msg("The row to race on does not exist."))
        }
    }
}

pub type Operation<T> = BoxFuture<'static, laravel::Result<T>>;

pub fn operation<T>(work: impl Future<Output = laravel::Result<T>> + Send + 'static) -> Operation<T> {
    Box::pin(work)
}

/// Connections of this database that wait on a lock right now.
pub async fn waiting() -> i64 {
    db::query!("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'")
        .select_one_as::<i64>()
        .await
        .unwrap()
        .unwrap_or(0)
}

pub async fn until_waiting(expected: i64) -> laravel::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);

    while waiting().await < expected {
        if Instant::now() > deadline {
            return Err(laravel::Error::msg("Required concurrent overlap was not observed."));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    Ok(())
}

/// Starts every operation on its own connection while another connection holds `lock`, waits until
/// all of them queue behind it, then lets them go at once. Results come back in operation order.
pub async fn race<T: Send + 'static>(lock: Lock, operations: Vec<Operation<T>>) -> laravel::Result<Vec<T>> {
    let expected = i64::try_from(operations.len()).unwrap_or(i64::MAX);
    let (locked_tx, locked_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();

    let holder = task::spawn(async move {
        db::transaction(async move |_tx| {
            lock.take().await?;
            let _ = locked_tx.send(());
            let _ = release_rx.await;

            Ok(())
        })
        .await
    });

    if locked_rx.await.is_err() {
        holder.await??;

        return Err(laravel::Error::msg("The lock holder ended before taking its lock."));
    }

    let workers: Vec<_> = operations.into_iter().map(task::spawn).collect();
    let overlap = until_waiting(expected).await;

    let _ = release_tx.send(());
    holder.await??;
    overlap?;

    let mut results = Vec::with_capacity(workers.len());
    for worker in workers {
        results.push(worker.await??);
    }

    Ok(results)
}

/// Runs `work` only once another connection already waits on a lock, so that one goes first.
pub fn after_first_waiter<T: Send + 'static>(work: Operation<T>) -> Operation<T> {
    Box::pin(async move {
        until_waiting(1).await?;

        work.await
    })
}

const ROLLED_BACK: &str = "The outer transaction is rolled back on purpose.";

/// A consumer transaction that began before another connection committed: `first` and `rest` run
/// inside one transaction, `concurrent` commits on another connection between them.
pub async fn outer_transaction<T: Send + 'static>(
    first: Operation<()>,
    concurrent: Operation<()>,
    rest: Operation<T>,
    commit: bool,
) -> laravel::Result<T> {
    let (read_tx, read_rx) = oneshot::channel::<()>();
    let (go_tx, go_rx) = oneshot::channel::<()>();
    let slot = Arc::new(std::sync::Mutex::new(None));
    let kept = Arc::clone(&slot);

    let outer = task::spawn(async move {
        let outcome: laravel::Result<()> = db::transaction(async move |_tx| {
            first.await?;
            let _ = read_tx.send(());
            if go_rx.await.is_err() {
                return Err(laravel::Error::msg("The concurrent commit failed."));
            }

            let value = rest.await?;
            *kept.lock().unwrap() = Some(value);

            if commit {
                Ok(())
            } else {
                Err(laravel::Error::msg(ROLLED_BACK))
            }
        })
        .await;

        match outcome {
            Err(error) if !commit && error.to_string() == ROLLED_BACK => Ok(()),
            other => other,
        }
    });

    if read_rx.await.is_err() {
        outer.await??;

        return Err(laravel::Error::msg(
            "The outer transaction ended before its first read.",
        ));
    }

    let committed = concurrent.await;
    if committed.is_ok() {
        let _ = go_tx.send(());
    } else {
        drop(go_tx);
    }

    let finished = outer.await?;
    committed?;
    finished?;

    slot.lock()
        .unwrap()
        .take()
        .ok_or_else(|| laravel::Error::msg("The outer transaction produced no value."))
}

/// Claims the step's current attempt and returns the step and attempt identifiers.
pub async fn claimed(scarlett: &Scarlett, workflow: Uuid, key: &str) -> (Uuid, Uuid) {
    let step = common::step(workflow, key).await;
    let attempt = step.attempt.expect("the step has no attempt to claim");
    assert!(
        scarlett.claim(step.id, attempt).await.unwrap().is_some(),
        "{key} could not be claimed"
    );

    (step.id, attempt)
}

/// Claims the step and saves its action result, leaving only the finish to race.
pub async fn saved(scarlett: &Scarlett, workflow: Uuid, key: &str, result: Value) -> (Uuid, Uuid) {
    let (id, attempt) = claimed(scarlett, workflow, key).await;
    assert!(
        scarlett.save_action(id, attempt, result).await.unwrap(),
        "{key} could not save its action"
    );

    (id, attempt)
}

pub fn finish(scarlett: &Scarlett, (id, attempt): (Uuid, Uuid)) -> Operation<bool> {
    let scarlett = scarlett.clone();

    operation(async move { scarlett.finish(id, attempt).await })
}

/// Runs the step to its failure and returns the hook that failure registered.
pub async fn failed_hook(scarlett: &Scarlett, workflow: Uuid, key: &str) -> FailureRecord {
    common::run_step(scarlett, workflow, key).await;

    common::failure_of(workflow, key)
        .await
        .expect("the failed step registered no failure hook")
}

pub async fn failure(id: Uuid) -> FailureRecord {
    FailureRecord::find(id)
        .await
        .unwrap()
        .expect("the failure hook is gone")
}

pub async fn expire_failure_lease(id: Uuid) {
    let past = clock::after(clock::now(), -1);
    db::query!("UPDATE scarlett_failures SET lease_until = {past} WHERE id = {id}")
        .update()
        .await
        .unwrap();
}

pub async fn history_count(step_id: Uuid, to_state: &str) -> i64 {
    db::query!("SELECT count(*) FROM scarlett_history WHERE step_id = {step_id} AND to_state = {to_state}")
        .select_one_as::<i64>()
        .await
        .unwrap()
        .unwrap_or(0)
}

pub async fn delivery_count(step_id: Uuid) -> i64 {
    db::query!("SELECT count(*) FROM scarlett_deliveries WHERE step_id = {step_id}")
        .select_one_as::<i64>()
        .await
        .unwrap()
        .unwrap_or(0)
}

pub async fn workflow_exists(id: Uuid) -> bool {
    scarlett::WorkflowRecord::find(id).await.unwrap().is_some()
}

/// The application's own queue tables, as the framework's jobs migration creates them.
pub async fn create_job_tables() {
    common::ddl(
        "CREATE TABLE jobs (id bigserial PRIMARY KEY, queue varchar(255) NOT NULL, payload text NOT NULL, \
         attempts integer NOT NULL DEFAULT 0, reserved_at timestamp(6), available_at timestamp(6) NOT NULL, \
         created_at timestamp(6) NOT NULL)"
            .to_owned(),
    )
    .await;
    common::ddl(
        "CREATE TABLE failed_jobs (id bigserial PRIMARY KEY, job_id varchar(36) NOT NULL UNIQUE, connection varchar(255) NOT NULL, \
         queue varchar(255) NOT NULL, payload text NOT NULL, error text NOT NULL, failed_at timestamp(6) NOT NULL)"
            .to_owned(),
    )
    .await;
}

/// Whether a database connection can be taken right now by work that is outside any transaction.
pub async fn connection_is_free() -> bool {
    let probe = async {
        db::default_connection()?
            .outside_transaction()
            .query(db::sqlx::AssertSqlSafe("SELECT 1".to_owned()))
            .select_as::<i32>()
            .await
    };

    matches!(tokio::time::timeout(Duration::from_secs(1), probe).await, Ok(Ok(_)))
}
