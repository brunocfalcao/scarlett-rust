//! Port of scarlett.test tests/Integration/StressSoakE2ETest.php. The PHP soak runs on MySQL; this
//! one runs on a PostgreSQL database of its own, with four real queue workers reading from Redis.

use std::path::Path;
use std::time::{Duration, Instant};

use laravel::db;
use laravel::process::{Process, RunningProcess};
use laravel::redis;
use laravel::testing::prelude::*;
use scarlett::{ExecutionOptions, Node, Scarlett, ScarlettConfig, StepState, SubjectSlot, Workflow};

use crate::app::fixtures::{Cascade, Concurrent, Parity, ParityJoin, RetryAndVerify, SimpleValue, log_lines};
use crate::app::{self, LabConfig};
use crate::common::{status_of, step, workflow};
use crate::soak_environment::{self, RedisServer};
use crate::support::{self, Isolated};

#[laravel::test(app = crate::support::stress)]
async fn completes_a_high_fan_out_multi_worker_scarlett_stress_run_across_4_parallel_queue_workers(
    _app: Application,
) -> laravel::Result<()> {
    let prefix = format!("{}_", support::unique("scarlett_rust_stress_"));

    let result = Process::new([
        support::HOST_BINARY.to_string_lossy().into_owned(),
        "scarlett:stress".to_owned(),
        "--workflows=12".to_owned(),
        "--width=3".to_owned(),
        "--depth=2".to_owned(),
        "--workers=4".to_owned(),
        "--timeout=60".to_owned(),
    ])
    .env("DATABASE_URL", support::host_url())
    .env("SCARLETT_STRESS_DATABASE_PREFIX", prefix.as_str())
    .timeout(70.seconds())
    .run()
    .await?;

    assert_eq!(
        result.exit_code(),
        Some(0),
        "{}{}",
        result.error_output(),
        result.output()
    );
    let output = result.output().into_owned();
    let line = output
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .expect("the run must print its report");
    let report: serde_json::Value = serde_json::from_str(line.trim())?;
    assert_eq!(report["workflows"], json!(12));
    assert_eq!(report["steps"], json!(156));
    assert_eq!(report["completed"], json!(12));
    assert_eq!(report["failed_jobs"], json!(0));
    assert_eq!(support::databases_like(&prefix), 0);

    Ok(())
}

/// The Redis server of the soak. Database 14 keeps it away from data a developer may have in the
/// default database, unless the soak variables name another one.
fn redis_server() -> RedisServer {
    soak_environment::redis(&|name| {
        std::env::var(name)
            .ok()
            .or_else(|| (name == "SCARLETT_TEST_REDIS_DATABASE").then(|| "14".to_owned()))
    })
    .expect("the soak variables must describe a Redis server")
}

fn redis_environment(server: &RedisServer) -> Vec<(&'static str, String)> {
    let credentials = match (&server.username, &server.password) {
        (Some(username), Some(password)) => format!("{username}:{password}@"),
        (None, Some(password)) => format!(":{password}@"),
        _ => String::new(),
    };

    vec![
        (
            "REDIS_URL",
            format!("redis://{credentials}{}:{}", server.host, server.port),
        ),
        ("REDIS_DB", server.database.to_string()),
    ]
}

/// Builds the PostgreSQL server URL from `SCARLETT_TEST_POSTGRES_*` overrides when any are set,
/// or falls back to the suite's `DATABASE_URL` server.
fn soak_database_url(name: &str) -> String {
    let overrides = [
        "SCARLETT_TEST_POSTGRES_HOST",
        "SCARLETT_TEST_POSTGRES_PORT",
        "SCARLETT_TEST_POSTGRES_USERNAME",
        "SCARLETT_TEST_POSTGRES_PASSWORD",
    ];
    if overrides
        .iter()
        .any(|key| std::env::var(key).ok().is_some_and(|v| !v.is_empty()))
    {
        let server = soak_environment::database(&|key| std::env::var(key).ok())
            .expect("the soak variables must describe a PostgreSQL server");
        let auth = if server.password.is_empty() {
            server.username
        } else {
            format!("{}:{}", server.username, server.password)
        };
        let base = format!("postgres://{auth}@{}:{}", server.host, server.port);
        let db_name = name.to_owned();
        let admin_url = format!("{base}/postgres");
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                use laravel::db::sqlx::{self, Connection as _};
                let mut conn = sqlx::PgConnection::connect(&admin_url).await.expect("connect soak PG");
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db_name}")))
                    .execute(&mut conn)
                    .await;
            });
        })
        .join()
        .unwrap();

        format!("{base}/{name}")
    } else {
        support::create_database(name)
    }
}

fn soak() -> Application {
    let url = soak_database_url(&support::unique("scarlett_rust_host_"));
    let engine = ScarlettConfig {
        queue: support::unique("host-stress-"),
        ..ScarlettConfig::default()
    };
    let mut builder = app::configure(LabConfig::default(), engine)
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", url.as_str())
        .with_env("QUEUE_CONNECTION", "redis")
        .with_env("DB_MAX_CONNECTIONS", "5");
    for (name, value) in redis_environment(&redis_server()) {
        builder = builder.with_env(name, value.as_str());
    }

    builder.create()
}

fn redis_worker(isolated: &Isolated, queue: &str) -> laravel::Result<RunningProcess> {
    let selected = format!("--queue={queue}");
    let mut worker = isolated
        .worker(&["queue:work", "redis", &selected, "--sleep=1", "--max-time=35"])
        .env("QUEUE_CONNECTION", "redis")
        .env("SCARLETT_QUEUE_CONNECTION", "redis")
        .env("SCARLETT_QUEUE", queue);
    for (name, value) in redis_environment(&redis_server()) {
        worker = worker.env(name, value);
    }

    worker.forever().start()
}

fn all_running(workers: &[RunningProcess]) -> laravel::Result<()> {
    if workers.iter().all(RunningProcess::running) {
        return Ok(());
    }

    Err(laravel::Error::msg(
        "Worker exited before the concurrency scenario finished.",
    ))
}

/// The process ids of the workers inside the barrier of `wave`.
fn arrivals(barrier: &str, wave: i64) -> laravel::Result<Vec<u32>> {
    let prefix = format!("{wave}-");
    let mut pids = Vec::new();
    for entry in std::fs::read_dir(barrier)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if let Some(rest) = name.strip_prefix(&prefix) {
            pids.push(
                rest.split('-')
                    .next()
                    .and_then(|pid| pid.parse().ok())
                    .expect("a barrier file must carry a process id"),
            );
        }
    }
    pids.sort_unstable();

    Ok(pids)
}

async fn scenario(
    isolated: &Isolated,
    queue: &str,
    retry_log: &str,
    cascade_log: &str,
    barrier: &str,
) -> laravel::Result<()> {
    let scarlett = Scarlett::resolve().await?;
    let database = db::query!("SELECT current_database()::text")
        .select_one_as::<String>()
        .await?;
    assert_eq!(database.as_deref(), Some(isolated.name.as_str()));

    let retry_flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<RetryAndVerify>("verify-step")
                .queue(queue)
                .input("logPath", retry_log)
                .execution(
                    ExecutionOptions::new()
                        .attempts(2)
                        .backoff_seconds(vec![0])
                        .verification_attempts(2)
                        .verification_backoff_seconds(vec![0]),
                ),
        ]))
        .await?;

    let value = |key: &str, value: serde_json::Value| {
        Node::of::<Parity>(key)
            .queue(queue)
            .input("name", key)
            .input("mode", "value")
            .input("value", value)
    };
    let falsy_flow = scarlett
        .start(Workflow::new(vec![
            value("zero", json!(0)),
            value("false-flag", json!(false)),
            value("empty-str", json!("")),
            value("empty-arr", json!([])),
            Node::of::<ParityJoin>("join")
                .stage(1)
                .queue(queue)
                .input_from("zero", "zero")
                .input_from("flag", "false-flag")
                .input_from("emptyString", "empty-str")
                .input_from("emptyArray", "empty-arr"),
        ]))
        .await?;

    let cascade = |key: &str, mode: &str| {
        Node::of::<Cascade>(key)
            .queue(queue)
            .input("name", key)
            .input("mode", mode)
            .input("logPath", cascade_log)
    };
    let cascade_flow = scarlett
        .start(Workflow::new(vec![
            cascade("parent", "ok"),
            cascade("child", "fail")
                .parent("parent")
                .execution(ExecutionOptions::new().attempts(1)),
            cascade("childRescue", "ok").rescues("child"),
            cascade("parentRescue", "ok").rescues("parent"),
            cascade("after", "ok").stage(1),
        ]))
        .await?;

    let mut slotted_final_ids = Vec::new();
    for index in 0..3 {
        let slot = SubjectSlot::new("quote", format!("q-{index}"), "live")?;
        let old = Workflow::new(vec![
            Node::of::<SimpleValue>("old").queue(queue).input("value", "superseded"),
        ]);
        scarlett
            .replace(slot.clone(), async move |_previous| Ok(Some(old)))
            .await?;
        let new = Workflow::new(vec![
            Node::of::<Parity>("new")
                .queue(queue)
                .input("name", format!("s-{index}"))
                .input("mode", "spawn-child")
                .input("value", format!("slot-{index}")),
            Node::of::<SimpleValue>("done")
                .stage(1)
                .queue(queue)
                .input_from("value", "new"),
        ]);
        let replacement = scarlett.replace(slot, async move |_previous| Ok(Some(new))).await?;
        slotted_final_ids.push(replacement.expect("the slot must take the new workflow").id);
    }

    scarlett.cooldown().await?;
    let held = scarlett
        .start(Workflow::new(vec![
            Node::of::<SimpleValue>("held").queue(queue).input("value", "released"),
        ]))
        .await?;
    assert_eq!(held.status, "held");
    scarlett.reopen().await?;

    let mut probe_nodes = Vec::new();
    for wave in 1..=2_i64 {
        for participant in 0..4 {
            probe_nodes.push(
                Node::of::<Concurrent>(format!("wave-{wave}-{participant}"))
                    .stage(wave - 1)
                    .queue(queue)
                    .input("barrier", barrier)
                    .input("wave", wave),
            );
        }
    }
    let probe = scarlett.start(Workflow::new(probe_nodes)).await?;

    let workers = (0..4)
        .map(|_| redis_worker(isolated, queue))
        .collect::<laravel::Result<Vec<_>>>()?;
    let mut worker_pids: Vec<u32> = workers
        .iter()
        .map(|worker| worker.id().expect("a worker must have a process id"))
        .collect();
    worker_pids.sort_unstable();

    for wave in 1..=2_i64 {
        let deadline = Instant::now() + Duration::from_secs(8);
        let mut arrived = arrivals(barrier, wave)?;
        while arrived.len() != 4 && Instant::now() < deadline {
            all_running(&workers)?;
            tokio::time::sleep(Duration::from_millis(20)).await;
            arrived = arrivals(barrier, wave)?;
        }
        assert_eq!(
            arrived, worker_pids,
            "All four workers must overlap inside each barrier."
        );
        std::fs::write(format!("{barrier}/release-{wave}"), "release")?;
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut remaining = Some(-1);
    while remaining != Some(0) && Instant::now() < deadline {
        all_running(&workers)?;
        remaining = db::query!("SELECT count(*) FROM scarlett_workflows WHERE finished_at IS NULL")
            .select_one_as::<i64>()
            .await?;
        if remaining != Some(0) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert_eq!(remaining, Some(0));

    let mut stopped = Vec::with_capacity(workers.len());
    for worker in workers {
        let was_running = worker.running();
        let result = worker.stop(2.seconds()).await?;
        stopped.push((was_running, result));
    }
    for (was_running, result) in stopped {
        assert!(
            was_running,
            "worker exited before stop: {}{}",
            result.error_output(),
            result.output()
        );
        #[cfg(unix)]
        assert!(result.successful(), "{}{}", result.error_output(), result.output());
        #[cfg(not(unix))]
        {
            let combined = format!("{}{}", result.error_output(), result.output());
            assert!(
                result.successful() || result.exit_code() == Some(1),
                "unexpected worker exit {:?}: {combined}",
                result.exit_code()
            );
            assert!(
                !combined.contains("panicked at") && !combined.contains("FAIL"),
                "worker reported failure: {combined}"
            );
        }
    }

    assert_eq!(status_of(probe.id).await, "completed");
    let barrier_name = Path::new(barrier)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_owned();
    for wave in 1..=2_i64 {
        let prefix = format!("wave-{wave}-");
        let results: Vec<(u64, String)> = workflow(probe.id)
            .await
            .steps()
            .await?
            .into_iter()
            .filter(|step| step.key.starts_with(&prefix))
            .map(|step| {
                let result = step.result.expect("a barrier step must have a result");

                (
                    result["pid"].as_u64().unwrap(),
                    result["replacement"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        let mut pids: Vec<u32> = results.iter().map(|(pid, _)| u32::try_from(*pid).unwrap()).collect();
        pids.sort_unstable();
        let mut replacements: Vec<&String> = results.iter().map(|(_, replacement)| replacement).collect();
        replacements.sort_unstable();
        replacements.dedup();
        assert_eq!(results.len(), 4);
        assert_eq!(pids, worker_pids);
        assert_eq!(replacements.len(), 4);

        let winner = scarlett
            .current(&SubjectSlot::new(
                "test-barrier",
                barrier_name.clone(),
                wave.to_string(),
            )?)
            .await?;
        let winner = winner.expect("the barrier slot must have a current workflow");
        let winning_pid = results
            .iter()
            .find(|(_, replacement)| *replacement == winner.to_string())
            .map(|(pid, _)| *pid);
        assert!(
            winning_pid.is_some(),
            "the current workflow must be one of the replacements"
        );
        assert_eq!(status_of(winner).await, "completed");
        let winning_steps = workflow(winner).await.steps().await?;
        assert_eq!(winning_steps.len(), 1);
        assert_eq!(winning_steps[0].result, Some(json!(winning_pid.unwrap())));
        for (_, replacement) in &results {
            if *replacement != winner.to_string() {
                let status = status_of(laravel::str::Uuid::parse_str(replacement)?).await;
                assert!(status == "cancelled" || status == "completed", "{status}");
            }
        }
    }

    assert_eq!(status_of(retry_flow.id).await, "completed");
    assert_eq!(log_lines(retry_log), ["action", "action", "verify", "verify"]);
    assert_eq!(status_of(falsy_flow.id).await, "completed");
    assert_eq!(
        step(falsy_flow.id, "join").await.result,
        Some(json!({ "emptyArray": [], "emptyString": "", "flag": false, "zero": 0 }))
    );
    assert_eq!(status_of(cascade_flow.id).await, "failed");
    assert_eq!(isolated.count("failed_jobs").await, 0);
    assert_eq!(status_of(held.id).await, "completed");
    for (index, workflow_id) in slotted_final_ids.iter().enumerate() {
        assert_eq!(status_of(*workflow_id).await, "completed");
        let done = step(*workflow_id, "done").await;
        assert_eq!(done.state, StepState::Completed);
        assert_eq!(done.result, Some(json!(format!("slot-{index}"))));
    }

    Ok(())
}

struct SoakCleanup {
    barrier: String,
    retry_log: String,
    cascade_log: String,
}

impl Drop for SoakCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.barrier);
        let _ = std::fs::remove_file(&self.retry_log);
        let _ = std::fs::remove_file(&self.cascade_log);
    }
}

#[laravel::test(app = soak)]
async fn drives_mixed_business_lifecycles_across_4_real_redis_workers_on_an_isolated_postgresql_database(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let queue = Scarlett::resolve().await?.config().queue.clone();
    let temporary = |prefix: &str| {
        std::env::temp_dir()
            .join(support::unique(prefix))
            .to_string_lossy()
            .into_owned()
    };
    let (retry_log, cascade_log, barrier) = (
        temporary("scarlett-soak-retry-"),
        temporary("scarlett-soak-cascade-"),
        temporary("scarlett-concurrency-"),
    );
    std::fs::create_dir(&barrier)?;
    let _cleanup = SoakCleanup {
        barrier: barrier.clone(),
        retry_log: retry_log.clone(),
        cascade_log: cascade_log.clone(),
    };

    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(scenario(
        &isolated,
        &queue,
        &retry_log,
        &cascade_log,
        &barrier,
    )))
    .await;

    for suffix in ["", ":delayed", ":reserved", ":payloads", ":attempts", ":notify"] {
        let _ = redis::del(format!("queues:{{{queue}}}{suffix}")).await;
    }

    match outcome {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
