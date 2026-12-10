//! The `scarlett:stress` command: synthetic workflow trees, run by real queue workers of the host
//! program in a disposable database, with every result checked afterwards.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, Instant};

use laravel::config::database::ConnectionConfig;
use laravel::console::{Console, command};
use laravel::db::{self, Driver, col};
use laravel::process::{Process, ProcessResult, RunningProcess};
use laravel::str::Uuid;
use laravel::time::ToSpan;
use scarlett::{Node, Scarlett, Workflow};
use serde::Serialize;
use serde_json::Value;

use super::quote::StressStep;
use super::{LabConfig, StressDefaults};

const INVALID: u8 = 2;
const FAILURE: u8 = 1;
const STOP_GRACE_SECONDS: i64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    pub workflows: i64,
    pub width: i64,
    pub depth: i64,
    pub workers: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timing {
    pub busy_timeout_ms: i64,
    pub timeout_seconds: i64,
}

/// The command's options as typed, so a value that is not a number reaches the check that names it.
#[derive(Debug, Clone, Default)]
pub struct Options {
    pub workflows: Option<String>,
    pub width: Option<String>,
    pub depth: Option<String>,
    pub workers: Option<String>,
    pub busy_timeout: Option<String>,
    pub timeout: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Plan {
    pub settings: Settings,
    pub timing: Timing,
    pub program: PathBuf,
    pub database_prefix: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub workflows: i64,
    pub width: i64,
    pub depth: i64,
    pub workers: i64,
    pub steps: i64,
    pub completed: i64,
    pub failed_jobs: i64,
    pub elapsed_seconds: f64,
    pub setup_seconds: f64,
    pub execution_seconds: f64,
    pub steps_per_second: f64,
    pub controller_memory_bytes: u64,
    pub database: &'static str,
    pub scarlett: &'static str,
}

/// What a hook learns about the run it interrupts.
#[derive(Debug, Clone)]
pub struct RunInfo {
    pub database: String,
    pub queue: String,
}

pub type Hook = Box<dyn Fn(RunInfo) -> Pin<Box<dyn Future<Output = laravel::Result<()>> + Send>> + Send + Sync>;

/// Points where a test reaches into a run. Each hook runs with the disposable database as the
/// default connection.
#[derive(Default)]
pub struct Hooks {
    pub after_seeding: Option<Hook>,
    pub before_verification: Option<Hook>,
}

pub fn hook<F, Fut>(callback: F) -> Option<Hook>
where
    F: Fn(RunInfo) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = laravel::Result<()>> + Send + 'static,
{
    Some(Box::new(move |run| Box::pin(callback(run))))
}

fn integer(option: Option<&str>, configured: i64, minimum: i64) -> Option<i64> {
    let value = match option {
        Some(text) => text.trim().parse::<i64>().ok()?,
        None => configured,
    };

    (value >= minimum).then_some(value)
}

pub fn parse(options: &Options, defaults: &StressDefaults) -> Result<(Settings, Timing), String> {
    let dimension = |name: &str, option: &Option<String>, configured: i64| {
        let minimum = i64::from(name != "depth");

        integer(option.as_deref(), configured, minimum)
            .ok_or_else(|| format!("{name} must be an integer at least {minimum}."))
    };
    let settings = Settings {
        workflows: dimension("workflows", &options.workflows, defaults.workflows)?,
        width: dimension("width", &options.width, defaults.width)?,
        depth: dimension("depth", &options.depth, defaults.depth)?,
        workers: dimension("workers", &options.workers, defaults.workers)?,
    };
    let timing = |name: &str, option: &Option<String>, configured: i64| {
        integer(option.as_deref(), configured, 1).ok_or_else(|| format!("{name} must be an integer at least 1."))
    };
    let timing = Timing {
        busy_timeout_ms: timing("busy-timeout", &options.busy_timeout, defaults.busy_timeout_ms)?,
        timeout_seconds: timing("timeout", &options.timeout, defaults.timeout_seconds)?,
    };
    expected_steps(settings.width, settings.depth)?;

    Ok((settings, timing))
}

pub fn expected_steps(width: i64, depth: i64) -> Result<i64, String> {
    let (mut level, mut total) = (1_i64, 1_i64);
    for _ in 0..depth {
        if level > i64::MAX / width || total > i64::MAX - level * width {
            return Err("Stress workload exceeds integer capacity.".to_owned());
        }
        level *= width;
        total += level;
    }

    Ok(total)
}

pub fn definition(token: &str, width: i64, depth: i64, queue: &str) -> Workflow {
    let node = |key: &str| Node::of::<StressStep>(key).queue(queue).connection("database");
    let mut nodes = vec![node("root").input("value", token)];
    let mut parents = vec!["root".to_owned()];
    for _ in 0..depth {
        let mut children = Vec::new();
        for parent in &parents {
            for index in 0..width {
                let key = format!("{parent}.{index}");
                nodes.push(node(&key).input_from("value", parent.as_str()).parent(parent.as_str()));
                children.push(key);
            }
        }
        parents = children;
    }

    Workflow::new(nodes)
}

/// Everything a worker of the run is told. Workers do not inherit the environment of the command,
/// so its database and queue settings cannot reach them.
pub fn worker_environment(database_url: &str, queue: &str, busy_timeout_ms: i64) -> BTreeMap<String, String> {
    BTreeMap::from(
        [
            ("APP_ENV", "testing".to_owned()),
            ("DATABASE_URL", database_url.to_owned()),
            ("DB_MAX_CONNECTIONS", "5".to_owned()),
            ("DB_QUEUE_TABLE", "jobs".to_owned()),
            ("QUEUE_CONNECTION", "database".to_owned()),
            ("SCARLETT_QUEUE", queue.to_owned()),
            ("SCARLETT_QUEUE_CONNECTION", "database".to_owned()),
            ("SCARLETT_STRESS_BUSY_TIMEOUT_MS", busy_timeout_ms.to_string()),
        ]
        .map(|(name, value)| (name.to_owned(), value)),
    )
}

fn host(program: &Path, arguments: &[String], environment: &BTreeMap<String, String>) -> Process {
    let mut command = vec![program.to_string_lossy().into_owned()];
    command.extend(arguments.iter().cloned());
    let mut process = Process::new(command)
        .without_inheriting_env()
        .envs(environment.clone())
        .env("SCARLETT_STRESS_PARENT_PID", std::process::id().to_string());
    for name in [
        "PATH",
        "TMPDIR",
        "TEMP",
        "TMP",
        "SYSTEMROOT",
        "COMSPEC",
        "USERPROFILE",
        "PATHEXT",
    ] {
        if let Ok(value) = std::env::var(name) {
            process = process.env(name, value);
        }
    }

    process
}

fn server() -> laravel::Result<String> {
    let url = std::env::var("DATABASE_URL")
        .map_err(|_| laravel::Error::msg("DATABASE_URL must point at a PostgreSQL server."))?;
    let url = url.split('?').next().unwrap_or_default();

    url.rsplit_once('/')
        .map(|(server, _)| server.to_owned())
        .ok_or_else(|| laravel::Error::msg("DATABASE_URL must name a database."))
}

async fn administer(sql: String) -> laravel::Result<()> {
    db::default_connection()?
        .outside_transaction()
        .query(db::sqlx::AssertSqlSafe(sql))
        .unprepared()
        .await?;

    Ok(())
}

/// The database of one run. It exists only between `create` and `remove`.
pub struct Disposable {
    pub name: String,
    pub url: String,
    pub driver: Driver,
    sqlite_path: Option<PathBuf>,
}

impl Disposable {
    pub async fn create(prefix: &str, busy_timeout_ms: i64) -> laravel::Result<Self> {
        if !prefix.starts_with("scarlett_rust_")
            || !prefix
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        {
            return Err(laravel::Error::msg(
                "Refusing to create a stress database outside the Scarlett test suite.",
            ));
        }
        let driver = db::default_connection()?.driver();
        let unique = laravel::str::uuid().simple().to_string();
        let name = format!("{prefix}{}", &unique[..12]);

        match driver {
            Driver::Postgres => {
                let url = format!("{}/{name}", server()?);
                administer(format!("CREATE DATABASE {name}")).await.map_err(|error| {
                    laravel::Error::msg(format!("Unable to create the isolated stress database: {error}"))
                })?;
                db::manager().add_connection(name.clone(), ConnectionConfig::new(url.clone()));

                Ok(Self {
                    name,
                    url,
                    driver,
                    sqlite_path: None,
                })
            }
            Driver::MySql | Driver::MariaDb => {
                let url = format!("{}/{name}", server()?);
                administer(format!("CREATE DATABASE `{name}`")).await.map_err(|error| {
                    laravel::Error::msg(format!("Unable to create the isolated stress database: {error}"))
                })?;
                db::manager().add_connection(name.clone(), ConnectionConfig::new(url.clone()));

                Ok(Self {
                    name,
                    url,
                    driver,
                    sqlite_path: None,
                })
            }
            Driver::Sqlite => {
                let path = std::env::temp_dir().join(format!("{name}.sqlite"));
                std::fs::File::create(&path)?;
                let url = sqlite_url(&path, busy_timeout_ms);
                db::manager().add_connection(name.clone(), ConnectionConfig::new(url.clone()));

                Ok(Self {
                    name,
                    url,
                    driver,
                    sqlite_path: Some(path),
                })
            }
        }
    }

    pub fn label(&self) -> &'static str {
        match self.driver {
            Driver::Postgres => "isolated PostgreSQL",
            Driver::MySql => "isolated MySQL",
            Driver::MariaDb => "isolated MariaDB",
            Driver::Sqlite => "isolated SQLite WAL",
        }
    }

    pub async fn remove(&self) {
        db::manager().remove_connection(&self.name);
        match self.driver {
            Driver::Postgres => {
                let _ = administer(format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", self.name)).await;
            }
            Driver::MySql | Driver::MariaDb => {
                let _ = administer(format!("DROP DATABASE IF EXISTS `{}`", self.name)).await;
            }
            Driver::Sqlite => {
                if let Some(path) = &self.sqlite_path {
                    let _ = std::fs::remove_file(path);
                    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
                    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
                }
            }
        }
    }
}

pub async fn run(plan: &Plan, hooks: &Hooks) -> laravel::Result<Report> {
    run_until(plan, hooks, std::future::pending()).await
}

/// Runs the plan, or gives up as soon as `interrupted` resolves. The disposable database is removed
/// either way, and workers still running are stopped when the run is dropped.
pub async fn run_until(plan: &Plan, hooks: &Hooks, interrupted: impl Future<Output = ()>) -> laravel::Result<Report> {
    let started = Instant::now();
    let database = Disposable::create(&plan.database_prefix, plan.timing.busy_timeout_ms).await?;
    let outcome = laravel::task::select! {
        outcome = Box::pin(execute(&database, plan, hooks, started)) => outcome,
        () = interrupted => Err(laravel::Error::msg("Stress run interrupted.")),
    };
    database.remove().await;

    outcome
}

fn sqlite_url(path: &Path, busy_timeout_ms: i64) -> String {
    let normalized = path.to_string_lossy().replace('\\', "/");
    let query = format!("mode=rwc&journal_mode=wal&busy_timeout={busy_timeout_ms}");
    #[cfg(windows)]
    {
        if let Some((drive, rest)) = normalized.split_once(':') {
            let rest = rest.trim_start_matches('/');

            return format!("sqlite:////127.0.0.1/{}$/{rest}?{query}", drive.to_ascii_lowercase());
        }
    }

    format!("sqlite://{normalized}?{query}")
}

async fn execute(database: &Disposable, plan: &Plan, hooks: &Hooks, started: Instant) -> laravel::Result<Report> {
    let (settings, timing) = (plan.settings, plan.timing);
    let queue = format!("stress-{}", &database.name[database.name.len() - 12..]);
    let environment = worker_environment(&database.url, &queue, timing.busy_timeout_ms);
    let run = RunInfo {
        database: database.name.clone(),
        queue: queue.clone(),
    };

    let migrated = host(
        &plan.program,
        &["migrate".to_owned(), "--force".to_owned()],
        &environment,
    )
    .timeout(60.seconds())
    .run()
    .await?;
    if migrated.failed() {
        let details = format!("{}{}", migrated.error_output(), migrated.output());

        return Err(laravel::Error::msg(format!(
            "Unable to prepare the isolated stress database. {}",
            details.trim()
        )));
    }

    db::using_connection(database.name.clone(), async {
        let tokens = seed(settings, &queue).await?;
        if let Some(hook) = &hooks.after_seeding {
            hook(run.clone()).await?;
        }

        let execution_started = Instant::now();
        let workers = spawn_workers(&plan.program, settings.workers, timing, &queue, &environment)?;
        run_workers(workers, timing.timeout_seconds).await?;
        let execution = execution_started.elapsed().as_secs_f64();

        let failed_jobs = assert_no_failed_jobs().await?;
        if let Some(hook) = &hooks.before_verification {
            hook(run.clone()).await?;
        }
        let (completed, steps) = verify_outcomes(&tokens, settings).await?;

        #[allow(clippy::cast_precision_loss)]
        let steps_per_second = steps as f64 / execution.max(1e-9);

        Ok(Report {
            workflows: settings.workflows,
            width: settings.width,
            depth: settings.depth,
            workers: settings.workers,
            steps,
            completed,
            failed_jobs,
            elapsed_seconds: rounded(started.elapsed().as_secs_f64(), 3),
            setup_seconds: rounded(execution_started.duration_since(started).as_secs_f64(), 3),
            execution_seconds: rounded(execution, 3),
            steps_per_second: rounded(steps_per_second, 2),
            controller_memory_bytes: resident_memory_bytes(),
            database: database.label(),
            scarlett: env!("CARGO_PKG_VERSION"),
        })
    })
    .await
}

fn rounded(value: f64, places: i32) -> f64 {
    let scale = 10_f64.powi(places);

    (value * scale).round() / scale
}

fn resident_memory_bytes() -> u64 {
    #[cfg(unix)]
    {
        std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .ok()
            .and_then(|listing| String::from_utf8_lossy(&listing.stdout).trim().parse::<u64>().ok())
            .map_or(0, |kilobytes| kilobytes * 1024)
    }

    #[cfg(windows)]
    {
        std::process::Command::new("powershell")
            .args([
                "-NoProfile",
                "-Command",
                &format!("(Get-Process -Id {}).WorkingSet64", std::process::id()),
            ])
            .output()
            .ok()
            .and_then(|listing| String::from_utf8_lossy(&listing.stdout).trim().parse::<u64>().ok())
            .unwrap_or(0)
    }
}

async fn seed(settings: Settings, queue: &str) -> laravel::Result<HashMap<Uuid, String>> {
    let scarlett = Scarlett::resolve().await?;
    let mut tokens = HashMap::new();
    for _ in 0..settings.workflows {
        let token = laravel::str::uuid().to_string();
        let flow = scarlett
            .start(definition(&token, settings.width, settings.depth, queue))
            .await?;
        tokens.insert(flow.id, token);
    }

    Ok(tokens)
}

fn spawn_workers(
    program: &Path,
    count: i64,
    timing: Timing,
    queue: &str,
    environment: &BTreeMap<String, String>,
) -> laravel::Result<Vec<RunningProcess>> {
    let arguments = [
        "queue:work".to_owned(),
        "database".to_owned(),
        format!("--queue={queue}"),
        "--sleep=1".to_owned(),
        format!("--max-time={}", timing.timeout_seconds),
    ];

    (0..count)
        .map(|_| host(program, &arguments, environment).forever().start())
        .collect()
}

/// Waits until every workflow completed, then stops the workers. A worker that ends early, a
/// failed queue job and a failed or cancelled workflow each end the run at once.
pub async fn run_workers(
    mut workers: Vec<RunningProcess>,
    timeout_seconds: i64,
) -> laravel::Result<Vec<ProcessResult>> {
    let deadline = Instant::now() + Duration::from_secs(u64::try_from(timeout_seconds).unwrap_or(0));
    loop {
        assert_no_failed_jobs().await?;
        let failed =
            db::query!("SELECT id, status FROM scarlett_workflows WHERE status IN ('failed', 'cancelled') LIMIT 1")
                .select_one_as::<(Uuid, String)>()
                .await?;
        if let Some((id, status)) = failed {
            return Err(laravel::Error::msg(format!("Workflow {id} ended in {status}.")));
        }
        let unfinished = db::query!("SELECT id FROM scarlett_workflows WHERE status != 'completed' LIMIT 1")
            .select_one_as::<Uuid>()
            .await?;
        if unfinished.is_none() {
            break;
        }
        if let Some(index) = workers.iter().position(|worker| !worker.running()) {
            let result = workers.remove(index).wait().await?;

            return Err(worker_failure(&result, index, "exited before all workflows completed"));
        }
        if Instant::now() >= deadline {
            return Err(laravel::Error::msg(format!(
                "Stress workers exceeded the {timeout_seconds}-second timeout."
            )));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let mut results = Vec::new();
    for (index, worker) in workers.into_iter().enumerate() {
        let requested_stop = worker.running();
        let asked = Instant::now();
        let result = if requested_stop {
            worker.stop(STOP_GRACE_SECONDS.seconds()).await?
        } else {
            worker.wait().await?
        };
        // On Unix a worker stopped by our SIGTERM exits with no code before the grace period; on
        // Windows `RunningProcess::stop` terminates the child immediately with exit code 1.
        let requested_termination = if cfg!(unix) {
            requested_stop
                && result.exit_code().is_none()
                && asked.elapsed() < Duration::from_secs(STOP_GRACE_SECONDS.unsigned_abs())
        } else {
            requested_stop && asked.elapsed() < Duration::from_secs(STOP_GRACE_SECONDS.unsigned_abs())
        };
        if !result.successful() && !requested_termination {
            return Err(worker_failure(&result, index, "terminated after workflow completion"));
        }
        results.push(result);
    }

    Ok(results)
}

fn worker_failure(worker: &ProcessResult, index: usize, context: &str) -> laravel::Error {
    let output = format!("{}\n{}", worker.error_output(), worker.output());
    let details = if output.trim().is_empty() {
        "no worker output"
    } else {
        output.trim()
    };
    let exit = worker
        .exit_code()
        .map_or_else(|| "unknown".to_owned(), |code| code.to_string());

    laravel::Error::msg(format!(
        "Stress worker #{} {context} (exit {exit}): {details}",
        index + 1
    ))
}

async fn assert_no_failed_jobs() -> laravel::Result<i64> {
    let failed = db::query!("SELECT count(*) FROM failed_jobs")
        .select_one_as::<i64>()
        .await?
        .unwrap_or(0);
    if failed > 0 {
        let first = db::query!("SELECT error FROM failed_jobs ORDER BY id LIMIT 1")
            .select_one_as::<String>()
            .await?
            .unwrap_or_default();
        let details = if first.trim().is_empty() {
            String::new()
        } else {
            format!(" First failure: {}", first.trim())
        };

        return Err(laravel::Error::msg(format!(
            "{failed} queue jobs failed during the stress run.{details}"
        )));
    }

    Ok(failed)
}

/// Checks every workflow of the database against the tokens handed out while seeding, a page of
/// workflows at a time so a large run is never loaded at once.
pub async fn verify_outcomes(tokens: &HashMap<Uuid, String>, settings: Settings) -> laravel::Result<(i64, i64)> {
    let expected_steps = expected_steps(settings.width, settings.depth).map_err(laravel::Error::msg)?;
    let (mut completed, mut steps) = (0_i64, 0_i64);
    let mut last: Option<Uuid> = None;
    loop {
        let page = match last {
            None => {
                db::query!("SELECT id, status FROM scarlett_workflows ORDER BY id LIMIT 200")
                    .select_as::<(Uuid, String)>()
                    .await?
            }
            Some(after) => {
                db::query!("SELECT id, status FROM scarlett_workflows WHERE id > {after} ORDER BY id LIMIT 200")
                    .select_as::<(Uuid, String)>()
                    .await?
            }
        };
        let Some((final_id, _)) = page.last() else {
            break;
        };
        last = Some(*final_id);

        let ids: Vec<Uuid> = page.iter().map(|(id, _)| *id).collect();
        let rows: Vec<(Uuid, String, String, bool, Option<Value>)> = db::table("scarlett_steps")
            .select(["workflow_id", "key", "state", "has_result", "result"])
            .filter(col("workflow_id").is_in(ids))
            .get()
            .await?;
        type StoredStep = (String, String, bool, Option<Value>);
        let mut by_workflow: HashMap<Uuid, Vec<StoredStep>> = HashMap::new();
        for (workflow_id, key, state, has_result, result) in rows {
            by_workflow
                .entry(workflow_id)
                .or_default()
                .push((key, state, has_result, result));
        }

        for (id, status) in &page {
            let Some(token) = tokens.get(id) else {
                return Err(laravel::Error::msg(format!(
                    "Unexpected workflow {id} in stress database."
                )));
            };
            if status != "completed" {
                return Err(laravel::Error::msg(format!("Workflow {id} ended in {status}.")));
            }
            let found = by_workflow.remove(id).unwrap_or_default();
            if i64::try_from(found.len()).unwrap_or(i64::MAX) != expected_steps {
                return Err(laravel::Error::msg(format!(
                    "Workflow {id} has {} steps; expected {expected_steps}.",
                    found.len()
                )));
            }
            for (key, state, has_result, result) in found {
                if state != "completed"
                    || !has_result
                    || result.as_ref().and_then(Value::as_str) != Some(token.as_str())
                {
                    return Err(laravel::Error::msg(format!("Incorrect result for {key}.")));
                }
                steps += 1;
            }
            completed += 1;
        }
    }
    if completed != settings.workflows {
        return Err(laravel::Error::msg(format!(
            "Expected {} completed workflows, found {completed}.",
            settings.workflows
        )));
    }

    Ok((completed, steps))
}

/// Run synthetic workflows in a disposable isolated database and report correctness and timing.
#[command("scarlett:stress")]
#[allow(clippy::too_many_arguments)]
pub async fn stress(
    /// Workflow count.
    #[arg(long)]
    workflows: Option<String>,
    /// Children per parent.
    #[arg(long)]
    width: Option<String>,
    /// Nesting below each root.
    #[arg(long)]
    depth: Option<String>,
    /// Queue process count.
    #[arg(long)]
    workers: Option<String>,
    /// Lock wait handed to the workers, in milliseconds.
    #[arg(long)]
    busy_timeout: Option<String>,
    /// Worker timeout in seconds.
    #[arg(long)]
    timeout: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let lab = laravel::resolve::<LabConfig>().await?;
    let options = Options {
        workflows,
        width,
        depth,
        workers,
        busy_timeout,
        timeout,
    };
    let (settings, timing) = match parse(&options, &lab.stress) {
        Ok(parsed) => parsed,
        Err(message) => {
            console.error(message);

            return Ok(INVALID);
        }
    };
    let program = match lab.host_program.clone() {
        Some(program) => program,
        None => std::env::current_exe()?,
    };
    if !program.is_file() {
        console.error("The host program is not available to run isolated stress workers.");

        return Ok(FAILURE);
    }

    let shutdown = console.trap_shutdown()?;
    let plan = Plan {
        settings,
        timing,
        program,
        database_prefix: lab.stress_database_prefix.clone(),
    };
    match run_until(&plan, &Hooks::default(), shutdown.wait()).await {
        Ok(report) => {
            console.line(serde_json::to_string(&report)?);

            Ok(0)
        }
        Err(error) => {
            console.error(error.to_string());

            Ok(FAILURE)
        }
    }
}
