use std::path::PathBuf;
use std::process::Command;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

use laravel::db;
use laravel::foundation::ApplicationBuilder;
use laravel::process::Process;
use laravel::testing::prelude::*;
use scarlett::ScarlettConfig;

use crate::app::{self, LabConfig};

/// The PostgreSQL server of the test run, without a database name.
pub static SERVER: LazyLock<String> = LazyLock::new(|| {
    let base = std::env::var("DATABASE_URL").expect("DATABASE_URL must point at a PostgreSQL server");
    let base = base.split('?').next().unwrap_or_default().to_owned();
    let (server, _) = base.rsplit_once('/').expect("DATABASE_URL must name a database");

    server.to_owned()
});

fn tool(name: &str, arguments: &[String]) -> bool {
    [name.to_owned(), format!("/opt/homebrew/bin/{name}")]
        .iter()
        .any(|binary| {
            Command::new(binary)
                .args(arguments)
                .output()
                .is_ok_and(|output| output.status.success())
        })
}

/// Creates a database of the host suite. Only names of this crate's own databases are accepted.
pub fn create_database(name: &str) -> String {
    assert!(
        name.starts_with("scarlett_rust_"),
        "Refusing to create a database outside the Scarlett test suite."
    );
    tool(
        "createdb",
        &[format!("--maintenance-db={}/postgres", *SERVER), name.to_owned()],
    );

    format!("{}/{name}", *SERVER)
}

pub fn drop_database(name: &str) {
    assert!(
        name.starts_with("scarlett_rust_"),
        "Refusing to drop a database outside the Scarlett test suite."
    );
    tool(
        "dropdb",
        &[
            format!("--maintenance-db={}/postgres", *SERVER),
            "--force".to_owned(),
            "--if-exists".to_owned(),
            name.to_owned(),
        ],
    );
}

static DATABASE_URL: LazyLock<String> = LazyLock::new(|| create_database("scarlett_rust_host"));

pub fn configure(lab: LabConfig) -> ApplicationBuilder {
    app::configure(lab, ScarlettConfig::default())
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", DATABASE_URL.as_str())
        .refresh_database()
}

pub fn create() -> Application {
    configure(LabConfig::default()).create()
}

pub fn host_url() -> &'static str {
    DATABASE_URL.as_str()
}

/// Lab settings for a stress run started from a test: the workers are the host program, and the
/// disposable databases carry a prefix only this test uses.
pub fn stress_lab() -> LabConfig {
    LabConfig {
        host_program: Some(HOST_BINARY.clone()),
        stress_database_prefix: format!("{}_", unique("scarlett_rust_stress_")),
        ..LabConfig::default()
    }
}

/// A host application whose writes are real, so the workers of a stress run can see them.
pub fn stress_app(lab: LabConfig, engine: ScarlettConfig) -> Application {
    // Without a named queue connection a test application runs every job inline.
    app::configure(lab, engine)
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", host_url())
        .with_env("QUEUE_CONNECTION", "database")
        .create()
}

pub fn stress() -> Application {
    stress_app(stress_lab(), ScarlettConfig::default())
}

pub async fn lab() -> LabConfig {
    (*laravel::resolve::<LabConfig>().await.unwrap()).clone()
}

pub async fn stress_plan(workflows: i64, width: i64, depth: i64, workers: i64) -> crate::app::stress::Plan {
    let lab = lab().await;

    crate::app::stress::Plan {
        settings: crate::app::stress::Settings {
            workflows,
            width,
            depth,
            workers,
        },
        timing: crate::app::stress::Timing {
            busy_timeout_ms: lab.stress.busy_timeout_ms,
            timeout_seconds: lab.stress.timeout_seconds,
        },
        program: lab.host_program.expect("stress tests name the host program"),
        database_prefix: lab.stress_database_prefix,
    }
}

/// The host program, built from the `scarlett-host` example. Cargo names the file it built, so
/// the path does not depend on the layout of the target directory.
pub static HOST_BINARY: LazyLock<PathBuf> = LazyLock::new(|| {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let mut build = Command::new(cargo);
    build
        .args([
            "build",
            "--quiet",
            "--example",
            "scarlett-host",
            "--message-format=json",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"));
    // The variables cargo sets for a running test would make this build differ from the one cargo
    // itself did, and each would then rebuild the other's work.
    build.env_clear();
    for name in [
        "PATH",
        "HOME",
        "USER",
        "TMPDIR",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "RUSTUP_TOOLCHAIN",
    ] {
        if let Ok(value) = std::env::var(name) {
            build.env(name, value);
        }
    }
    if !cfg!(debug_assertions) {
        build.arg("--release");
    }
    let built = build
        .output()
        .expect("cargo must be available to build the host program");
    assert!(built.status.success(), "{}", String::from_utf8_lossy(&built.stderr));

    String::from_utf8_lossy(&built.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|message| message["reason"] == "compiler-artifact" && message["target"]["name"] == "scarlett-host")
        .find_map(|message| message["executable"].as_str().map(PathBuf::from))
        .expect("cargo must report the host program it built")
});

pub fn unique(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();

    format!(
        "{prefix}{:x}{:x}{:x}",
        std::process::id(),
        nanos,
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// How many databases have a name starting with `prefix`.
pub fn databases_like(prefix: &str) -> i64 {
    let listed = [String::from("psql"), String::from("/opt/homebrew/bin/psql")]
        .iter()
        .find_map(|binary| {
            Command::new(binary)
                .args([
                    format!("{}/postgres", *SERVER),
                    "-Atc".to_owned(),
                    format!(
                        "SELECT count(*) FROM pg_database WHERE left(datname, {}) = '{prefix}'",
                        prefix.len()
                    ),
                ])
                .output()
                .ok()
                .filter(|output| output.status.success())
        });

    String::from_utf8_lossy(&listed.expect("psql must be available").stdout)
        .trim()
        .parse()
        .expect("psql must print a count")
}

pub fn database_exists(name: &str) -> bool {
    let listed = [String::from("psql"), String::from("/opt/homebrew/bin/psql")]
        .iter()
        .find_map(|binary| {
            Command::new(binary)
                .args([
                    format!("{}/postgres", *SERVER),
                    "-Atc".to_owned(),
                    format!("SELECT count(*) FROM pg_database WHERE datname = '{name}'"),
                ])
                .output()
                .ok()
                .filter(|output| output.status.success())
        });

    String::from_utf8_lossy(&listed.expect("psql must be available").stdout).trim() == "1"
}

/// An application on a database of its own, with the database queue real workers read.
pub fn isolated() -> Application {
    let url = create_database(&unique("scarlett_rust_host_"));

    app::configure(LabConfig::default(), ScarlettConfig::default())
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", url.as_str())
        .with_env("QUEUE_CONNECTION", "database")
        .with_env("DB_MAX_CONNECTIONS", "5")
        .create()
}

/// The isolated database of one test. Dropping it removes the database and the step log, also
/// when the test fails.
pub struct Isolated {
    pub name: String,
    pub url: String,
    pub log_path: String,
}

impl Isolated {
    pub async fn attach(app: &Application) -> Self {
        let name = db::query!("SELECT current_database()::text")
            .select_one_as::<String>()
            .await
            .unwrap()
            .unwrap();
        assert!(
            name.starts_with("scarlett_rust_host_"),
            "Refusing to treat {name} as an isolated host database."
        );
        let isolated = Self {
            url: format!("{}/{name}", *SERVER),
            log_path: std::env::temp_dir()
                .join(unique("scarlett-host-log-"))
                .to_string_lossy()
                .into_owned(),
            name,
        };
        app.command("migrate").await.assert_successful();

        isolated
    }

    pub fn worker(&self, arguments: &[&str]) -> Process {
        let mut command = vec![HOST_BINARY.to_string_lossy().into_owned()];
        command.extend(arguments.iter().map(|argument| (*argument).to_owned()));

        Process::new(command)
            .env("APP_ENV", "testing")
            .env("DATABASE_URL", self.url.as_str())
            .env("QUEUE_CONNECTION", "database")
            .env("DB_MAX_CONNECTIONS", "5")
    }

    /// One real queue worker that drains the queue and exits; `max_jobs` of 0 means no limit.
    pub async fn work(&self, max_jobs: u32) {
        let limit = format!("--max-jobs={max_jobs}");
        let mut arguments = vec![
            "queue:work",
            "database",
            "--queue=scarlett",
            "--stop-when-empty",
            "--sleep=0",
        ];
        if max_jobs > 0 {
            arguments.push(&limit);
        }

        let result = self.worker(&arguments).timeout(30.seconds()).run().await.unwrap();
        assert!(result.successful(), "{}{}", result.error_output(), result.output());
    }

    pub fn log(&self) -> Vec<String> {
        crate::app::fixtures::log_lines(&self.log_path)
    }

    pub async fn count(&self, table: &str) -> i64 {
        let sql = format!("SELECT count(*) FROM {table}");

        db::default_connection()
            .unwrap()
            .query(db::sqlx::AssertSqlSafe(sql))
            .select_one_as::<i64>()
            .await
            .unwrap()
            .unwrap()
    }
}

impl Drop for Isolated {
    fn drop(&mut self) {
        drop_database(&self.name);
        let _ = std::fs::remove_file(&self.log_path);
    }
}
