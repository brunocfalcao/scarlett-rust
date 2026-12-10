use std::path::PathBuf;
use std::process::Command;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

use laravel::db::sqlx::Connection as _;
use laravel::db::{self, sqlx};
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

fn pg_admin<T: Send + 'static>(
    work: impl FnOnce(sqlx::PgConnection) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send>> + Send + 'static,
) -> T {
    let url = format!("{}/postgres", *SERVER);
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("admin tokio runtime");
        runtime.block_on(async move {
            let connection = sqlx::PgConnection::connect(&url)
                .await
                .unwrap_or_else(|error| panic!("unable to connect to {url}: {error}"));
            work(connection).await
        })
    })
    .join()
    .expect("admin database thread panicked")
}

/// Creates a database of the host suite. Only names of this crate's own databases are accepted.
pub fn create_database(name: &str) -> String {
    assert!(
        name.starts_with("scarlett_rust_"),
        "Refusing to create a database outside the Scarlett test suite."
    );
    let db_name = name.to_owned();
    pg_admin(move |mut conn| {
        Box::pin(async move {
            let _ = sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db_name}")))
                .execute(&mut conn)
                .await;
        })
    });

    format!("{}/{name}", *SERVER)
}

pub fn drop_database(name: &str) {
    assert!(
        name.starts_with("scarlett_rust_"),
        "Refusing to drop a database outside the Scarlett test suite."
    );
    let db_name = name.to_owned();
    pg_admin(move |mut conn| {
        Box::pin(async move {
            let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS {db_name} WITH (FORCE)"
            )))
            .execute(&mut conn)
            .await;
        })
    });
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
    // Remove the per-crate variables cargo sets for a running test so this build reuses the same
    // fingerprint as a normal `cargo build`, while keeping OS/linker environment intact on Windows.
    for (name, _) in std::env::vars() {
        if name.starts_with("CARGO_PKG_")
            || name.starts_with("CARGO_MANIFEST_")
            || name.starts_with("CARGO_CRATE_")
            || name.starts_with("CARGO_BIN_")
            || name == "CARGO_PRIMARY_PACKAGE"
            || name == "OUT_DIR"
        {
            build.env_remove(&name);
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
    let prefix = prefix.to_owned();
    pg_admin(move |mut conn| {
        Box::pin(async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pg_database WHERE left(datname, $1) = $2")
                .bind(i32::try_from(prefix.len()).unwrap_or(0))
                .bind(&prefix)
                .fetch_one(&mut conn)
                .await
                .expect("count databases matching prefix")
        })
    })
}

pub fn database_exists(name: &str) -> bool {
    let name = name.to_owned();
    pg_admin(move |mut conn| {
        Box::pin(async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pg_database WHERE datname = $1")
                .bind(&name)
                .fetch_one(&mut conn)
                .await
                .expect("check database exists")
                == 1
        })
    })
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
