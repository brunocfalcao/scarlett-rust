//! Port of scarlett.test tests/Feature/StressCommandTest.php. The disposable database is a
//! PostgreSQL database instead of a SQLite file, and faults are placed through the run's hooks
//! instead of a query listener.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::db;
use laravel::testing::prelude::*;
use scarlett::{Scarlett, ScarlettConfig};

use crate::app::LabConfig;
use crate::app::stress::{self, Hooks};
use crate::support;

async fn host_state() -> laravel::Result<Option<(String, i64)>> {
    db::query!("SELECT current_database()::text, (SELECT count(*) FROM pg_tables WHERE schemaname = 'public')")
        .select_one_as::<(String, i64)>()
        .await
}

async fn leftovers() -> i64 {
    support::databases_like(&support::lab().await.stress_database_prefix)
}

#[laravel::test(app = crate::support::stress)]
async fn runs_an_isolated_stress_workload_without_changing_the_host_database(app: Application) -> laravel::Result<()> {
    let before = host_state().await?;
    assert!(before.is_some());

    let result = app
        .command_args([
            "scarlett:stress",
            "--workflows=2",
            "--width=2",
            "--depth=2",
            "--workers=1",
        ])
        .await;

    result.assert_successful();
    result.assert_output_contains("\"steps\":14,\"completed\":2");
    assert_eq!(host_state().await?, before);
    assert_eq!(leftovers().await, 0);

    Ok(())
}

fn ambient() -> Application {
    let mut lab = support::stress_lab();
    lab.stress.busy_timeout_ms = 7000;

    support::stress_app(
        lab,
        ScarlettConfig {
            connection: Some("unconfigured-test-queue".to_owned()),
            ..ScarlettConfig::default()
        },
    )
}

#[laravel::test(app = ambient)]
async fn isolates_stress_workers_from_ambient_database_urls_and_queue_routing(app: Application) -> laravel::Result<()> {
    let before = host_state().await?;

    let result = app
        .command_args([
            "scarlett:stress",
            "--workflows=1",
            "--width=1",
            "--depth=0",
            "--workers=1",
        ])
        .await;

    result.assert_successful();
    result.assert_output_contains("\"steps\":1,\"completed\":1");
    assert_eq!(host_state().await?, before);
    assert_eq!(
        Scarlett::resolve().await?.config().connection.as_deref(),
        Some("unconfigured-test-queue")
    );
    assert_eq!(support::lab().await.stress.busy_timeout_ms, 7000);
    // Confirm worker environments replace ambient database URLs and queue routing outright.
    let worker_env = stress::worker_environment("postgres://127.0.0.1/scarlett_rust_stress_isolated", "stress-q", 7000);
    assert_eq!(
        worker_env.get("DATABASE_URL").map(String::as_str),
        Some("postgres://127.0.0.1/scarlett_rust_stress_isolated")
    );
    assert_eq!(
        worker_env.get("SCARLETT_QUEUE_CONNECTION").map(String::as_str),
        Some("database")
    );

    Ok(())
}

#[laravel::test(app = crate::support::stress)]
async fn keeps_every_configured_worker_alive_while_a_workflow_tree_expands(app: Application) -> laravel::Result<()> {
    let result = app
        .command_args([
            "scarlett:stress",
            "--workflows=2",
            "--width=3",
            "--depth=2",
            "--workers=4",
            "--timeout=30",
            "--busy-timeout=7000",
        ])
        .await;

    result.assert_successful();
    result.assert_output_contains("\"steps\":26,\"completed\":2");
    assert_eq!(leftovers().await, 0);

    Ok(())
}

#[laravel::test(app = crate::support::stress)]
async fn rejects_non_positive_stress_timing_options(app: Application) -> laravel::Result<()> {
    let timeout = app.command_args(["scarlett:stress", "--timeout=0"]).await;
    timeout.assert_exit_code(2);
    timeout.assert_error_output_contains("timeout must be an integer at least 1.");

    let busy = app.command_args(["scarlett:stress", "--busy-timeout=0"]).await;
    busy.assert_exit_code(2);
    busy.assert_error_output_contains("busy-timeout must be an integer at least 1.");
    assert_eq!(leftovers().await, 0);

    Ok(())
}

async fn rejects_invalid_stress_workload_dimensions(
    app: &Application,
    name: &str,
    value: &str,
    minimum: i64,
) -> laravel::Result<()> {
    let result = app
        .command_args(["scarlett:stress".to_owned(), format!("--{name}={value}")])
        .await;

    result.assert_exit_code(2);
    result.assert_error_output_contains(&format!("{name} must be an integer at least {minimum}."));
    assert_eq!(leftovers().await, 0);

    Ok(())
}

macro_rules! dimension_rows {
    ($($test:ident($name:expr, $value:expr, $minimum:expr)),+ $(,)?) => {
        $(
            #[laravel::test(app = crate::support::stress)]
            async fn $test(app: Application) -> laravel::Result<()> {
                rejects_invalid_stress_workload_dimensions(&app, $name, $value, $minimum).await
            }
        )+
    };
}

dimension_rows!(
    rejects_a_stress_workload_of_zero_workflows("workflows", "0", 1),
    rejects_a_stress_workload_of_zero_width("width", "0", 1),
    rejects_a_stress_workload_of_negative_depth("depth", "-1", 0),
    rejects_a_stress_workload_of_zero_workers("workers", "0", 1),
    rejects_a_stress_workload_whose_workflow_count_is_not_an_integer("workflows", "not-an-integer", 1),
);

#[laravel::test(app = crate::support::stress)]
async fn rejects_stress_workload_dimensions_whose_step_count_overflows_integer_capacity_before_starting(
    app: Application,
) -> laravel::Result<()> {
    let result = app
        .command_args([
            "scarlett:stress",
            "--workflows=1",
            "--width=2",
            "--depth=63",
            "--workers=1",
        ])
        .await;

    result.assert_exit_code(2);
    result.assert_error_output_contains("exceeds integer capacity");
    assert_eq!(leftovers().await, 0);

    Ok(())
}

fn configured(change: impl FnOnce(&mut LabConfig)) -> Application {
    let mut lab = support::stress_lab();
    change(&mut lab);

    support::stress_app(lab, ScarlettConfig::default())
}

fn busy_timeout_of_zero() -> Application {
    configured(|lab| lab.stress.busy_timeout_ms = 0)
}

fn timeout_of_zero() -> Application {
    configured(|lab| lab.stress.timeout_seconds = 0)
}

fn timings_of_zero() -> Application {
    configured(|lab| {
        lab.stress.busy_timeout_ms = 0;
        lab.stress.timeout_seconds = 0;
    })
}

fn missing_host_program() -> Application {
    configured(|lab| lab.host_program = Some("/nonexistent/scarlett-host".into()))
}

#[laravel::test(app = busy_timeout_of_zero)]
async fn rejects_an_invalid_configured_stress_busy_timeout(app: Application) -> laravel::Result<()> {
    let result = app.command("scarlett:stress").await;

    result.assert_exit_code(2);
    result.assert_error_output_contains("busy-timeout must be an integer at least 1.");

    Ok(())
}

#[laravel::test(app = timeout_of_zero)]
async fn rejects_an_invalid_configured_stress_timeout(app: Application) -> laravel::Result<()> {
    let result = app.command("scarlett:stress").await;

    result.assert_exit_code(2);
    result.assert_error_output_contains("timeout must be an integer at least 1.");

    Ok(())
}

#[laravel::test(app = timings_of_zero)]
async fn allows_valid_timing_options_to_override_invalid_configured_timing_values(
    app: Application,
) -> laravel::Result<()> {
    let result = app
        .command_args([
            "scarlett:stress",
            "--workflows=1",
            "--width=1",
            "--depth=0",
            "--workers=1",
            "--busy-timeout=7000",
            "--timeout=30",
        ])
        .await;

    result.assert_successful();
    result.assert_output_contains("\"steps\":1,\"completed\":1");

    Ok(())
}

#[laravel::test(app = missing_host_program)]
async fn refuses_to_start_isolated_workers_when_the_host_program_is_missing(app: Application) -> laravel::Result<()> {
    let result = app.command("scarlett:stress").await;

    result.assert_exit_code(1);
    result.assert_error_output_contains("The host program is not available to run isolated stress workers.");
    assert_eq!(leftovers().await, 0);

    Ok(())
}

#[laravel::test(app = crate::support::stress)]
async fn reports_execution_throughput_separately_from_setup_time(app: Application) -> laravel::Result<()> {
    let result = app
        .command_args([
            "scarlett:stress",
            "--workflows=1",
            "--width=1",
            "--depth=0",
            "--workers=1",
        ])
        .await;
    result.assert_successful();

    let line = result
        .output()
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap()
        .to_owned();
    let report: serde_json::Value = serde_json::from_str(line.trim())?;
    let (setup, execution, elapsed) = (
        &report["setup_seconds"],
        report["execution_seconds"].as_f64(),
        report["elapsed_seconds"].as_f64(),
    );
    assert!(setup.is_number(), "{report}");
    assert!(execution.unwrap() > 0.0, "{report}");
    assert!(elapsed.unwrap() >= execution.unwrap(), "{report}");

    Ok(())
}

async fn failure_of(plan: stress::Plan, hooks: Hooks) -> String {
    stress::run(&plan, &hooks)
        .await
        .expect_err("the stress run must fail")
        .to_string()
}

#[laravel::test(app = crate::support::stress)]
async fn fails_a_stress_run_when_a_queue_failure_remains_despite_completed_workflows(
    _app: Application,
) -> laravel::Result<()> {
    let injected = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&injected);
    let hooks = Hooks {
        after_seeding: stress::hook(move |_run| {
            let flag = Arc::clone(&flag);
            async move {
                let (id, payload) = (laravel::str::uuid().to_string(), "{}");
                db::query!(
                    "INSERT INTO failed_jobs (job_id, connection, queue, payload, error, failed_at)
                     VALUES ({id}, 'database', 'scarlett', {payload}, 'Synthetic queue failure.', now())"
                )
                .insert()
                .await?;
                flag.store(true, Ordering::SeqCst);

                Ok(())
            }
        }),
        ..Hooks::default()
    };

    let message = failure_of(support::stress_plan(1, 1, 0, 1).await, hooks).await;

    assert_eq!(
        message,
        "1 queue jobs failed during the stress run. First failure: Synthetic queue failure."
    );
    assert!(injected.load(Ordering::SeqCst));
    assert_eq!(leftovers().await, 0);

    Ok(())
}

/// A hook that changes the rows of the completed workflow just before they are verified.
fn before_verification(changed: &Arc<AtomicBool>, statements: &'static [&'static str]) -> Hooks {
    let flag = Arc::clone(changed);

    Hooks {
        before_verification: stress::hook(move |_run| {
            let flag = Arc::clone(&flag);
            async move {
                let completed = db::query!("SELECT count(*) FROM scarlett_workflows WHERE status = 'completed'")
                    .select_one_as::<i64>()
                    .await?;
                assert_eq!(completed, Some(1));
                for statement in statements {
                    db::default_connection()?
                        .query(db::sqlx::AssertSqlSafe((*statement).to_owned()))
                        .unprepared()
                        .await?;
                }
                flag.store(true, Ordering::SeqCst);

                Ok(())
            }
        }),
        ..Hooks::default()
    }
}

#[laravel::test(app = crate::support::stress)]
async fn reports_an_incomplete_step_result_instead_of_raising_a_decoder_type_error(
    _app: Application,
) -> laravel::Result<()> {
    let corrupted = Arc::new(AtomicBool::new(false));
    let hooks = before_verification(
        &corrupted,
        &["UPDATE scarlett_steps SET result = NULL, has_result = false"],
    );

    let message = failure_of(support::stress_plan(1, 1, 0, 1).await, hooks).await;

    assert_eq!(message, "Incorrect result for root.");
    assert!(corrupted.load(Ordering::SeqCst));

    Ok(())
}

#[laravel::test(app = crate::support::stress)]
async fn reports_a_missing_workflow_during_stress_verification(_app: Application) -> laravel::Result<()> {
    let removed = Arc::new(AtomicBool::new(false));
    let hooks = before_verification(
        &removed,
        &[
            "DELETE FROM scarlett_history",
            "DELETE FROM scarlett_deliveries",
            "DELETE FROM scarlett_steps",
            "DELETE FROM scarlett_workflows",
        ],
    );

    let message = failure_of(support::stress_plan(1, 1, 0, 1).await, hooks).await;

    assert_eq!(message, "Expected 1 completed workflows, found 0.");
    assert!(removed.load(Ordering::SeqCst));

    Ok(())
}

#[laravel::test(app = crate::support::stress)]
async fn reports_an_incomplete_workflow_graph_during_stress_verification(_app: Application) -> laravel::Result<()> {
    let truncated = Arc::new(AtomicBool::new(false));
    let hooks = before_verification(
        &truncated,
        &[
            "DELETE FROM scarlett_history WHERE step_id IN (SELECT id FROM scarlett_steps WHERE key = 'root.0')",
            "DELETE FROM scarlett_deliveries WHERE step_id IN (SELECT id FROM scarlett_steps WHERE key = 'root.0')",
            "DELETE FROM scarlett_steps WHERE key = 'root.0'",
        ],
    );

    let message = failure_of(support::stress_plan(1, 1, 1, 1).await, hooks).await;

    assert!(message.ends_with("has 1 steps; expected 2."), "{message}");
    assert!(truncated.load(Ordering::SeqCst));
    assert_eq!(leftovers().await, 0);

    Ok(())
}
