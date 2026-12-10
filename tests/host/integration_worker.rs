//! Port of scarlett.test tests/Integration/WorkerTest.php. PHP swaps the host configuration to a
//! temporary SQLite file and must put it back; here each test owns an application on a database
//! of its own, so there is nothing to restore.

use std::path::Path;

use laravel::testing::prelude::*;

use crate::support::{self, Isolated};

#[laravel::test(app = crate::support::isolated)]
async fn executes_the_http_created_workflow_in_a_separate_queue_worker_with_typed_results_intact(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;

    let created = app.post("/examples").json(json!({ "subtotal": 2000 })).await;
    created.assert_status(202);
    let id = created.json()["id"].as_str().unwrap().to_owned();
    app.get(format!("/examples/{id}"))
        .await
        .assert_json_path("status", "running")
        .assert_json_path("steps.0.state", "queued");

    isolated.work(0).await;

    app.get(format!("/examples/{id}"))
        .await
        .assert_json_path("status", "completed")
        .assert_json_path("steps.3.key", "total")
        .assert_json_path("steps.3.result.total", 2300);
    assert_eq!(isolated.count("failed_jobs").await, 0);
    assert_eq!(isolated.count("jobs").await, 0);

    Ok(())
}

#[laravel::test(app = crate::support::isolated)]
async fn removes_the_isolated_database_and_the_step_log_when_the_test_body_fails(
    app: Application,
) -> laravel::Result<()> {
    let mut seen = None;

    let outcome: laravel::Result<()> = async {
        let isolated = Isolated::attach(&app).await;
        std::fs::write(&isolated.log_path, "before:one:value\n")?;
        assert!(support::database_exists(&isolated.name));
        seen = Some((isolated.name.clone(), isolated.log_path.clone()));

        Err(laravel::Error::msg("callback failed"))
    }
    .await;

    assert_eq!(outcome.unwrap_err().to_string(), "callback failed");
    let (name, log_path) = seen.unwrap();
    assert!(!support::database_exists(&name));
    assert!(!Path::new(&log_path).exists());

    Ok(())
}

#[laravel::test(app = crate::support::isolated)]
async fn sends_isolated_worker_errors_to_stderr_without_changing_the_host_log(app: Application) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let missing = support::unique("scarlett_rust_missing_");
    let host_log = Path::new(env!("CARGO_MANIFEST_DIR")).join("storage/logs/laravel.log");
    let before = std::fs::read(&host_log).ok();

    let result = isolated
        .worker(&[
            "queue:work",
            "database",
            "--queue=scarlett",
            "--stop-when-empty",
            "--sleep=0",
            "--max-jobs=1",
        ])
        .env("DATABASE_URL", format!("{}/{missing}", *support::SERVER))
        .timeout(10.seconds())
        .run()
        .await?;

    assert!(result.failed(), "{}", result.output());
    assert!(
        result
            .error_output()
            .contains(&format!("database \"{missing}\" does not exist")),
        "{}",
        result.error_output()
    );
    assert_eq!(std::fs::read(&host_log).ok(), before);

    Ok(())
}
