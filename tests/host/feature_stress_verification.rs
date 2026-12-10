//! Port of scarlett.test tests/Feature/StressVerificationTest.php. PHP reaches the command's
//! private methods through reflection; here they are public functions of the stress module.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use laravel::db;
use laravel::process::Process;
use laravel::str::Uuid;
use laravel::testing::prelude::*;

use crate::app::stress::{self, Settings};

async fn workflow_with_status(status: &str) -> laravel::Result<Uuid> {
    let (id, now) = (laravel::str::uuid(), scarlett::clock::now());
    db::query!("INSERT INTO scarlett_workflows (id, status, started_at, created_at, updated_at) VALUES ({id}, {status}, {now}, {now}, {now})")
        .insert()
        .await?;

    Ok(id)
}

#[laravel::test(app = crate::support::create)]
async fn verifies_more_than_one_workflow_page_without_loading_every_workflow_at_once(
    _app: Application,
) -> laravel::Result<()> {
    let now = scarlett::clock::now();
    db::query!(
        "INSERT INTO scarlett_workflows (id, status, started_at, finished_at, created_at, updated_at)
         SELECT ('00000000-0000-4000-8000-' || lpad(to_hex(i), 12, '0'))::uuid, 'completed', {now}, {now}, {now}, {now}
         FROM generate_series(0, 200) AS i"
    )
    .insert()
    .await?;
    let (dependencies, inputs, execution) = (json!([]), json!({}), json!({}));
    db::query!(
        "INSERT INTO scarlett_steps
            (id, workflow_id, key, class, state, dependencies, inputs, execution, priority, queue, failures, verifications,
             action_completed, has_result, result, created_at, updated_at)
         SELECT gen_random_uuid(), ('00000000-0000-4000-8000-' || lpad(to_hex(i), 12, '0'))::uuid, 'root', 'stress', 'completed',
                {dependencies}, {inputs}, {execution}, 0, 'scarlett', 0, 0, true, true, to_jsonb('stress-verification-' || i), {now}, {now}
         FROM generate_series(0, 200) AS i"
    )
    .insert()
    .await?;
    let tokens: HashMap<Uuid, String> = (0..201)
        .map(|index| {
            (
                Uuid::parse_str(&format!("00000000-0000-4000-8000-{index:012x}")).unwrap(),
                format!("stress-verification-{index}"),
            )
        })
        .collect();

    let queries: Arc<Mutex<Vec<(String, usize)>>> = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&queries);
    db::listen(move |query| {
        log.lock()
            .unwrap()
            .push((query.sql.to_lowercase().replace(['"', '`'], ""), query.bindings.len()));
    });

    let result = stress::verify_outcomes(
        &tokens,
        Settings {
            workflows: 201,
            width: 1,
            depth: 0,
            workers: 1,
        },
    )
    .await?;

    let queries = queries.lock().unwrap().clone();
    let workflow_queries: Vec<_> = queries
        .iter()
        .filter(|(sql, _)| sql.contains("from scarlett_workflows"))
        .collect();
    let step_queries: Vec<_> = queries
        .iter()
        .filter(|(sql, _)| sql.contains("from scarlett_steps"))
        .collect();
    assert_eq!(result, (201, 201));
    assert!(workflow_queries.len() > 1, "{workflow_queries:?}");
    assert!(
        workflow_queries[0].0.ends_with("limit 200"),
        "{}",
        workflow_queries[0].0
    );
    assert_eq!(step_queries.len(), 2);
    assert_eq!(step_queries.iter().map(|(_, bindings)| *bindings).max(), Some(200));

    Ok(())
}

fn shell_worker(mode: &str) -> Process {
    #[cfg(unix)]
    {
        let script = match mode {
            "sleep5" => "exec sleep 5",
            "requested" => "echo ready; exec sleep 20",
            "crash" => "exit 7",
            _ => "trap 'exit 7' TERM; echo ready; while :; do sleep 0.05; done",
        };
        Process::new(["sh", "-c", script])
    }

    #[cfg(windows)]
    {
        match mode {
            "sleep5" => Process::new(["powershell", "-NoProfile", "-Command", "Start-Sleep -Seconds 5"]),
            "requested" => Process::new([
                "powershell",
                "-NoProfile",
                "-Command",
                "Write-Output ready; Start-Sleep -Seconds 20",
            ]),
            "crash" => Process::new(["cmd", "/C", "exit 7"]),
            _ => Process::new([
                "powershell",
                "-NoProfile",
                "-Command",
                "Write-Output ready; Start-Sleep -Milliseconds 150; exit 7",
            ]),
        }
    }
}

#[laravel::test(app = crate::support::create)]
async fn fails_fast_with_worker_index_and_exit_details_when_a_worker_crashes(_app: Application) -> laravel::Result<()> {
    workflow_with_status("running").await?;
    let slow = shell_worker("sleep5").forever().start()?;
    let failed = shell_worker("crash").forever().start()?;
    let started = Instant::now();

    let error = stress::run_workers(vec![slow, failed], 5)
        .await
        .expect_err("a crashed worker must end the run");

    assert_eq!(
        error.to_string(),
        "Stress worker #2 exited before all workflows completed (exit 7): no worker output"
    );
    assert!(started.elapsed().as_secs_f64() < 2.0);

    Ok(())
}

async fn accepts_only_requested_termination_after_workflows_complete(mode: &str) -> laravel::Result<()> {
    let flow = workflow_with_status("completed").await?;
    let mut worker = shell_worker(mode).forever().start()?;
    if mode != "crash" {
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let mut seen = String::new();
        while worker.running() && !seen.contains("ready") && Instant::now() < deadline {
            let _ = tokio::time::timeout(
                std::time::Duration::from_millis(50),
                worker.wait_until(|output| {
                    seen.push_str(&output.text());
                    seen.contains("ready")
                }),
            )
            .await;
        }
        assert!(worker.running());
        // On Windows, `RunningProcess::stop` hard-terminates a live child, so for `shutdown-error`
        // wait until the child finishes its failing exit right after reporting ready.
        if cfg!(windows) && mode == "shutdown-error" {
            let deadline = Instant::now() + std::time::Duration::from_secs(5);
            while worker.running() && Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
    } else {
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        while worker.running() && Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(!worker.running());
    }

    let outcome = stress::run_workers(vec![worker], 5).await;

    if mode == "requested" {
        let results = outcome?;
        assert_eq!(results.len(), 1);
        #[cfg(unix)]
        assert_eq!(
            results[0].exit_code(),
            None,
            "the worker must have ended by the termination signal"
        );
    } else {
        let message = outcome.expect_err("an unrequested exit must fail the run").to_string();
        assert!(message.contains("exit 7"), "{message}");
        if mode == "shutdown-error" {
            assert!(
                message.starts_with("Stress worker #1 terminated after workflow completion (exit 7)"),
                "{message}"
            );
        }
    }
    let status = db::query!("SELECT status FROM scarlett_workflows WHERE id = {flow}")
        .select_one_as::<String>()
        .await?;
    assert_eq!(status.as_deref(), Some("completed"));

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn accepts_a_requested_termination_after_workflows_complete(_app: Application) -> laravel::Result<()> {
    accepts_only_requested_termination_after_workflows_complete("requested").await
}

#[laravel::test(app = crate::support::create)]
async fn rejects_a_worker_that_crashed_after_workflows_complete(_app: Application) -> laravel::Result<()> {
    accepts_only_requested_termination_after_workflows_complete("crash").await
}

#[laravel::test(app = crate::support::create)]
async fn rejects_a_worker_whose_shutdown_fails_after_workflows_complete(_app: Application) -> laravel::Result<()> {
    accepts_only_requested_termination_after_workflows_complete("shutdown-error").await
}

#[test]
fn isolates_database_and_queue_settings_in_stress_worker_environments() {
    let environment = stress::worker_environment(
        "postgres://127.0.0.1/scarlett_rust_stress_example",
        "stress-example",
        5000,
    );

    let expected = [
        ("APP_ENV", "testing"),
        ("DATABASE_URL", "postgres://127.0.0.1/scarlett_rust_stress_example"),
        ("DB_MAX_CONNECTIONS", "5"),
        ("DB_QUEUE_TABLE", "jobs"),
        ("QUEUE_CONNECTION", "database"),
        ("SCARLETT_QUEUE", "stress-example"),
        ("SCARLETT_QUEUE_CONNECTION", "database"),
        ("SCARLETT_STRESS_BUSY_TIMEOUT_MS", "5000"),
    ];
    assert_eq!(
        environment
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect::<Vec<_>>(),
        expected
    );
}
