//! Port of scarlett.test tests/Integration/DispatcherParityE2ETest.php: what a dispatcher must
//! honour, checked through a real database queue and real worker processes.

use laravel::db;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{Node, Scarlett, StepState, Workflow};

use crate::app::fixtures::{Parity, ParityJoin, SimpleValue};
use crate::common::{ddl, status_of, step, workflow};
use crate::support::Isolated;

/// One test per dataset row of a PHP scenario.
macro_rules! rows {
    ($scenario:ident: $($name:ident($($arg:expr),*)),+ $(,)?) => {
        $(
            #[laravel::test(app = crate::support::isolated)]
            async fn $name(app: Application) -> laravel::Result<()> {
                $scenario(&app $(, $arg)*).await
            }
        )+
    };
}

fn parity(key: &str, mode: &str, log_path: &str) -> Node {
    Node::of::<Parity>(key)
        .input("name", key)
        .input("mode", mode)
        .input("logPath", log_path)
}

const JOB_COLUMNS: &str = "queue, payload, attempts, reserved_at, available_at, created_at";

async fn rows_as_json(sql: String) -> Vec<String> {
    db::default_connection()
        .unwrap()
        .query(db::sqlx::AssertSqlSafe(sql))
        .select_as::<String>()
        .await
        .unwrap()
}

#[laravel::test(app = crate::support::isolated)]
async fn consumes_duplicate_and_already_settled_queue_jobs_harmlessly_in_real_queue_work(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let scarlett = Scarlett::resolve().await?;
    let log = isolated.log_path.clone();

    let flow = scarlett
        .start(Workflow::new(vec![parity("one", "value", &log).input("value", "done")]))
        .await?;
    assert_eq!(isolated.count("jobs").await, 1);
    ddl(format!(
        "INSERT INTO jobs ({JOB_COLUMNS}) SELECT {JOB_COLUMNS} FROM jobs"
    ))
    .await;
    assert_eq!(isolated.count("jobs").await, 2);

    isolated.work(0).await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(isolated.count("jobs").await, 0);
    assert_eq!(isolated.count("failed_jobs").await, 0);
    assert_eq!(isolated.log(), ["before:one:value", "handle:one:value"]);

    let cancelled = scarlett
        .start(Workflow::new(vec![parity("late", "value", &log)]))
        .await?;
    assert!(scarlett.cancel_workflow(cancelled.id).await?);
    assert_eq!(isolated.count("jobs").await, 1);

    isolated.work(0).await;

    assert_eq!(status_of(cancelled.id).await, "cancelled");
    assert_eq!(isolated.count("jobs").await, 0);
    assert_eq!(isolated.count("failed_jobs").await, 0);
    assert_eq!(isolated.log(), ["before:one:value", "handle:one:value"]);

    Ok(())
}

async fn snapshot(flow: Uuid, unrelated: Uuid) -> Vec<Vec<String>> {
    let steps = format!("SELECT id FROM scarlett_steps WHERE workflow_id = '{flow}'");

    vec![
        rows_as_json(format!(
            "SELECT row_to_json(w)::text FROM scarlett_workflows w WHERE id = '{flow}'"
        ))
        .await,
        rows_as_json(format!(
            "SELECT row_to_json(s)::text FROM scarlett_steps s WHERE workflow_id = '{flow}'"
        ))
        .await,
        rows_as_json(format!(
            "SELECT row_to_json(f)::text FROM scarlett_failures f WHERE workflow_id = '{flow}' ORDER BY id"
        ))
        .await,
        rows_as_json(format!(
            "SELECT row_to_json(h)::text FROM scarlett_history h WHERE step_id IN ({steps}) ORDER BY id"
        ))
        .await,
        rows_as_json(format!(
            "SELECT row_to_json(d)::text FROM scarlett_deliveries d WHERE step_id IN ({steps}) ORDER BY id"
        ))
        .await,
        rows_as_json(format!(
            "SELECT row_to_json(s)::text FROM scarlett_steps s WHERE workflow_id = '{unrelated}'"
        ))
        .await,
    ]
}

async fn acknowledges_late_duplicate_deliveries_for_a_terminal_state_without_replay_or_new_failure_effects(
    app: &Application,
    state: StepState,
    mode: &str,
    status: &str,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(app).await;
    let scarlett = Scarlett::resolve().await?;
    let log = isolated.log_path.clone();

    let flow = scarlett
        .start(Workflow::new(vec![
            parity("terminal", mode, &log).input("value", "saved"),
        ]))
        .await?;
    ddl(format!("CREATE TABLE job_copy AS SELECT {JOB_COLUMNS} FROM jobs")).await;
    assert_eq!(isolated.count("job_copy").await, 1);
    assert_eq!(step(flow.id, "terminal").await.state, StepState::Queued);
    if state == StepState::Cancelled {
        assert!(scarlett.cancel_workflow(flow.id).await?);
    }

    isolated.work(0).await;

    let hooked = matches!(state, StepState::Failed | StepState::Stopped);
    let mut expected_log = Vec::new();
    if state != StepState::Cancelled {
        expected_log.push(format!("before:terminal:{mode}"));
    }
    if state == StepState::Completed {
        expected_log.push(format!("handle:terminal:{mode}"));
    }
    if hooked {
        expected_log.push(format!("failure:terminal:{mode}"));
    }
    assert_eq!(step(flow.id, "terminal").await.state, state);
    assert_eq!(status_of(flow.id).await, status);
    assert_eq!(workflow(flow.id).await.failures().await?.len(), usize::from(hooked));
    assert_eq!(isolated.log(), expected_log);
    assert_eq!(isolated.count("jobs").await, 0);
    assert_eq!(isolated.count("failed_jobs").await, 0);

    let unrelated = scarlett
        .start(Workflow::new(vec![
            parity("unrelated", "value", &log).queue("untouched"),
        ]))
        .await?;
    let before = snapshot(flow.id, unrelated.id).await;
    let untouched = "SELECT row_to_json(j)::text FROM jobs j WHERE queue = 'untouched'";
    let unrelated_job = rows_as_json(untouched.to_owned()).await;
    assert_eq!(unrelated_job.len(), 1);
    ddl(format!("INSERT INTO jobs ({JOB_COLUMNS}) SELECT {JOB_COLUMNS} FROM job_copy UNION ALL SELECT {JOB_COLUMNS} FROM job_copy")).await;
    assert_eq!(isolated.count("jobs WHERE queue = 'scarlett'").await, 2);

    isolated.work(0).await;

    assert_eq!(snapshot(flow.id, unrelated.id).await, before);
    assert_eq!(isolated.log(), expected_log);
    assert_eq!(isolated.count("jobs WHERE queue = 'scarlett'").await, 0);
    assert_eq!(isolated.count("failed_jobs").await, 0);
    assert_eq!(rows_as_json(untouched.to_owned()).await, unrelated_job);

    Ok(())
}

rows!(acknowledges_late_duplicate_deliveries_for_a_terminal_state_without_replay_or_new_failure_effects:
    acknowledges_late_duplicate_deliveries_for_a_completed_step_without_replay_or_new_failure_effects(StepState::Completed, "value", "completed"),
    acknowledges_late_duplicate_deliveries_for_a_cancelled_step_without_replay_or_new_failure_effects(StepState::Cancelled, "value", "cancelled"),
    acknowledges_late_duplicate_deliveries_for_a_failed_step_without_replay_or_new_failure_effects(StepState::Failed, "before-fail", "failed"),
    acknowledges_late_duplicate_deliveries_for_a_stopped_step_without_replay_or_new_failure_effects(StepState::Stopped, "before-stop", "failed"),
    acknowledges_late_duplicate_deliveries_for_a_skipped_step_without_replay_or_new_failure_effects(StepState::Skipped, "before-skip", "completed"),
);

#[laravel::test(app = crate::support::isolated)]
async fn completes_workflows_combining_before_skip_and_on_exception_complete_across_real_queue_work(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let log = isolated.log_path.clone();

    let flow = Scarlett::resolve()
        .await?
        .start(Workflow::new(vec![
            parity("skip-me", "before-skip", &log),
            parity("recover-me", "throw-resolve", &log)
                .stage(1)
                .input("value", "resolved-ok"),
            Node::of::<SimpleValue>("after")
                .stage(2)
                .input_from("value", "recover-me"),
        ]))
        .await?;

    isolated.work(0).await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step(flow.id, "skip-me").await.state, StepState::Skipped);
    assert_eq!(step(flow.id, "recover-me").await.state, StepState::Completed);
    let after = step(flow.id, "after").await;
    assert_eq!(after.state, StepState::Completed);
    assert_eq!(after.result, Some(json!("resolved-ok")));
    assert_eq!(
        isolated.log(),
        [
            "before:skip-me:before-skip",
            "before:recover-me:throw-resolve",
            "handle:recover-me:throw-resolve",
            "onException:recover-me:throw-resolve",
        ]
    );

    Ok(())
}

#[laravel::test(app = crate::support::isolated)]
async fn keeps_already_running_multi_stage_runtime_child_workflows_moving_under_cooldown_while_new_work_stays_held_in_real_queue_work(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let scarlett = Scarlett::resolve().await?;
    let log = isolated.log_path.clone();

    let active = scarlett
        .start(Workflow::new(vec![
            parity("root", "spawn-child", &log).input("value", "child-val"),
            Node::of::<SimpleValue>("after").stage(1).input_from("value", "root"),
        ]))
        .await?;
    isolated.work(1).await;
    assert_eq!(status_of(active.id).await, "running");
    assert_eq!(step(active.id, "root").await.state, StepState::WaitingForChildren);

    scarlett.cooldown().await?;
    let held = scarlett
        .start(Workflow::new(vec![
            Node::of::<SimpleValue>("held-root").input("value", "waited"),
        ]))
        .await?;
    assert_eq!(status_of(held.id).await, "held");

    isolated.work(0).await;

    assert_eq!(status_of(active.id).await, "completed");
    assert_eq!(step(active.id, "after").await.result, Some(json!("child-val")));
    assert_eq!(status_of(held.id).await, "held");
    assert_eq!(step(held.id, "held-root").await.state, StepState::Pending);

    scarlett.reopen().await?;
    isolated.work(0).await;

    assert_eq!(status_of(held.id).await, "completed");
    assert_eq!(step(held.id, "held-root").await.result, Some(json!("waited")));

    Ok(())
}

#[laravel::test(app = crate::support::isolated)]
async fn preserves_falsy_scalar_and_empty_array_from_result_values_across_parallel_stages_in_real_queue_work(
    app: Application,
) -> laravel::Result<()> {
    let isolated = Isolated::attach(&app).await;
    let value = |key: &str, value: serde_json::Value| {
        Node::of::<Parity>(key)
            .input("name", key)
            .input("mode", "value")
            .input("value", value)
    };

    let flow = Scarlett::resolve()
        .await?
        .start(Workflow::new(vec![
            value("zero", json!(0)),
            value("false-flag", json!(false)),
            value("empty-str", json!("")),
            value("empty-arr", json!([])),
            Node::of::<ParityJoin>("join")
                .stage(1)
                .input_from("zero", "zero")
                .input_from("flag", "false-flag")
                .input_from("emptyString", "empty-str")
                .input_from("emptyArray", "empty-arr"),
        ]))
        .await?;

    isolated.work(0).await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        step(flow.id, "join").await.result,
        Some(json!({ "zero": 0, "flag": false, "emptyString": "", "emptyArray": [] }))
    );

    Ok(())
}
