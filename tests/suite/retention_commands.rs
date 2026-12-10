//! Port of tests/Feature/RetentionCommandsTest.php.

use std::sync::{Arc, Mutex};

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{FailureRecord, FailureStatus, Node, Scarlett, StepRecord, Workflow, WorkflowRecord, clock};

use crate::common::*;

/// A one-step workflow run to completion.
async fn finished(scarlett: &Scarlett, key: &str) -> WorkflowRecord {
    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<Echo>(key)]))
        .await
        .unwrap();
    run_step(scarlett, flow.id, key).await;
    assert_eq!(status_of(flow.id).await, "completed");

    flow
}

async fn failing(scarlett: &Scarlett) -> WorkflowRecord {
    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("failure")
                .input("name", "failure")
                .input("mode", "fail"),
        ]))
        .await
        .unwrap();
    run_step(scarlett, flow.id, "failure").await;

    flow
}

async fn mark_archived(id: Uuid, at: Timestamp) {
    db::query!("UPDATE scarlett_workflows SET archived_at = {at} WHERE id = {id}")
        .update()
        .await
        .unwrap();
}

async fn archives_old_settled_workflows(app: Application, unit: &str, age: i64) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let mut old = Vec::new();
    for index in 1..=3 {
        old.push(finished(&scarlett, &format!("old-{index}")).await);
    }
    let active = scarlett.start(Workflow::new(vec![ok("active")])).await?;
    let failure = failing(&scarlett).await;

    app.travel(1.seconds());
    let boundary = scarlett.start(Workflow::new(vec![ok("boundary")])).await?;
    run_step(&scarlett, boundary.id, "boundary").await;
    scarlett.cooldown().await?;
    let held = scarlett.start(Workflow::new(vec![ok("held")])).await?;

    if unit == "minutes" {
        app.travel(age.minutes());
    } else {
        app.travel((age * 24).hours());
    }
    for flow in &old {
        assert_eq!(workflow(flow.id).await.archived_at, None);
    }

    let age_option = format!("--{unit}={age}");
    let archived = app
        .command_args(["scarlett:archive", age_option.as_str(), "--batch=1"])
        .await;
    archived.assert_successful();
    archived.assert_error_output_contains("Archived 3 workflow(s).");

    let archived_at = clock::now();
    for flow in &old {
        assert_eq!(workflow(flow.id).await.archived_at, Some(archived_at));
    }
    for flow in [&active, &failure, &held, &boundary] {
        assert_eq!(workflow(flow.id).await.archived_at, None);
    }

    let again = app.command_args(["scarlett:archive", age_option.as_str()]).await;
    again.assert_successful();
    again.assert_error_output_contains("Archived 0 workflow(s).");

    app.travel(24.hours());
    assert!(!scarlett.archive(old[0].id).await?);
    assert_eq!(workflow(old[0].id).await.archived_at, Some(archived_at));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn archives_old_settled_workflows_across_batches_without_restarting_retention_or_touching_live_work_minutes(
    app: Application,
) -> laravel::Result<()> {
    archives_old_settled_workflows(app, "minutes", 5).await
}

#[laravel::test(app = crate::common::create)]
async fn archives_old_settled_workflows_across_batches_without_restarting_retention_or_touching_live_work_days(
    app: Application,
) -> laravel::Result<()> {
    archives_old_settled_workflows(app, "days", 1).await
}

#[laravel::test(app = crate::common::create)]
async fn purges_only_old_archived_settled_workflows_across_batches_and_safely_repeats(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let mut old = Vec::new();
    for index in 1..=3 {
        let flow = finished(&scarlett, &format!("old-{index}")).await;
        assert!(scarlett.archive(flow.id).await?);
        old.push(flow);
    }
    let unarchived = finished(&scarlett, "unarchived").await;

    let active = scarlett.start(Workflow::new(vec![ok("active")])).await?;
    mark_archived(active.id, clock::now()).await;
    let failure = failing(&scarlett).await;
    mark_archived(failure.id, clock::now()).await;

    app.travel(1.seconds());
    let boundary = scarlett.start(Workflow::new(vec![ok("boundary")])).await?;
    run_step(&scarlett, boundary.id, "boundary").await;
    assert!(scarlett.archive(boundary.id).await?);

    app.travel((30 * 24).hours());
    for flow in &old {
        assert_eq!(status_of(flow.id).await, "completed");
    }

    let purged = app.command_args(["scarlett:purge", "--days=30", "--batch=1"]).await;
    purged.assert_successful();
    purged.assert_error_output_contains("Purged 3 workflow(s).");

    for flow in &old {
        assert!(WorkflowRecord::find(flow.id).await?.is_none());
        assert!(StepRecord::for_workflow(flow.id).await?.is_empty());
    }
    assert_eq!(status_of(active.id).await, "running");
    let owed = FailureRecord::for_workflow(failure.id)
        .await?
        .into_iter()
        .filter(|hook| {
            matches!(
                hook.status,
                FailureStatus::Pending | FailureStatus::Queued | FailureStatus::Running
            )
        })
        .count();
    assert_eq!(owed, 1);
    assert_eq!(workflow(unarchived.id).await.archived_at, None);
    assert_eq!(status_of(boundary.id).await, "completed");

    let again = app.command_args(["scarlett:purge", "--days=30"]).await;
    again.assert_successful();
    again.assert_error_output_contains("Purged 0 workflow(s).");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn accepts_explicit_zero_ages_and_either_unit_for_empty_retention_runs(app: Application) -> laravel::Result<()> {
    for command in ["scarlett:archive", "scarlett:purge"] {
        for option in ["--minutes=0", "--days=1"] {
            app.command_args([command, option]).await.assert_successful();
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_invalid_retention_options_before_changing_history(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<Echo>("preserved")]))
        .await?;
    let year = 365 * 86_400 * 1_000_000_i64;
    let (id, now) = (flow.id, clock::now().as_microsecond());
    let (finished_at, archived_at) = (
        Timestamp::from_microsecond(now - 2 * year).unwrap(),
        Timestamp::from_microsecond(now - year).unwrap(),
    );
    db::query!(
        "UPDATE scarlett_workflows SET finished_at = {finished_at}, archived_at = {archived_at} WHERE id = {id}"
    )
    .update()
    .await?;
    let before = workflow(id).await;
    let before_steps = StepRecord::for_workflow(id).await?;

    let int_max = i64::MAX.to_string();
    let cases: Vec<(&str, Vec<&str>)> = vec![
        ("missing age", vec![]),
        ("both ages", vec!["--minutes=5", "--days=1"]),
        ("negative age", vec!["--days=-1"]),
        ("fractional age", vec!["--minutes=1.5"]),
        ("invalid age", vec!["--days=old"]),
        ("overflow age", vec!["--days=999999999999999999999999"]),
        ("unrepresentable date", vec!["--days", int_max.as_str()]),
        ("zero batch", vec!["--days=1", "--batch=0"]),
        ("invalid batch", vec!["--days=1", "--batch=many"]),
    ];

    for command in ["scarlett:archive", "scarlett:purge"] {
        for (name, options) in &cases {
            let mut arguments = vec![command];
            arguments.extend(options.iter().copied());

            app.command_args(arguments).await.assert_exit_code(2);

            assert_eq!(workflow(id).await, before, "{command} {name}");
            assert_eq!(StepRecord::for_workflow(id).await?, before_steps, "{command} {name}");
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn retries_retention_transactions_after_a_transient_concurrency_error_within_the_configured_attempts(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let day = 86_400 * 1_000_000_i64;

    for operation in ["archive", "archive before", "purge", "delete"] {
        for inject in [false, true] {
            if inject && !is_postgres() {
                continue;
            }
            let flow = finished(&scarlett, "old").await;
            if operation == "purge" {
                assert!(scarlett.archive(flow.id).await?);
            }

            let trigger = format!("refuse_{}_{inject}", operation.replace(' ', "_"));
            let event = if matches!(operation, "purge" | "delete") {
                "DELETE"
            } else {
                "UPDATE"
            };
            if inject {
                refuse_row_changes(&trigger, "scarlett_workflows", event, 1, "40001").await;
            }

            let later = |amount: i64| Timestamp::from_microsecond(clock::now().as_microsecond() + amount).unwrap();
            let done = match operation {
                "archive" => u64::from(scarlett.archive(flow.id).await?),
                "archive before" => scarlett.archive_before(later(60_000_000), 1).await?,
                "purge" => scarlett.purge(later(day), 1).await?,
                _ => u64::from(scarlett.delete(flow.id, false).await?),
            };

            assert_eq!(done, 1, "{operation} inject {inject}");
            if inject {
                assert_eq!(trigger_calls(&trigger).await, 2, "{operation}");
                drop_trigger(&trigger, "scarlett_workflows").await;
            }
            match operation {
                "archive" | "archive before" => {
                    assert!(workflow(flow.id).await.archived_at.is_some(), "{operation}")
                }
                _ => assert!(WorkflowRecord::find(flow.id).await?.is_none(), "{operation}"),
            }

            // Leave nothing behind for the next case to archive or purge.
            scarlett.delete(flow.id, true).await?;
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn reads_only_the_retention_columns_it_decides_on_and_removes_large_step_sets_in_bounded_chunks(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let done = finished(&scarlett, "old").await;

    let statements: Arc<Mutex<Vec<(String, usize)>>> = Arc::default();
    let seen = Arc::clone(&statements);
    db::listen(move |query| {
        let sql = query
            .sql
            .to_lowercase()
            .replace(['"', '`'], "")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        seen.lock().unwrap().push((sql, query.bindings.len()));
    });
    let take = |statements: &Mutex<Vec<(String, usize)>>| std::mem::take(&mut *statements.lock().unwrap());

    assert!(scarlett.archive(done.id).await?);
    let step_reads: Vec<String> = take(&statements)
        .into_iter()
        .map(|(sql, _)| sql)
        .filter(|sql| sql.contains("from scarlett_steps"))
        .collect();
    assert!(!step_reads.is_empty());
    for sql in &step_reads {
        assert!(sql.starts_with("select state from scarlett_steps"), "{sql}");
    }

    let tomorrow = Timestamp::from_microsecond(clock::now().as_microsecond() + 86_400 * 1_000_000).unwrap();
    assert_eq!(scarlett.purge(tomorrow, 1).await?, 1);
    let candidate_reads: Vec<String> = take(&statements)
        .into_iter()
        .map(|(sql, _)| sql)
        .filter(|sql| sql.contains("from scarlett_workflows where archived_at <"))
        .collect();
    assert!(!candidate_reads.is_empty());
    for sql in &candidate_reads {
        assert!(sql.starts_with("select id from scarlett_workflows"), "{sql}");
    }

    let nodes: Vec<Node> = (1..=501)
        .map(|index| Node::of::<Echo>(format!("step-{index}")))
        .collect();
    let wide = scarlett.start(Workflow::new(nodes)).await?;
    take(&statements);

    assert!(scarlett.delete(wide.id, true).await?);

    let deletes = take(&statements);
    for table in ["scarlett_history", "scarlett_deliveries"] {
        let bindings: Vec<usize> = deletes
            .iter()
            .filter(|(sql, _)| sql.starts_with(&format!("delete from {table}")))
            .map(|(_, bindings)| *bindings)
            .collect();
        assert_eq!(bindings, vec![500, 1], "{table}");
    }
    assert!(WorkflowRecord::find(wide.id).await?.is_none());
    assert!(StepRecord::for_workflow(wide.id).await?.is_empty());

    Ok(())
}
