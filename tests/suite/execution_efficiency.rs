//! Port of tests/Feature/ExecutionEfficiencyTest.php. Query shapes are read from the statements the
//! application sends.

use laravel::db::{self, Driver};
use laravel::queue;
use laravel::str;
use laravel::testing::prelude::*;
use scarlett::{ExecuteStep, FailureStatus, Node, Workflow, clock};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::common::*;

fn steps(prefix: &str, count: usize) -> Vec<Node> {
    (1..=count).map(|index| ok(&format!("{prefix}-{index}"))).collect()
}

fn mentioning<'a>(statements: &'a [String], needle: &str) -> Vec<&'a String> {
    statements.iter().filter(|sql| sql.contains(needle)).collect()
}

#[laravel::test(app = crate::common::create)]
async fn does_not_reload_sibling_steps_for_a_heartbeat_or_guarded_consumer_write(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let flow = scarlett.start(Workflow::new(steps("step", 40))).await?;
    let first = step(flow.id, "step-1").await;
    let attempt = first.attempt.unwrap();
    scarlett.claim(first.id, attempt).await?;

    let driver = db::default_connection()?.driver();
    let one_step_only = |statements: &[String]| {
        let reads = mentioning(statements, "from scarlett_steps");
        assert_eq!(reads.len(), 2, "{reads:?}");
        assert!(
            reads[0].starts_with("select workflow_id from scarlett_steps where id = "),
            "{}",
            reads[0]
        );
        assert!(
            reads[1].starts_with("select * from scarlett_steps where (id = ")
                || reads[1].starts_with("select * from scarlett_steps where id = "),
            "{}",
            reads[1]
        );
        if driver != Driver::Sqlite {
            assert!(reads[1].ends_with("for update"), "{}", reads[1]);
        }
    };

    log.start();
    assert!(scarlett.heartbeat(first.id, attempt).await?);
    one_step_only(&log.stop());

    let writes = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&writes);
    log.start();
    let written = scarlett
        .while_current(first.id, attempt, move || {
            let counted = Arc::clone(&counted);

            async move {
                counted.fetch_add(1, Ordering::SeqCst);

                Ok(())
            }
        })
        .await?;
    one_step_only(&log.stop());

    assert!(written);
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    assert_eq!(status_of(flow.id).await, "running");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn restricts_recovery_candidates_to_indexed_active_states(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let flow = scarlett.start(Workflow::new(vec![ok("done")])).await?;
    run_step(&scarlett, flow.id, "done").await;

    log.start();
    assert!(!scarlett.stalled(None).await?);
    let statements = log.stop();

    let scans = mentioning(&statements, "scarlett_steps");
    assert_eq!(scans.len(), 1, "{scans:?}");
    assert!(scans[0].contains("s.state = 'running'"), "{}", scans[0]);
    assert!(scans[0].contains("s.state = 'queued'"), "{}", scans[0]);
    assert!(scans[0].contains("w.status = 'running'"), "{}", scans[0]);
    assert!(!scans[0].contains("completed"), "{}", scans[0]);

    match db::default_connection()?.driver() {
        Driver::Postgres => {
            let state_index = db::query!(
                "SELECT indexdef FROM pg_indexes
                 WHERE schemaname = current_schema() AND tablename = 'scarlett_steps' AND indexname = 'scarlett_steps_state_index'"
            )
            .select_one_as::<String>()
            .await?;
            assert_eq!(
                state_index.as_deref(),
                Some("CREATE INDEX scarlett_steps_state_index ON public.scarlett_steps USING btree (state)")
            );
        }
        Driver::MySql | Driver::MariaDb => {
            let count = db::query!(
                "SELECT count(*) FROM information_schema.statistics
                 WHERE table_schema = DATABASE() AND table_name = 'scarlett_steps' AND index_name = 'scarlett_steps_state_index'"
            )
            .select_one_as::<i64>()
            .await?;
            assert_eq!(count, Some(1));
        }
        Driver::Sqlite => {
            let found = db::query!(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'scarlett_steps' AND name = 'scarlett_steps_state_index'"
            )
            .select_one_as::<String>()
            .await?;
            assert_eq!(found.as_deref(), Some("scarlett_steps_state_index"));
        }
    }
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn loads_publication_steps_in_one_batch_and_excludes_obsolete_deliveries(
    _app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let flow = scarlett.start(Workflow::new(steps("delivery", 5))).await?;
    let workflow_id = flow.id;
    db::query!(
        "UPDATE scarlett_deliveries SET sent_at = NULL
         WHERE step_id IN (SELECT id FROM scarlett_steps WHERE workflow_id = {workflow_id})"
    )
    .update()
    .await?;

    let (id, obsolete, now) = (str::uuid(), str::uuid(), clock::now());
    let first = step(flow.id, "delivery-1").await.id;
    db::query!(
        "INSERT INTO scarlett_deliveries (id, step_id, attempt, available_at, sent_at, created_at, updated_at)
         VALUES ({id}, {first}, {obsolete}, {now}, NULL, {now}, {now})"
    )
    .insert()
    .await?;

    log.start();
    scarlett.flush(flow.id).await;
    let statements = log.stop();

    let lookups: Vec<&String> = statements
        .iter()
        .filter(|sql| sql.starts_with("select * from scarlett_steps"))
        .collect();
    assert_eq!(lookups.len(), 1, "{lookups:?}");
    assert!(
        lookups[0].starts_with("select * from scarlett_steps where id in ("),
        "{}",
        lookups[0]
    );

    let pushed = fake.pushed::<ExecuteStep>();
    assert_eq!(pushed.len(), 10);
    assert!(pushed.iter().all(|job| job.job().attempt != obsolete));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_the_recovery_scan_query_count_flat_as_queued_steps_wait_on_recent_deliveries(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let log = QueryLog::install();

    scarlett.start(Workflow::new(steps("first", 2))).await?;
    log.start();
    assert!(!scarlett.stalled(None).await?);
    let with_two_queued_steps = log.stop().len();

    scarlett.start(Workflow::new(steps("second", 8))).await?;
    log.start();
    assert!(!scarlett.stalled(None).await?);
    let with_ten_queued_steps = log.stop().len();

    assert_eq!(with_two_queued_steps, 2);
    assert_eq!(with_ten_queued_steps, with_two_queued_steps);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn reads_the_workflow_row_once_per_saved_action_and_once_per_finish(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let a = step(flow.id, "a").await;
    let attempt = a.attempt.unwrap();
    scarlett.claim(a.id, attempt).await?;

    log.start();
    assert!(scarlett.save_action(a.id, attempt, json!(false)).await?);
    let save_reads = mentioning(&log.stop(), "from scarlett_workflows").len();

    log.start();
    assert!(scarlett.finish(a.id, attempt).await?);
    let finish_reads = mentioning(&log.stop(), "from scarlett_workflows").len();

    assert_eq!(save_reads, 1);
    assert_eq!(finish_reads, 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_reload_failure_hooks_that_the_advance_pass_already_loaded_when_a_workflow_completes(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let a = step(flow.id, "a").await;
    let attempt = a.attempt.unwrap();
    scarlett.claim(a.id, attempt).await?;
    assert!(scarlett.save_action(a.id, attempt, json!(false)).await?);

    log.start();
    assert!(scarlett.finish(a.id, attempt).await?);
    let statements = log.stop();
    let failure_reads = mentioning(&statements, "from scarlett_failures");

    assert_eq!(status_of(flow.id).await, "completed");
    // One read by the pass that settles the workflow, one by the publication of unsent hooks.
    assert_eq!(failure_reads.len(), 2, "{failure_reads:?}");

    Ok(())
}

/// PHP inspects the private descendant walk through reflection. Here the same walk is observed from
/// outside: an owner's hook waits for a hook two levels below it, past a child that has no hook.
#[laravel::test(app = crate::common::create)]
async fn walks_failure_descendants_through_the_indexed_parent_map(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let aware = |key: &str| Node::of::<FailureAware>(key).input("name", key);

    let flow = scarlett
        .start(Workflow::new(vec![
            aware("root"),
            ok("child").parent("root"),
            aware("leaf").parent("child").input("mode", "fail"),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "root").await;
    run_step(&scarlett, id, "child").await;
    run_step(&scarlett, id, "leaf").await;

    assert_eq!(
        states_of(id).await,
        states([("child", "failed"), ("leaf", "failed"), ("root", "failed")])
    );
    assert!(failure_of(id, "child").await.is_none());
    let status = async |key: &str| failure_of(id, key).await.unwrap().status;
    assert_eq!(status("leaf").await, FailureStatus::Queued);
    assert_eq!(
        status("root").await,
        FailureStatus::Pending,
        "the leaf's hook has not run yet"
    );

    run_failure(&scarlett, id, "leaf").await;
    assert_eq!(status("leaf").await, FailureStatus::Completed);
    assert_eq!(status("root").await, FailureStatus::Queued);

    run_failure(&scarlett, id, "root").await;
    assert_eq!(status("root").await, FailureStatus::Completed);
    assert_eq!(status_of(id).await, "failed");

    Ok(())
}
