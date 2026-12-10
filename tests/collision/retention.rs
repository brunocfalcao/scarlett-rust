//! Port of tests/Collision/RetentionTest.php.

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{FailureStatus, Node, Workflow, clock};

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

const DAY: i64 = 86_400;

async fn protects_newly_committed_failure_handlers_inside_an_older_transaction_snapshot(
    app: &Application,
    purge: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("failure")
                .input("name", "failure")
                .input("mode", "fail"),
        ]))
        .await?;
    let workflow_id = flow.id;
    if purge {
        let archived = clock::after(clock::now(), -31 * DAY);
        db::query!("UPDATE scarlett_workflows SET archived_at = {archived} WHERE id = {workflow_id}")
            .update()
            .await?;
    }
    let (runner, retention) = (scarlett.clone(), scarlett.clone());

    let removed = harness::outer_transaction(
        operation(async move {
            assert_eq!(workflow(workflow_id).await.failures().await?.len(), 0);

            Ok(())
        }),
        operation(async move {
            run_step(&runner, workflow_id, "failure").await;

            Ok(())
        }),
        operation(async move {
            if purge {
                retention.purge(clock::after(clock::now(), -30 * DAY), 100).await
            } else {
                Ok(u64::from(retention.archive(workflow_id).await?))
            }
        }),
        true,
    )
    .await?;

    assert_eq!(removed, 0);
    assert_eq!(status_of(flow.id).await, "running");
    let unfinished = workflow(flow.id)
        .await
        .failures()
        .await?
        .into_iter()
        .filter(|failure| {
            matches!(
                failure.status,
                FailureStatus::Pending | FailureStatus::Queued | FailureStatus::Running
            )
        })
        .count();
    assert_eq!(unfinished, 1);

    Ok(())
}

cases!(protects_newly_committed_failure_handlers_inside_an_older_transaction_snapshot:
    protects_newly_committed_failure_handlers_from_an_archive_inside_an_older_transaction_snapshot(false),
    protects_newly_committed_failure_handlers_from_a_purge_inside_an_older_transaction_snapshot(true),
);

async fn serializes_overlapping_retention_commands_and_counts_each_eligible_workflow_once(
    app: &Application,
    purge: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("done")])).await?;
    run_step(&scarlett, flow.id, "done").await;
    let (workflow_id, old) = (flow.id, clock::after(clock::now(), -31 * DAY));
    db::query!("UPDATE scarlett_workflows SET finished_at = {old} WHERE id = {workflow_id}")
        .update()
        .await?;
    if purge {
        db::query!("UPDATE scarlett_workflows SET archived_at = {old} WHERE id = {workflow_id}")
            .update()
            .await?;
    }
    let active = scarlett.start(Workflow::new(vec![ok("active")])).await?;

    // What scarlett:archive and scarlett:purge run for --days=30 --batch=1.
    let call = || {
        let scarlett = scarlett.clone();

        operation(async move {
            let cutoff = clock::after(clock::now(), -30 * DAY);

            if purge {
                scarlett.purge(cutoff, 1).await
            } else {
                scarlett.archive_before(cutoff, 1).await
            }
        })
    };
    let mut counts = race(Lock::Workflow(flow.id), vec![call(), call()]).await?;
    counts.sort_unstable();

    assert_eq!(counts, vec![0, 1]);
    if purge {
        assert!(!harness::workflow_exists(flow.id).await);
    } else {
        let archived = workflow(flow.id).await.archived_at.unwrap();
        assert!(archived > clock::after(clock::now(), -DAY));
    }
    let kept = workflow(active.id).await;
    assert_eq!(kept.status, "running");
    assert!(kept.archived_at.is_none());

    Ok(())
}

cases!(serializes_overlapping_retention_commands_and_counts_each_eligible_workflow_once:
    serializes_overlapping_archive_commands_and_counts_each_eligible_workflow_once(false),
    serializes_overlapping_purge_commands_and_counts_each_eligible_workflow_once(true),
);
