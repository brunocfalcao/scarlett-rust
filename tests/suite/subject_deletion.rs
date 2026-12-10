//! Port of tests/Feature/SubjectDeletionTest.php.

use std::sync::{Arc, Mutex};

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{
    Decision, DeliveryRecord, FailureRecord, HistoryRecord, Node, StepRecord, StepState, Subject, SubjectSlot,
    Workflow, WorkflowRecord,
};
use serde_json::json;

use crate::common::*;

fn about(key: &str, subject_id: &str) -> Workflow {
    Workflow::new(vec![ok(key)]).for_subject("document", subject_id)
}

/// Records the SQL of every query, lower-cased.
fn record_statements() -> Arc<Mutex<Vec<String>>> {
    let statements: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = Arc::clone(&statements);
    db::listen(move |query| {
        seen.lock().unwrap().push(
            query
                .sql
                .to_lowercase()
                .replace(['"', '`'], "")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" "),
        )
    });

    statements
}

fn step_reads(statements: &Mutex<Vec<String>>) -> Vec<String> {
    statements
        .lock()
        .unwrap()
        .iter()
        .filter(|sql| sql.contains("from scarlett_steps"))
        .cloned()
        .collect()
}

#[laravel::test(app = crate::common::create)]
async fn atomically_deletes_every_target_lane_and_history_while_leaving_guarded_subjects_unchanged(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let slot = SubjectSlot::new("document", "delete-me", "current")?;

    let active = scarlett
        .replace(slot.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![ok("active")])))
        })
        .await?
        .unwrap();
    let running = step(active.id, "active").await;
    let attempt = running.attempt.unwrap();
    scarlett.claim(running.id, attempt).await?;

    let mail = scarlett.start(about("mail", "delete-me")).await?;
    let done = scarlett.start(about("done", "delete-me")).await?;
    run_step(&scarlett, done.id, "done").await;
    assert!(scarlett.archive(done.id).await?);

    let failed = scarlett
        .start(
            Workflow::new(vec![
                Node::of::<FailureAware>("failure")
                    .input("name", "failure")
                    .input("mode", "fail"),
            ])
            .for_subject("document", "delete-me"),
        )
        .await?;
    run_step(&scarlett, failed.id, "failure").await;
    let failure = failure_of(failed.id, "failure").await.unwrap();
    scarlett.claim_failure(failure.id, failure.attempt.unwrap()).await?;
    let failure_context = scarlett.context(
        failed.id,
        failure.step_id,
        failure.attempt.unwrap(),
        0,
        Some(failure.id),
    );
    assert!(failure_context.is_current().await?);

    let guard = scarlett.start(about("guard", "keep-me")).await?;
    scarlett.cooldown().await?;
    let held = scarlett.start(about("held", "delete-me")).await?;
    assert_eq!(held.status, "held");

    let ids = [active.id, mail.id, done.id, failed.id, held.id];
    let mut step_ids = Vec::new();
    for id in ids {
        step_ids.extend(StepRecord::for_workflow(id).await?.into_iter().map(|step| step.id));
    }
    assert_eq!(step_ids.len(), 5);
    let slot_rows = async |id: String| -> laravel::Result<usize> {
        Ok(db::query!("SELECT id FROM scarlett_subject_slots WHERE id = {id}")
            .select_as::<String>()
            .await?
            .len())
    };
    assert_eq!(slot_rows(slot.id()).await?, 1);

    let (engine, guard_id) = (scarlett.clone(), guard.id);
    let deleted = scarlett
        .delete_subject(
            Subject::new("document", "delete-me")?,
            vec![Subject::new("document", "keep-me")?],
            async move |locked| {
                assert!(engine.is_current(running.id, attempt).await?);
                assert_eq!(locked.len(), 6);
                assert!(locked.iter().any(|locked| locked.workflow.id == guard_id));
                assert!(
                    locked
                        .iter()
                        .all(|locked| locked.steps.len() == 1 && locked.steps[0].workflow_id == locked.workflow.id)
                );

                Ok(true)
            },
        )
        .await?;
    assert!(deleted);

    for id in ids {
        assert!(WorkflowRecord::find(id).await?.is_none());
        assert!(StepRecord::for_workflow(id).await?.is_empty());
        assert!(FailureRecord::for_workflow(id).await?.is_empty());
    }
    assert_eq!(status_of(guard.id).await, "running");
    assert_eq!(step(guard.id, "guard").await.state, StepState::Queued);
    assert_eq!(scarlett.current(&slot).await?, None);
    assert_eq!(slot_rows(slot.id()).await?, 0);
    for step_id in step_ids {
        assert!(HistoryRecord::for_step(step_id).await?.is_empty());
        assert!(DeliveryRecord::for_step(step_id).await?.is_empty());
    }

    assert!(scarlett.claim(running.id, attempt).await?.is_none());
    assert!(!scarlett.decide(running.id, attempt, Decision::fail()).await?);
    assert!(
        !scarlett
            .while_current(running.id, attempt, || async {
                Err(laravel::Error::msg("Stale write"))
            })
            .await?
    );
    assert!(
        !failure_context
            .while_current(|| async { Err(laravel::Error::msg("Stale hook")) })
            .await?
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rolls_back_callback_writes_on_veto_or_error_before_revoking_anything(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    for outcome in ["false", "error"] {
        let subject_id = format!("veto-me-{outcome}");
        let slot = SubjectSlot::new("document", subject_id.clone(), "current")?;
        let flow = scarlett
            .replace(slot.clone(), async |_previous| {
                Ok(Some(Workflow::new(vec![ok("active")])))
            })
            .await?
            .unwrap();
        let running = step(flow.id, "active").await;
        let attempt = running.attempt.unwrap();
        scarlett.claim(running.id, attempt).await?;
        let metadata = workflow(flow.id).await.metadata;

        let result = scarlett
            .delete_subject(Subject::new("document", subject_id)?, Vec::new(), async move |locked| {
                assert_eq!(locked.len(), 1);
                let id = locked[0].workflow.id;
                let marked = json!({ "must_rollback": true });
                db::query!("UPDATE scarlett_workflows SET metadata = {marked} WHERE id = {id}")
                    .update()
                    .await?;

                if outcome == "error" {
                    return Err(laravel::Error::msg("Consumer veto"));
                }

                Ok(false)
            })
            .await;

        match outcome {
            "error" => assert_eq!(result.unwrap_err().to_string(), "Consumer veto"),
            _ => assert!(!result?),
        }
        assert!(scarlett.is_current(running.id, attempt).await?, "{outcome}");
        assert_eq!(scarlett.current(&slot).await?, Some(flow.id), "{outcome}");
        assert_eq!(workflow(flow.id).await.metadata, metadata, "{outcome}");
        assert_eq!(status_of(flow.id).await, "running", "{outcome}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn can_veto_from_a_related_subjects_running_step_without_revoking_that_subject(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let target = scarlett.start(about("target", "target")).await?;
    let guard = scarlett.start(about("send", "guard")).await?;
    let sending = step(guard.id, "send").await;
    scarlett.claim(sending.id, sending.attempt.unwrap()).await?;

    let deleted = scarlett
        .delete_subject(
            Subject::new("document", "target")?,
            vec![Subject::new("document", "guard")?],
            async |locked| {
                Ok(!locked
                    .iter()
                    .any(|locked| locked.steps.iter().any(|step| step.state == StepState::Running)))
            },
        )
        .await?;

    assert!(!deleted);
    assert_eq!(status_of(target.id).await, "running");
    assert!(scarlett.is_current(sending.id, sending.attempt.unwrap()).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_the_callback_for_empty_subjects_and_restores_deletion_when_an_outer_transaction_rolls_back(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let called = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&called);
    let deleted = scarlett
        .delete_subject(Subject::new("document", "empty")?, Vec::new(), async move |locked| {
            *seen.lock().unwrap() = Some(locked.len());

            Ok(true)
        })
        .await?;
    assert!(deleted);
    assert_eq!(*called.lock().unwrap(), Some(0));

    let slot = SubjectSlot::new("document", "outer", "current")?;
    let flow = scarlett
        .replace(slot.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![ok("target")])))
        })
        .await?
        .unwrap();

    let (engine, inner_slot) = (scarlett.clone(), slot.clone());
    let outcome: laravel::Result<()> = db::transaction(async move |_tx| {
        assert!(
            engine
                .delete_subject(Subject::new("document", "outer")?, Vec::new(), async |_locked| Ok(true))
                .await?
        );
        assert_eq!(engine.current(&inner_slot).await?, None);

        Err(laravel::Error::msg("outer rollback"))
    })
    .await;

    assert_eq!(outcome.unwrap_err().to_string(), "outer rollback");
    assert_eq!(scarlett.current(&slot).await?, Some(flow.id));
    assert_eq!(status_of(flow.id).await, "running");

    Ok(())
}

async fn delete_many(count: usize, subject_id: &'static str, expected_reads: usize) -> laravel::Result<()> {
    let scarlett = scarlett();
    let mut flows: Vec<Uuid> = Vec::new();
    for index in 1..=count {
        flows.push(scarlett.start(about(&format!("batch-{index}"), subject_id)).await?.id);
    }

    let statements = record_statements();
    let reads_before_callback = Arc::new(Mutex::new(None));
    let (seen, log) = (Arc::clone(&reads_before_callback), Arc::clone(&statements));
    let deleted = scarlett
        .delete_subject(Subject::new("document", subject_id)?, Vec::new(), async move |locked| {
            *seen.lock().unwrap() = Some(step_reads(&log).len());
            assert_eq!(locked.len(), count);
            assert!(
                locked
                    .iter()
                    .all(|locked| locked.steps.len() == 1 && locked.steps[0].workflow_id == locked.workflow.id)
            );
            assert!(locked.windows(2).all(|pair| pair[0].workflow.id < pair[1].workflow.id));

            Ok(true)
        })
        .await?;

    assert!(deleted);
    assert_eq!(*reads_before_callback.lock().unwrap(), Some(expected_reads));
    let first_read = step_reads(&statements).into_iter().next().unwrap();
    assert!(
        first_read.contains("order by workflow_id asc, id asc") || first_read.contains("order by workflow_id, id"),
        "{first_read}"
    );
    if !is_sqlite() {
        assert!(first_read.ends_with("for update"), "{first_read}");
    }
    for id in flows {
        assert!(WorkflowRecord::find(id).await?.is_none());
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn locks_every_retained_workflow_step_set_in_one_batched_read_before_the_consumer_callback_runs(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();

    delete_many(4, "batch-delete", 1).await
}

#[laravel::test(app = crate::common::create)]
async fn reads_step_locks_in_bounded_batches_of_workflows_keeping_one_lock_order_across_batches(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();

    delete_many(501, "bulk-delete", 2).await
}

#[laravel::test(app = crate::common::create)]
async fn does_not_issue_a_slot_delete_when_the_subject_has_no_slot_pointers(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let statements = record_statements();
    assert!(
        scarlett
            .delete_subject(Subject::new("document", "nothing-here")?, Vec::new(), async |_locked| {
                Ok(true)
            })
            .await?
    );

    let slot_deletes = statements
        .lock()
        .unwrap()
        .iter()
        .filter(|sql| sql.starts_with("delete from scarlett_subject_slots"))
        .count();
    assert_eq!(slot_deletes, 0);

    // With a slot pointer the delete is issued once.
    let slot = SubjectSlot::new("document", "has-slot", "current")?;
    scarlett
        .replace(slot.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![ok("slotted")])))
        })
        .await?;
    statements.lock().unwrap().clear();
    assert!(
        scarlett
            .delete_subject(Subject::new("document", "has-slot")?, Vec::new(), async |_locked| Ok(
                true
            ))
            .await?
    );

    let slot_deletes = statements
        .lock()
        .unwrap()
        .iter()
        .filter(|sql| sql.starts_with("delete from scarlett_subject_slots"))
        .count();
    assert_eq!(slot_deletes, 1);
    assert_eq!(scarlett.current(&slot).await?, None);

    Ok(())
}
