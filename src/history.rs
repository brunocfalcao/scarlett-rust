use laravel::db::{self, col};
use laravel::str::Uuid;
use laravel::time::Timestamp;

use crate::Scarlett;
use crate::clock;
use crate::error::{RecordNotFound, invalid};
use crate::records::WorkflowRecord;

pub const DEFAULT_BATCH_SIZE: i64 = 100;

fn validate_batch_size(batch_size: i64) -> laravel::Result<()> {
    if batch_size < 1 {
        return Err(invalid("Retention batch size must be a positive integer."));
    }

    Ok(())
}

pub(crate) async fn archive(scarlett: &Scarlett, workflow_id: Uuid) -> laravel::Result<bool> {
    db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        let workflow = WorkflowRecord::lock(workflow_id)
            .await?
            .ok_or(RecordNotFound("WorkflowRecord"))?;

        archive_locked(&workflow).await
    })
    .await
}

pub(crate) async fn archive_before(scarlett: &Scarlett, before: Timestamp, batch_size: i64) -> laravel::Result<u64> {
    validate_batch_size(batch_size)?;

    let before = clock::truncate(before);
    let attempts = scarlett.config().attempts();
    let mut archived = 0;
    let mut last = Uuid::nil();

    loop {
        let candidates = db::query!(
            "SELECT id FROM scarlett_workflows
             WHERE archived_at IS NULL AND finished_at < {before} AND id > {last} ORDER BY id LIMIT {batch_size}"
        )
        .select_as::<Uuid>()
        .await?;

        let Some(next) = candidates.last().copied() else {
            break;
        };

        for candidate in candidates {
            let done = db::transaction_with_attempts(attempts, async move |_tx| {
                match WorkflowRecord::lock(candidate).await? {
                    Some(workflow) if workflow.finished_at.is_some_and(|finished_at| finished_at < before) => {
                        archive_locked(&workflow).await
                    }
                    _ => Ok(false),
                }
            })
            .await?;

            archived += u64::from(done);
        }

        last = next;
    }

    Ok(archived)
}

async fn archive_locked(workflow: &WorkflowRecord) -> laravel::Result<bool> {
    if workflow.archived_at.is_some() || !settled(workflow).await? {
        return Ok(false);
    }

    let now = clock::now();
    let id = workflow.id;

    db::query!("UPDATE scarlett_workflows SET archived_at = {now}, updated_at = {now} WHERE id = {id}")
        .update()
        .await?;

    Ok(true)
}

/// Delete workflows archived before `before`, with their steps, history, deliveries and failure hooks.
pub(crate) async fn purge(scarlett: &Scarlett, before: Timestamp, batch_size: i64) -> laravel::Result<u64> {
    validate_batch_size(batch_size)?;

    let before = clock::truncate(before);
    let attempts = scarlett.config().attempts();
    let mut removed = 0;
    let mut last = Uuid::nil();

    loop {
        let candidates = db::query!(
            "SELECT id FROM scarlett_workflows WHERE archived_at < {before} AND id > {last} ORDER BY id LIMIT {batch_size}"
        )
        .select_as::<Uuid>()
        .await?;

        let Some(next) = candidates.last().copied() else {
            break;
        };

        for candidate in candidates {
            let done = db::transaction_with_attempts(attempts, async move |_tx| {
                let Some(workflow) = WorkflowRecord::lock(candidate).await? else {
                    return Ok(false);
                };
                if !settled(&workflow).await? || !workflow.archived_at.is_some_and(|archived_at| archived_at < before) {
                    return Ok(false);
                }

                remove(workflow.id).await?;

                Ok(true)
            })
            .await?;

            removed += u64::from(done);
        }

        last = next;
    }

    Ok(removed)
}

pub(crate) async fn delete(scarlett: &Scarlett, workflow_id: Uuid, including_running: bool) -> laravel::Result<bool> {
    db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        let Some(workflow) = WorkflowRecord::lock(workflow_id).await? else {
            return Ok(false);
        };
        if !including_running && !settled(&workflow).await? {
            return Ok(false);
        }

        remove(workflow.id).await?;

        Ok(true)
    })
    .await
}

const STEP_DELETE_CHUNK_SIZE: usize = 500;

/// Children before parents: no foreign key cascades, so each table is emptied by hand. Step rows are
/// removed in bounded chunks so one very wide workflow never builds an unbounded statement.
async fn remove(workflow_id: Uuid) -> laravel::Result<()> {
    let step_ids: Vec<Uuid> = db::table("scarlett_steps")
        .select(["id"])
        .filter(col("workflow_id").eq(workflow_id))
        .order_by("id")
        .lock_for_update()
        .get()
        .await?;

    db::query!("DELETE FROM scarlett_failures WHERE workflow_id = {workflow_id}")
        .delete()
        .await?;

    for chunk in step_ids.chunks(STEP_DELETE_CHUNK_SIZE) {
        let chunk = chunk.to_vec();
        db::query!("DELETE FROM scarlett_history WHERE step_id IN ({...chunk})")
            .delete()
            .await?;
        db::query!("DELETE FROM scarlett_deliveries WHERE step_id IN ({...chunk})")
            .delete()
            .await?;
    }

    db::query!("DELETE FROM scarlett_steps WHERE workflow_id = {workflow_id}")
        .delete()
        .await?;
    db::query!("DELETE FROM scarlett_workflows WHERE id = {workflow_id}")
        .delete()
        .await?;

    Ok(())
}

/// Finished, every step settled, and no failure hook still owed.
async fn settled(workflow: &WorkflowRecord) -> laravel::Result<bool> {
    if workflow.finished_at.is_none() {
        return Ok(false);
    }

    let unfinished: Option<Uuid> = db::table("scarlett_failures")
        .select(["id"])
        .filter(col("workflow_id").eq(workflow.id) & col("status").is_in(["pending", "queued", "running"]))
        .lock_for_update()
        .first()
        .await?;

    if unfinished.is_some() {
        return Ok(false);
    }

    let states: Vec<crate::state::StepState> = db::table("scarlett_steps")
        .select(["state"])
        .filter(col("workflow_id").eq(workflow.id))
        .lock_for_update()
        .get()
        .await?;

    Ok(states.iter().all(|state| state.is_settled()))
}
