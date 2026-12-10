use std::collections::HashMap;

use async_trait::async_trait;
use laravel::db::{self, col};
use laravel::str::Uuid;
use laravel::time::Timestamp;

use crate::Scarlett;
use crate::clock;
use crate::failures;
use crate::jobs::{ExecuteFailure, ExecuteStep};
use crate::records::StepRecord;
use crate::state::Phase;

/// One message for a queue worker: run this attempt of a step, or of a failure hook.
#[derive(Debug, Clone, PartialEq)]
pub struct Dispatch {
    pub id: Uuid,
    pub attempt: Uuid,
    pub timeout: i64,
    pub connection: Option<String>,
    pub queue: String,
    pub available_at: Timestamp,
}

/// Hands attempts to the workers. The engine marks a delivery sent only when this returns `Ok`.
#[async_trait]
pub trait Transport: Send + Sync + 'static {
    async fn step(&self, dispatch: &Dispatch) -> laravel::Result<()>;
    async fn failure(&self, dispatch: &Dispatch) -> laravel::Result<()>;
}

/// Dispatches the engine's two queue jobs.
#[derive(Debug, Clone, Copy, Default)]
pub struct QueueTransport;

#[async_trait]
impl Transport for QueueTransport {
    async fn step(&self, dispatch: &Dispatch) -> laravel::Result<()> {
        let job = ExecuteStep {
            step_id: dispatch.id,
            attempt: dispatch.attempt,
            timeout: dispatch.timeout,
        };
        let pending = job
            .dispatch()
            .on_queue(dispatch.queue.clone())
            .delay(dispatch.available_at);

        match &dispatch.connection {
            Some(connection) => pending.on_connection(connection.clone()).await?,
            None => pending.await?,
        };

        Ok(())
    }

    async fn failure(&self, dispatch: &Dispatch) -> laravel::Result<()> {
        let job = ExecuteFailure {
            failure_id: dispatch.id,
            attempt: dispatch.attempt,
            timeout: dispatch.timeout,
        };
        let pending = job
            .dispatch()
            .on_queue(dispatch.queue.clone())
            .delay(dispatch.available_at);

        match &dispatch.connection {
            Some(connection) => pending.on_connection(connection.clone()).await?,
            None => pending.await?,
        };

        Ok(())
    }
}

/// Publish the workflows' unsent deliveries once the surrounding transaction has committed.
pub(crate) async fn after_commit(scarlett: &Scarlett, workflow_ids: Vec<Uuid>) -> laravel::Result<()> {
    let scarlett = scarlett.clone();

    db::after_commit(async move || {
        for workflow_id in workflow_ids {
            flush(&scarlett, workflow_id).await;
        }

        Ok(())
    })
    .await
}

/// Never fails: an unpublished delivery stays in the outbox and recovery sends it again.
pub(crate) async fn flush(scarlett: &Scarlett, workflow_id: Uuid) {
    if let Err(error) = publish(scarlett, workflow_id).await {
        tracing::error!(error = %error, workflow = %workflow_id, "Scarlett could not publish step deliveries");
    }

    failures::flush(scarlett, workflow_id).await;
}

async fn publish(scarlett: &Scarlett, workflow_id: Uuid) -> laravel::Result<()> {
    let pending = db::query!(
        "SELECT d.id, d.step_id, d.attempt FROM scarlett_deliveries d
         JOIN scarlett_steps s ON s.id = d.step_id
         WHERE s.workflow_id = {workflow_id} AND d.sent_at IS NULL AND s.attempt = d.attempt
         ORDER BY s.priority DESC, d.created_at, s.created_at, s.key"
    )
    .select_as::<(Uuid, Uuid, Uuid)>()
    .await?;

    let config = scarlett.config();
    let steps = load_steps(&pending).await?;

    for (delivery, step_id, attempt) in pending {
        let Some(step) = steps.get(&step_id) else {
            continue;
        };
        if step.attempt != Some(attempt) || step.state.phase() != Phase::Queued {
            continue;
        }
        let Some(available_at) = step.available_at else {
            continue;
        };

        let now = clock::now();
        let lease = clock::after(now, config.delivery_retry_seconds);
        let claimed = db::query!(
            "UPDATE scarlett_deliveries SET publishing_until = {lease}
             WHERE id = {delivery} AND sent_at IS NULL AND (publishing_until IS NULL OR publishing_until <= {now})"
        )
        .update()
        .await?;

        if claimed == 0 {
            continue;
        }

        let dispatch = Dispatch {
            id: step.id,
            attempt,
            timeout: step.execution_options(config).worker_timeout,
            connection: step.connection.clone(),
            queue: step.queue.clone(),
            available_at,
        };

        match scarlett.transport().step(&dispatch).await {
            Ok(()) => {
                let now = clock::now();

                db::query!(
                    "UPDATE scarlett_deliveries SET sent_at = {now}, publishing_until = NULL, updated_at = {now}
                     WHERE id = {delivery} AND publishing_until = {lease}"
                )
                .update()
                .await?;
            }
            Err(error) => {
                db::query!(
                    "UPDATE scarlett_deliveries SET publishing_until = NULL
                     WHERE id = {delivery} AND publishing_until = {lease}"
                )
                .update()
                .await?;

                tracing::error!(error = %error, step = %step.id, "Scarlett could not dispatch a step");
            }
        }
    }

    Ok(())
}

const STEP_LOAD_CHUNK_SIZE: usize = 500;

/// The steps of the pending deliveries, read in bounded batches and not one by one.
async fn load_steps(pending: &[(Uuid, Uuid, Uuid)]) -> laravel::Result<HashMap<Uuid, StepRecord>> {
    let mut ids: Vec<Uuid> = pending.iter().map(|(_, step_id, _)| *step_id).collect();
    ids.sort_unstable();
    ids.dedup();

    let mut steps = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(STEP_LOAD_CHUNK_SIZE) {
        let chunk = chunk.to_vec();
        let rows = db::query!("SELECT * FROM scarlett_steps WHERE id IN ({...chunk})")
            .select_as::<StepRecord>()
            .await?;
        steps.extend(rows.into_iter().map(|step| (step.id, step)));
    }

    Ok(steps)
}

/// The delivery of the step's current attempt, if nobody is publishing it and it was never sent or
/// was sent, and due, at least the delivery retry time ago.
pub(crate) async fn lock_replayable(scarlett: &Scarlett, step: &StepRecord) -> laravel::Result<Option<Uuid>> {
    let Some(attempt) = step.attempt else {
        return Ok(None);
    };
    let now = clock::now();
    let cutoff = clock::after(now, -scarlett.config().delivery_retry_seconds);

    db::table("scarlett_deliveries")
        .select(["id"])
        .filter(
            col("step_id").eq(step.id)
                & col("attempt").eq(attempt)
                & (col("publishing_until").is_null() | col("publishing_until").le(now))
                & (col("sent_at").is_null() | (col("sent_at").le(cutoff) & col("available_at").le(cutoff))),
        )
        .lock_for_update()
        .first::<Uuid>()
        .await
}
