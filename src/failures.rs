use std::collections::HashMap;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use laravel::db::{self, values};
use laravel::str::{self, Uuid};
use serde_json::json;

use crate::Scarlett;
use crate::clock;
use crate::delivery::{self, Dispatch};
use crate::engine;
use crate::error::{StepPanicked, describe, panic_message};
use crate::inputs;
use crate::records::{FailureRecord, StepRecord, WorkflowRecord};
use crate::state::{FailureCause, FailureStatus};
use crate::step::{Context, Failure, GuardedWrite};

/// Remember that a failed or stopped step owes its failure hook. One hook per step, whatever happens
/// to the step afterwards.
pub(crate) async fn register(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    step: &StepRecord,
    cause: FailureCause,
    reason: Option<&str>,
) -> laravel::Result<()> {
    let handles_failure = scarlett
        .step_type(&step.class)
        .is_none_or(|step_type| step_type.handles_failure);
    if !handles_failure {
        return Ok(());
    }

    let id = str::uuid();
    let now = clock::now();
    let cause = cause.as_str();
    let status = FailureStatus::Pending.as_str();
    let snapshot = json!({
        "key": step.key,
        "class": step.class,
        "inputs": step.inputs,
        "subject_type": workflow.subject_type,
        "subject_id": workflow.subject_id,
        "metadata": workflow.metadata,
    });

    db::table("scarlett_failures")
        .insert_or_ignore(values! {
            id: id,
            workflow_id: step.workflow_id,
            step_id: step.id,
            cause: cause,
            reason: reason,
            status: status,
            snapshot: snapshot,
            created_at: now,
            updated_at: now,
        })
        .await?;

    Ok(())
}

/// Queue each pending hook whose step has nothing left running beneath it, so a child's hook always
/// runs before its parent's. Returns whether any hook is still unfinished.
pub(crate) async fn advance(workflow: &WorkflowRecord, steps: &[StepRecord]) -> laravel::Result<bool> {
    let mut failures = FailureRecord::lock_for_workflow(workflow.id).await?;
    if failures.is_empty() {
        return Ok(false);
    }

    let steps_by_id: HashMap<Uuid, &StepRecord> = steps.iter().map(|step| (step.id, step)).collect();
    let mut children_by_parent: HashMap<&str, Vec<&StepRecord>> = HashMap::new();
    for step in steps {
        if let Some(parent) = &step.parent_key {
            children_by_parent.entry(parent.as_str()).or_default().push(step);
        }
    }

    for at in 0..failures.len() {
        if failures[at].status != FailureStatus::Pending {
            continue;
        }

        let owner = steps_by_id
            .get(&failures[at].step_id)
            .ok_or_else(|| laravel::Error::msg(format!("Failure {} has no owner step.", failures[at].id)))?;

        let waiting = descendants(&children_by_parent, &owner.key).iter().any(|step| {
            !step.state.is_settled()
                || failures
                    .iter()
                    .any(|failure| failure.step_id == step.id && !failure.status.settled())
        });

        if !waiting {
            enqueue(&mut failures[at], 0).await?;
        }
    }

    Ok(failures.iter().any(|failure| !failure.status.settled()))
}

fn descendants<'a>(children_by_parent: &HashMap<&str, Vec<&'a StepRecord>>, parent: &str) -> Vec<&'a StepRecord> {
    let mut found = Vec::new();
    let mut stack: Vec<&StepRecord> = children_by_parent.get(parent).cloned().unwrap_or_default();

    while let Some(child) = stack.pop() {
        found.push(child);
        stack.extend(children_by_parent.get(child.key.as_str()).cloned().unwrap_or_default());
    }

    found
}

async fn enqueue(failure: &mut FailureRecord, delay: i64) -> laravel::Result<()> {
    failure.status = FailureStatus::Queued;
    failure.attempt = Some(str::uuid());
    failure.available_at = Some(clock::after(clock::now(), delay));
    failure.lease_until = None;
    failure.sent_at = None;
    failure.publishing_until = None;

    failure.save().await
}

#[derive(Clone)]
enum FailureOp {
    Claim { attempt: Uuid },
    WhileCurrent { attempt: Uuid, write: GuardedWrite },
    Heartbeat { attempt: Uuid },
    Complete { attempt: Uuid },
    Reject { attempt: Uuid, error: String },
    Recover,
}

impl FailureOp {
    fn advances(&self) -> bool {
        matches!(self, Self::Complete { .. } | Self::Reject { .. } | Self::Recover)
    }
}

fn owns(failure: &FailureRecord, attempt: Uuid) -> bool {
    failure.attempt == Some(attempt) && failure.status == FailureStatus::Running && failure.lease_is_live()
}

async fn mutate(scarlett: &Scarlett, id: Uuid, op: FailureOp) -> laravel::Result<Option<FailureRecord>> {
    let found = db::query!("SELECT workflow_id FROM scarlett_failures WHERE id = {id}")
        .select_as::<Uuid>()
        .await?;
    let Some(workflow_id) = found.into_iter().next() else {
        return Ok(None);
    };

    let scarlett = scarlett.clone();

    db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        let Some(mut workflow) = WorkflowRecord::lock(workflow_id).await? else {
            return Ok(None);
        };
        let Some(mut failure) = FailureRecord::lock(workflow_id, id).await? else {
            return Ok(None);
        };

        let advances = op.advances();
        if !apply(&scarlett, &mut failure, op).await? {
            return Ok(None);
        }

        if advances {
            engine::advance(&scarlett, &mut workflow).await?;
            delivery::after_commit(&scarlett, vec![workflow_id]).await?;
        }

        Ok(Some(failure))
    })
    .await
}

async fn apply(scarlett: &Scarlett, failure: &mut FailureRecord, op: FailureOp) -> laravel::Result<bool> {
    match op {
        FailureOp::Claim { attempt } => {
            if failure.attempt != Some(attempt)
                || failure.status != FailureStatus::Queued
                || failure.available_at.is_none_or(clock::is_future)
            {
                return Ok(false);
            }

            failure.status = FailureStatus::Running;
            failure.lease_until = Some(clock::after(clock::now(), lease_seconds(scarlett, failure).await?));
            failure.save().await?;
        }
        FailureOp::WhileCurrent { attempt, write } => {
            if !owns(failure, attempt) {
                return Ok(false);
            }

            write().await?;
        }
        FailureOp::Heartbeat { attempt } => {
            if !owns(failure, attempt) {
                return Ok(false);
            }

            failure.lease_until = Some(clock::after(clock::now(), lease_seconds(scarlett, failure).await?));
            failure.save().await?;
        }
        FailureOp::Complete { attempt } => {
            if !owns(failure, attempt) {
                return Ok(false);
            }

            failure.status = FailureStatus::Completed;
            failure.lease_until = None;
            failure.finished_at = Some(clock::now());
            failure.save().await?;
        }
        FailureOp::Reject { attempt, error } => {
            if !owns(failure, attempt) {
                return Ok(false);
            }

            retry(scarlett, failure, error).await?;
        }
        FailureOp::Recover => {
            if !needs_recovery(scarlett, failure) {
                return Ok(false);
            }

            if failure.status == FailureStatus::Running {
                retry(scarlett, failure, "Failure execution lease expired.".to_owned()).await?;
            } else {
                failure.sent_at = None;
                failure.save().await?;
            }
        }
    }

    Ok(true)
}

async fn owner(failure: &FailureRecord) -> laravel::Result<StepRecord> {
    StepRecord::find(failure.step_id)
        .await?
        .ok_or_else(|| laravel::Error::msg(format!("Failure {} has no owner step.", failure.id)))
}

async fn lease_seconds(scarlett: &Scarlett, failure: &FailureRecord) -> laravel::Result<i64> {
    Ok(owner(failure).await?.execution_options(scarlett.config()).lease_seconds)
}

async fn retry(scarlett: &Scarlett, failure: &mut FailureRecord, error: String) -> laravel::Result<()> {
    failure.failures += 1;
    failure.error = Some(error);

    let step = owner(failure).await?;
    let policy = scarlett.retry_policy();

    if policy.permits(failure.failures, false, Some(&step), scarlett) {
        return enqueue(failure, policy.delay(failure.failures, false, Some(&step), scarlett)).await;
    }

    failure.status = FailureStatus::Failed;
    failure.lease_until = None;
    failure.finished_at = Some(clock::now());

    failure.save().await
}

pub(crate) async fn cancel(workflow_id: Uuid) -> laravel::Result<()> {
    let now = clock::now();

    db::query!(
        "UPDATE scarlett_failures SET status = 'cancelled', lease_until = NULL, finished_at = {now}, updated_at = {now}
         WHERE workflow_id = {workflow_id} AND status IN ('pending', 'queued', 'running')"
    )
    .update()
    .await?;

    Ok(())
}

fn needs_recovery(scarlett: &Scarlett, failure: &FailureRecord) -> bool {
    if failure.status == FailureStatus::Running {
        return failure.lease_until.is_some() && !failure.lease_is_live();
    }

    let now = clock::now();
    let cutoff = clock::after(now, -scarlett.config().delivery_retry_seconds);

    failure.status == FailureStatus::Queued
        && failure.available_at.is_some_and(|available_at| available_at <= now)
        && failure
            .publishing_until
            .is_none_or(|publishing_until| publishing_until <= now)
        && failure.sent_at.is_none_or(|sent_at| {
            sent_at <= cutoff && failure.available_at.is_some_and(|available_at| available_at <= cutoff)
        })
}

pub(crate) async fn has_recovery_candidate(scarlett: &Scarlett, workflow_id: Option<Uuid>) -> laravel::Result<bool> {
    Ok(!recovery_candidates_batch(scarlett, workflow_id, None, 1)
        .await?
        .is_empty())
}

pub(crate) async fn recovery_candidates_batch(
    scarlett: &Scarlett,
    workflow_id: Option<Uuid>,
    after: Option<Uuid>,
    limit: i64,
) -> laravel::Result<Vec<Uuid>> {
    let now = clock::now();
    let cutoff = clock::after(now, -scarlett.config().delivery_retry_seconds);

    match (workflow_id, after) {
        (Some(workflow_id), Some(after)) => {
            db::query!(
                "SELECT id FROM scarlett_failures
                 WHERE workflow_id = {workflow_id} AND id > {after}
                   AND (
                        (status = 'running' AND lease_until IS NOT NULL AND lease_until <= {now})
                        OR (status = 'queued' AND available_at IS NOT NULL AND available_at <= {now}
                            AND (publishing_until IS NULL OR publishing_until <= {now})
                            AND (sent_at IS NULL OR (sent_at <= {cutoff} AND available_at <= {cutoff})))
                   )
                 ORDER BY id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
        (Some(workflow_id), None) => {
            db::query!(
                "SELECT id FROM scarlett_failures
                 WHERE workflow_id = {workflow_id}
                   AND (
                        (status = 'running' AND lease_until IS NOT NULL AND lease_until <= {now})
                        OR (status = 'queued' AND available_at IS NOT NULL AND available_at <= {now}
                            AND (publishing_until IS NULL OR publishing_until <= {now})
                            AND (sent_at IS NULL OR (sent_at <= {cutoff} AND available_at <= {cutoff})))
                   )
                 ORDER BY id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
        (None, Some(after)) => {
            db::query!(
                "SELECT id FROM scarlett_failures
                 WHERE id > {after}
                   AND (
                        (status = 'running' AND lease_until IS NOT NULL AND lease_until <= {now})
                        OR (status = 'queued' AND available_at IS NOT NULL AND available_at <= {now}
                            AND (publishing_until IS NULL OR publishing_until <= {now})
                            AND (sent_at IS NULL OR (sent_at <= {cutoff} AND available_at <= {cutoff})))
                   )
                 ORDER BY id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
        (None, None) => {
            db::query!(
                "SELECT id FROM scarlett_failures
                 WHERE (status = 'running' AND lease_until IS NOT NULL AND lease_until <= {now})
                    OR (status = 'queued' AND available_at IS NOT NULL AND available_at <= {now}
                        AND (publishing_until IS NULL OR publishing_until <= {now})
                        AND (sent_at IS NULL OR (sent_at <= {cutoff} AND available_at <= {cutoff})))
                 ORDER BY id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
    }
}

pub(crate) async fn claim(scarlett: &Scarlett, id: Uuid, attempt: Uuid) -> laravel::Result<Option<FailureRecord>> {
    mutate(scarlett, id, FailureOp::Claim { attempt }).await
}

pub(crate) async fn recover(scarlett: &Scarlett, id: Uuid) -> laravel::Result<bool> {
    Ok(mutate(scarlett, id, FailureOp::Recover).await?.is_some())
}

pub(crate) async fn complete(scarlett: &Scarlett, id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
    Ok(mutate(scarlett, id, FailureOp::Complete { attempt }).await?.is_some())
}

pub(crate) async fn is_current(id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
    Ok(FailureRecord::find(id)
        .await?
        .is_some_and(|failure| owns(&failure, attempt)))
}

pub(crate) async fn while_current(
    scarlett: &Scarlett,
    id: Uuid,
    attempt: Uuid,
    write: GuardedWrite,
) -> laravel::Result<bool> {
    Ok(mutate(scarlett, id, FailureOp::WhileCurrent { attempt, write })
        .await?
        .is_some())
}

pub(crate) async fn heartbeat(scarlett: &Scarlett, id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
    Ok(mutate(scarlett, id, FailureOp::Heartbeat { attempt }).await?.is_some())
}

pub(crate) async fn can_retry(scarlett: &Scarlett, id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
    let Some(failure) = FailureRecord::find(id).await? else {
        return Ok(false);
    };
    if !owns(&failure, attempt) {
        return Ok(false);
    }

    let step = owner(&failure).await?;

    Ok(scarlett
        .retry_policy()
        .permits(failure.failures + 1, false, Some(&step), scarlett))
}

/// Hand the workflow's queued, unsent hooks to the workers.
pub(crate) async fn flush(scarlett: &Scarlett, workflow_id: Uuid) {
    if let Err(error) = publish(scarlett, workflow_id).await {
        tracing::error!(error = %error, workflow = %workflow_id, "Scarlett could not publish failure hooks");
    }
}

const OWNER_LOAD_CHUNK_SIZE: usize = 500;

async fn load_owners(pending: &[FailureRecord]) -> laravel::Result<HashMap<Uuid, StepRecord>> {
    let mut ids: Vec<Uuid> = pending.iter().map(|failure| failure.step_id).collect();
    ids.sort_unstable();
    ids.dedup();

    let mut steps = HashMap::with_capacity(ids.len());
    for chunk in ids.chunks(OWNER_LOAD_CHUNK_SIZE) {
        let chunk = chunk.to_vec();
        let rows = db::query!("SELECT * FROM scarlett_steps WHERE id IN ({...chunk})")
            .select_as::<StepRecord>()
            .await?;
        steps.extend(rows.into_iter().map(|step| (step.id, step)));
    }

    Ok(steps)
}

async fn publish(scarlett: &Scarlett, workflow_id: Uuid) -> laravel::Result<()> {
    let pending: Vec<FailureRecord> = db::query!(
        "SELECT * FROM scarlett_failures
         WHERE workflow_id = {workflow_id} AND status = 'queued' AND sent_at IS NULL
         ORDER BY created_at, id"
    )
    .select_as()
    .await?;

    let config = scarlett.config();
    let owners = load_owners(&pending).await?;

    for failure in pending {
        let (Some(attempt), Some(available_at)) = (failure.attempt, failure.available_at) else {
            continue;
        };
        let step = owners
            .get(&failure.step_id)
            .ok_or_else(|| laravel::Error::msg(format!("Failure {} has no owner step.", failure.id)))?;
        let id = failure.id;
        let now = clock::now();
        let lease = clock::after(now, config.delivery_retry_seconds);

        let claimed = db::query!(
            "UPDATE scarlett_failures SET publishing_until = {lease}
             WHERE id = {id} AND attempt = {attempt} AND status = 'queued' AND sent_at IS NULL
               AND (publishing_until IS NULL OR publishing_until <= {now})"
        )
        .update()
        .await?;

        if claimed == 0 {
            continue;
        }

        let dispatch = Dispatch {
            id,
            attempt,
            timeout: step.execution_options(config).worker_timeout,
            connection: step.connection.clone(),
            queue: step.queue.clone(),
            available_at,
        };

        match scarlett.transport().failure(&dispatch).await {
            Ok(()) => {
                let now = clock::now();

                db::query!(
                    "UPDATE scarlett_failures SET sent_at = {now}, publishing_until = NULL
                     WHERE id = {id} AND attempt = {attempt} AND publishing_until = {lease}"
                )
                .update()
                .await?;
            }
            Err(error) => {
                db::query!(
                    "UPDATE scarlett_failures SET publishing_until = NULL
                     WHERE id = {id} AND attempt = {attempt} AND publishing_until = {lease}"
                )
                .update()
                .await?;

                tracing::error!(error = %error, failure = %id, "Scarlett could not dispatch a failure hook");
            }
        }
    }

    Ok(())
}

/// Run one attempt of a failure hook: with the rebuilt step when its inputs still resolve, and
/// through the type's `on_failure_without_instance` when they do not.
pub(crate) async fn run(scarlett: &Scarlett, id: Uuid, attempt: Uuid) -> laravel::Result<()> {
    let Some(record) = claim(scarlett, id, attempt).await? else {
        return Ok(());
    };

    let context = Context {
        workflow_id: record.workflow_id,
        step_id: record.step_id,
        attempt,
        failures: record.failures,
        failure_id: Some(id),
        scarlett: scarlett.clone(),
    };

    let handled = AssertUnwindSafe(handle(scarlett, &record, &context))
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| Err(StepPanicked(panic_message(panic)).into()));

    match handled {
        Ok(true) => {
            mutate(scarlett, id, FailureOp::Complete { attempt }).await?;
        }
        Ok(false) => {}
        Err(error) => {
            mutate(
                scarlett,
                id,
                FailureOp::Reject {
                    attempt,
                    error: describe(&error),
                },
            )
            .await?;
        }
    }

    Ok(())
}

/// Returns false when the attempt lost its work before the hook ran.
async fn handle(scarlett: &Scarlett, record: &FailureRecord, context: &Context) -> laravel::Result<bool> {
    let step = owner(record).await?;
    let step_type = scarlett.step_type(&step.class);

    let mut instance = None;
    let mut preparation_error = None;

    match inputs::resolve(&step).await {
        Ok(resolved) => {
            if !context.is_current().await? {
                return Ok(false);
            }

            match step_type
                .map(|step_type| std::panic::catch_unwind(AssertUnwindSafe(|| (step_type.build)(&resolved, context))))
            {
                Some(Ok(Ok(built))) => instance = Some(built),
                Some(Ok(Err(error))) => preparation_error = Some(error.to_string()),
                Some(Err(panic)) => preparation_error = Some(panic_message(panic)),
                None => preparation_error = Some(format!("{} must be a registered Scarlett step.", step.class)),
            }
        }
        Err(error) => preparation_error = Some(error.to_string()),
    }

    if !context.is_current().await? {
        return Ok(false);
    }

    let failure = Failure::from_record(record, preparation_error);

    match (instance, step_type) {
        (Some(mut instance), _) => instance.on_failure(context, &failure).await?,
        (None, Some(step_type)) => (step_type.without_instance)(context, &failure).await?,
        (None, None) => {
            return Err(laravel::Error::msg(format!(
                "{} must be a registered Scarlett step.",
                step.class
            )));
        }
    }

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn walks_failure_descendants_through_the_indexed_parent_map() {
        let (child, leaf, twig, stranger) = (
            StepRecord::blank("child", Some("root")),
            StepRecord::blank("leaf", Some("child")),
            StepRecord::blank("twig", Some("leaf")),
            StepRecord::blank("stranger", Some("elsewhere")),
        );
        let children_by_parent: HashMap<&str, Vec<&StepRecord>> = HashMap::from([
            ("root", vec![&child]),
            ("child", vec![&leaf]),
            ("leaf", vec![&twig]),
            ("elsewhere", vec![&stranger]),
        ]);

        let keys = |parent: &str| -> Vec<String> {
            descendants(&children_by_parent, parent)
                .into_iter()
                .map(|step| step.key.clone())
                .collect()
        };

        assert_eq!(keys("root"), vec!["child", "leaf", "twig"]);
        assert_eq!(keys("child"), vec!["leaf", "twig"]);
        assert_eq!(keys("twig"), Vec::<String>::new());
        assert_eq!(keys("missing"), Vec::<String>::new());
    }
}
