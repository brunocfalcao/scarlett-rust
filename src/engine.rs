use std::collections::HashMap;

use laravel::db::{self, values};
use laravel::str::{self, Uuid};
use serde_json::{Value, json};

use crate::Scarlett;
use crate::clock;
use crate::definition::{Input, MAX_KEY_LENGTH, Node, Workflow};
use crate::delivery;
use crate::error::{TransitionNotAllowed, invalid};
use crate::failures;
use crate::policies::LOST_WORKER_ERROR;
use crate::records::{StepRecord, WorkflowRecord};
use crate::signature;
use crate::state::{ChildPhase, FailureCause, Phase, StepState};
use crate::step::{ChildPlan, Decision, GuardedWrite};
use crate::throttle::{self, RateLimit};

/// One change to a step, applied under the workflow lock and then the step lock.
#[derive(Clone)]
pub(crate) enum StepOp {
    Claim {
        attempt: Uuid,
    },
    Heartbeat {
        attempt: Uuid,
    },
    SaveAction {
        attempt: Uuid,
        result: Value,
    },
    Finish {
        attempt: Uuid,
    },
    Decide {
        attempt: Uuid,
        decision: Box<Decision>,
        error: Option<String>,
        verification: bool,
        cause: FailureCause,
    },
    Cancel {
        including_running: bool,
    },
    WhileCurrent {
        attempt: Uuid,
        write: GuardedWrite,
    },
    Reserve {
        attempt: Uuid,
        limit: RateLimit,
    },
    Recover,
}

impl StepOp {
    fn advances(&self) -> bool {
        matches!(
            self,
            Self::Finish { .. } | Self::Decide { .. } | Self::Cancel { .. } | Self::Recover
        )
    }
}

pub(crate) enum Applied {
    No,
    Yes,
    Claimed(Box<StepRecord>),
    Reserved(Option<u64>),
}

impl Applied {
    pub(crate) fn happened(&self) -> bool {
        !matches!(self, Self::No)
    }
}

pub(crate) async fn start(scarlett: &Scarlett, definition: Workflow) -> laravel::Result<WorkflowRecord> {
    scarlett.validate()?;
    definition.validate(scarlett)?;

    let scarlett = scarlett.clone();

    db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        let cooldown = crate::admission::lock_shared().await?;
        let id = str::uuid();
        let now = clock::now();
        let status = if cooldown { "held" } else { "running" };
        let started_at = (!cooldown).then_some(now);
        let definition = &definition;

        db::query!(
            "INSERT INTO scarlett_workflows
                (id, subject_type, subject_id, metadata, title, description, canonical, status, started_at, created_at, updated_at)
             VALUES
                ({id}, {definition.subject_type}, {definition.subject_id}, {definition.metadata}, {definition.title},
                 {definition.description}, {definition.canonical}, {status}, {started_at}, {now}, {now})"
        )
        .insert()
        .await?;

        store(&scarlett, id, definition).await?;

        let mut workflow = WorkflowRecord::lock(id).await?.ok_or_else(|| laravel::Error::msg("The admitted workflow is missing."))?;
        advance(&scarlett, &mut workflow).await?;
        delivery::after_commit(&scarlett, vec![id]).await?;

        Ok(workflow)
    })
    .await
}

pub(crate) async fn mutate(scarlett: &Scarlett, step_id: Uuid, op: StepOp) -> laravel::Result<Applied> {
    let found = db::query!("SELECT workflow_id FROM scarlett_steps WHERE id = {step_id}")
        .select_as::<Uuid>()
        .await?;
    let Some(workflow_id) = found.into_iter().next() else {
        return Ok(Applied::No);
    };

    let scarlett = scarlett.clone();

    db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        let Some(mut workflow) = WorkflowRecord::lock(workflow_id).await? else {
            return Ok(Applied::No);
        };
        let Some(mut step) = StepRecord::lock(workflow_id, step_id).await? else {
            return Ok(Applied::No);
        };

        let advances = op.advances();
        let applied = Box::pin(apply(&scarlett, &workflow, &mut step, op)).await?;

        if advances && applied.happened() {
            Box::pin(advance(&scarlett, &mut workflow)).await?;
            delivery::after_commit(&scarlett, vec![workflow_id]).await?;
        }

        Ok(applied)
    })
    .await
}

fn owns(step: &StepRecord, attempt: Uuid) -> bool {
    step.attempt == Some(attempt) && step.state.phase() == Phase::Running && step.lease_is_live()
}

pub(crate) fn owned_by(step: &StepRecord, attempt: Uuid) -> bool {
    owns(step, attempt)
}

async fn apply(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    step: &mut StepRecord,
    op: StepOp,
) -> laravel::Result<Applied> {
    let config = scarlett.config();

    match op {
        StepOp::Claim { attempt } => {
            if step.attempt != Some(attempt)
                || step.state.phase() != Phase::Queued
                || step.available_at.is_none_or(clock::is_future)
            {
                return Ok(Applied::No);
            }

            step.lease_until = Some(clock::after(clock::now(), step.execution_options(config).lease_seconds));
            transition(
                scarlett,
                workflow,
                step,
                StepState::Running,
                None,
                FailureCause::Decided,
            )
            .await?;

            Ok(Applied::Claimed(Box::new(step.clone())))
        }
        StepOp::Heartbeat { attempt } => {
            if !owns(step, attempt) {
                return Ok(Applied::No);
            }

            step.lease_until = Some(clock::after(clock::now(), step.execution_options(config).lease_seconds));
            step.save().await?;

            Ok(Applied::Yes)
        }
        StepOp::SaveAction { attempt, result } => {
            if !owns(step, attempt) {
                return Ok(Applied::No);
            }

            step.result = Some(result);
            step.has_result = true;
            step.action_completed = true;
            step.completion_state = Some(StepState::Completed.as_str().to_owned());
            step.save().await?;

            Ok(Applied::Yes)
        }
        StepOp::Finish { attempt } => {
            if !owns(step, attempt) || !step.action_completed {
                return Ok(Applied::No);
            }

            let has_children = step.child_phase != Some(ChildPhase::Verifying) && step.has_children().await?;
            step.lease_until = None;

            let target = if has_children {
                Ok(StepState::WaitingForChildren)
            } else {
                completion_state(step)
            };
            conclude(scarlett, workflow, step, target).await?;

            Ok(Applied::Yes)
        }
        StepOp::Decide {
            attempt,
            decision,
            error,
            verification,
            cause,
        } => {
            if !owns(step, attempt) {
                return Ok(Applied::No);
            }

            if decision.children.is_some() {
                if verification || step.action_completed {
                    return Err(invalid(
                        "Children can only be handed off before the action is persisted.",
                    ));
                }

                admit_children(scarlett, workflow, step, &decision).await?;

                return Ok(Applied::Yes);
            }

            let error = decision.reason.clone().or(error);
            step.error = error.clone();

            if let Some(state) = decision.state {
                if decision.produces_result {
                    return Err(invalid(
                        "Successful decisions must pass action persistence and verification.",
                    ));
                }

                step.lease_until = None;
                transition(scarlett, workflow, step, state, error.as_deref(), cause).await?;

                return Ok(Applied::Yes);
            }

            if decision.throttled {
                let delay = match decision.delay {
                    Some(0) | None => config.minimum_throttle_seconds,
                    Some(delay) => delay,
                };
                enqueue(scarlett, workflow, step, delay).await?;
            } else {
                retry(
                    scarlett,
                    workflow,
                    step,
                    verification,
                    decision.delay,
                    FailureCause::BudgetExhausted,
                )
                .await?;
            }

            Ok(Applied::Yes)
        }
        StepOp::Cancel { including_running } => {
            let phase = step.state.phase();
            if phase == Phase::Settled || (!including_running && !matches!(phase, Phase::Pending | Phase::Queued)) {
                return Ok(Applied::No);
            }

            transition(
                scarlett,
                workflow,
                step,
                StepState::Cancelled,
                Some("Execution authority withdrawn."),
                FailureCause::Decided,
            )
            .await?;

            Ok(Applied::Yes)
        }
        StepOp::WhileCurrent { attempt, write } => {
            if !owns(step, attempt) {
                return Ok(Applied::No);
            }

            write().await?;

            Ok(Applied::Yes)
        }
        StepOp::Reserve { attempt, limit } => {
            if !owns(step, attempt) {
                return Ok(Applied::No);
            }

            Ok(Applied::Reserved(throttle::reserve(step, attempt, &limit).await?))
        }
        StepOp::Recover => {
            if step.state.phase() == Phase::Queued && !step.available_at.is_none_or(clock::is_future) {
                let Some(delivery) = delivery::lock_replayable(scarlett, step).await? else {
                    return Ok(Applied::No);
                };
                let now = clock::now();

                db::query!("UPDATE scarlett_deliveries SET sent_at = NULL, updated_at = {now} WHERE id = {delivery}")
                    .update()
                    .await?;

                return Ok(Applied::Yes);
            }

            if step.state.phase() != Phase::Running || step.lease_until.is_none() || step.lease_is_live() {
                return Ok(Applied::No);
            }

            step.error = Some(LOST_WORKER_ERROR.to_owned());
            retry(
                scarlett,
                workflow,
                step,
                step.action_completed,
                None,
                FailureCause::AttemptLost,
            )
            .await?;

            Ok(Applied::Yes)
        }
    }
}

fn completion_state(step: &StepRecord) -> Result<StepState, String> {
    let stored = step
        .completion_state
        .as_deref()
        .unwrap_or(StepState::Completed.as_str());

    StepState::parse(stored).ok_or_else(|| stored.to_owned())
}

async fn retry(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    step: &mut StepRecord,
    verification: bool,
    delay: Option<i64>,
    cause: FailureCause,
) -> laravel::Result<()> {
    let failures = step.next_failure_count(verification);
    if verification {
        step.verifications = failures;
    } else {
        step.failures = failures;
    }
    step.save().await?;

    let policy = scarlett.retry_policy();
    if policy.permits(failures, verification, Some(step), scarlett) {
        let delay = delay.unwrap_or_else(|| policy.delay(failures, verification, Some(step), scarlett));

        return enqueue(scarlett, workflow, step, delay).await;
    }

    step.lease_until = None;
    let reason = step
        .error
        .clone()
        .unwrap_or_else(|| "Retry budget exhausted.".to_owned());

    transition(scarlett, workflow, step, StepState::Failed, Some(&reason), cause).await
}

/// Move a step to `to`, write its history row, and register its failure hook when it failed or stopped.
pub(crate) async fn transition(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    step: &mut StepRecord,
    to: StepState,
    reason: Option<&str>,
    cause: FailureCause,
) -> laravel::Result<()> {
    let from = step.state;
    if !from.can_transition_to(to) {
        return Err(TransitionNotAllowed {
            from: from.as_str().to_owned(),
            to: to.as_str().to_owned(),
        }
        .into());
    }

    let now = clock::now();
    step.state = to;

    match to.phase() {
        Phase::Running => step.started_at = Some(now),
        Phase::Settled => {
            step.finished_at = Some(now);
            step.lease_until = None;
            if !to.satisfies_dependency() && reason.is_some() {
                step.error = reason.map(str::to_owned);
            }
        }
        _ => {}
    }

    step.save().await?;

    if to.is_settled() && to.activates_recovery() {
        failures::register(scarlett, workflow, step, cause, reason).await?;
    }

    let (from, to) = (from.as_str(), to.as_str());
    let step = &*step;

    db::query!(
        "INSERT INTO scarlett_history (step_id, attempt, from_state, to_state, reason, created_at)
         VALUES ({step.id}, {step.attempt}, {from}, {to}, {reason}, {now})"
    )
    .insert()
    .await?;

    Ok(())
}

/// Conclude a step in its stored completion state, failing it when that state cannot be reached.
async fn conclude(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    step: &mut StepRecord,
    target: Result<StepState, String>,
) -> laravel::Result<()> {
    let rejection = match target {
        Ok(state) if step.state.can_transition_to(state) => {
            return transition(scarlett, workflow, step, state, None, FailureCause::Decided).await;
        }
        Ok(state) => TransitionNotAllowed {
            from: step.state.as_str().to_owned(),
            to: state.as_str().to_owned(),
        }
        .to_string(),
        Err(unknown) => format!("Unknown state `{unknown}`."),
    };

    let reason = format!("Completion rejected: {rejection}");

    transition(
        scarlett,
        workflow,
        step,
        StepState::Failed,
        Some(&reason),
        FailureCause::CompletionRejected,
    )
    .await
}

pub(crate) async fn enqueue(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    step: &mut StepRecord,
    delay: i64,
) -> laravel::Result<()> {
    let now = clock::now();
    let mut available_at = clock::after(now, delay);
    if let Some(not_before) = step.not_before
        && not_before > available_at
    {
        available_at = not_before;
    }

    let attempt = str::uuid();
    step.attempt = Some(attempt);
    step.available_at = Some(available_at);
    step.lease_until = None;

    let reason = step.error.clone();
    transition(
        scarlett,
        workflow,
        step,
        StepState::Queued,
        reason.as_deref(),
        FailureCause::Decided,
    )
    .await?;

    let id = str::uuid();
    let step_id = step.id;

    db::query!(
        "INSERT INTO scarlett_deliveries (id, step_id, attempt, available_at, sent_at, created_at, updated_at)
         VALUES ({id}, {step_id}, {attempt}, {available_at}, NULL, {now}, {now})"
    )
    .insert()
    .await?;

    Ok(())
}

/// Release every step whose prerequisites are met, settle the ones that can no longer run, queue the
/// failure hooks that are due, and close the workflow when nothing is left.
pub(crate) async fn advance(scarlett: &Scarlett, workflow: &mut WorkflowRecord) -> laravel::Result<()> {
    if workflow.finished_at.is_some() {
        return Ok(());
    }

    let mut steps = StepRecord::lock_for_workflow(workflow.id).await?;
    let index: HashMap<String, usize> = steps
        .iter()
        .enumerate()
        .map(|(at, step)| (step.key.clone(), at))
        .collect();
    let mut children_by_parent: HashMap<String, Vec<usize>> = HashMap::new();
    let mut branches_by_owner: HashMap<String, Vec<usize>> = HashMap::new();

    for (at, step) in steps.iter().enumerate() {
        if let Some(parent) = &step.parent_key {
            children_by_parent.entry(parent.clone()).or_default().push(at);
        }
        if let Some(owner) = step.parent_key.as_ref().or(step.rescues_key.as_ref()) {
            branches_by_owner.entry(owner.clone()).or_default().push(at);
        }
    }

    let located = |key: &str| {
        index
            .get(key)
            .copied()
            .ok_or_else(|| laravel::Error::msg(format!("Step {key} is missing from its workflow.")))
    };

    loop {
        let mut changed = false;

        for at in 0..steps.len() {
            let phase = steps[at].state.phase();

            if phase == Phase::Children {
                let children = children_by_parent.get(&steps[at].key).cloned().unwrap_or_default();

                if has_failed_child(&steps, &children_by_parent, at) {
                    changed |= drain_children(
                        scarlett,
                        workflow,
                        &mut steps,
                        &children,
                        &branches_by_owner,
                        at,
                        "A sibling failed.",
                        StepState::Failed,
                        "A child failed.",
                        FailureCause::ChildFailed,
                    )
                    .await?;
                    continue;
                }

                if children
                    .iter()
                    .any(|&child| steps[child].state.is_settled() && !steps[child].state.satisfies_dependency())
                {
                    changed |= drain_children(
                        scarlett,
                        workflow,
                        &mut steps,
                        &children,
                        &branches_by_owner,
                        at,
                        "A sibling was cancelled.",
                        StepState::Cancelled,
                        "A child was cancelled.",
                        FailureCause::Decided,
                    )
                    .await?;
                    continue;
                }

                if children.iter().all(|&child| steps[child].state.is_settled()) {
                    complete_children(scarlett, workflow, &mut steps, &index, at).await?;
                    changed = true;
                }

                continue;
            }

            if !matches!(phase, Phase::Pending | Phase::Queued) {
                continue;
            }

            if let Some(owner) = steps[at].rescues_key.clone() {
                let owner = steps[located(&owner)?].state;

                if !owner.is_settled() {
                    continue;
                }

                if !owner.activates_recovery() {
                    transition(
                        scarlett,
                        workflow,
                        &mut steps[at],
                        StepState::Skipped,
                        Some("Recovery not required."),
                        FailureCause::Decided,
                    )
                    .await?;
                    changed = true;
                    continue;
                }
            }

            if let Some(parent) = steps[at].parent_key.clone() {
                let parent = steps[located(&parent)?].state;

                if parent.is_settled() {
                    let to = if parent.skips_children() {
                        StepState::Skipped
                    } else {
                        StepState::Cancelled
                    };
                    transition(
                        scarlett,
                        workflow,
                        &mut steps[at],
                        to,
                        Some("Parent concluded before this child started."),
                        FailureCause::Decided,
                    )
                    .await?;
                    changed = true;
                    continue;
                }

                if parent.phase() != Phase::Children {
                    continue;
                }
            }

            let dependencies: Vec<StepState> = steps[at]
                .dependency_keys()
                .iter()
                .filter_map(|key| index.get(key))
                .map(|&dependency| steps[dependency].state)
                .collect();

            if dependencies
                .iter()
                .any(|state| state.is_settled() && !state.satisfies_dependency())
            {
                transition(
                    scarlett,
                    workflow,
                    &mut steps[at],
                    StepState::Cancelled,
                    Some("Prerequisite did not succeed."),
                    FailureCause::Decided,
                )
                .await?;
                changed = true;
                continue;
            }

            if !dependencies.iter().all(|state| state.satisfies_dependency()) {
                continue;
            }

            if phase == Phase::Queued || workflow.started_at.is_none() {
                continue;
            }

            enqueue(scarlett, workflow, &mut steps[at], 0).await?;
            changed = true;
        }

        if !changed {
            break;
        }
    }

    let hooks_unfinished = failures::advance(workflow, &steps).await?;

    aggregate(workflow, &steps, hooks_unfinished).await
}

async fn complete_children(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    steps: &mut [StepRecord],
    index: &HashMap<String, usize>,
    at: usize,
) -> laravel::Result<()> {
    if steps[at].child_phase != Some(ChildPhase::Waiting) {
        let target = completion_state(&steps[at]);

        return conclude(scarlett, workflow, &mut steps[at], target).await;
    }

    if let Some(source_key) = steps[at].child_result_key.clone() {
        let source = index
            .get(&source_key)
            .map(|&source| &steps[source])
            .filter(|source| source.has_result);

        let Some(result) = source.map(|source| source.result.clone()) else {
            return transition(
                scarlett,
                workflow,
                &mut steps[at],
                StepState::Failed,
                Some("The selected child did not produce a result."),
                FailureCause::ChildResultMissing,
            )
            .await;
        };

        steps[at].result = Some(result.unwrap_or(Value::Null));
        steps[at].has_result = true;
    }

    steps[at].child_phase = Some(ChildPhase::Verifying);

    enqueue(scarlett, workflow, &mut steps[at], 0).await
}

fn has_failed_child(steps: &[StepRecord], children_by_parent: &HashMap<String, Vec<usize>>, parent: usize) -> bool {
    children_by_parent.get(&steps[parent].key).is_some_and(|children| {
        children.iter().any(|&child| {
            steps[child].state.activates_recovery()
                || (steps[child].state.phase() == Phase::Children && has_failed_child(steps, children_by_parent, child))
        })
    })
}

/// A step is settled together with everything under it: its children and its rescue nodes.
fn branch_settled(steps: &[StepRecord], branches_by_owner: &HashMap<String, Vec<usize>>, at: usize) -> bool {
    steps[at].state.is_settled()
        && branches_by_owner.get(&steps[at].key).is_none_or(|branches| {
            branches
                .iter()
                .all(|&branch| branch_settled(steps, branches_by_owner, branch))
        })
}

#[allow(clippy::too_many_arguments)]
async fn drain_children(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    steps: &mut [StepRecord],
    children: &[usize],
    branches_by_owner: &HashMap<String, Vec<usize>>,
    parent: usize,
    sibling_reason: &str,
    parent_state: StepState,
    parent_reason: &str,
    cause: FailureCause,
) -> laravel::Result<bool> {
    let mut changed = false;

    for &child in children {
        if matches!(steps[child].state.phase(), Phase::Pending | Phase::Queued) {
            transition(
                scarlett,
                workflow,
                &mut steps[child],
                StepState::Cancelled,
                Some(sibling_reason),
                FailureCause::Decided,
            )
            .await?;
            changed = true;
        }
    }

    if children
        .iter()
        .all(|&child| branch_settled(steps, branches_by_owner, child))
    {
        transition(
            scarlett,
            workflow,
            &mut steps[parent],
            parent_state,
            Some(parent_reason),
            cause,
        )
        .await?;
        changed = true;
    }

    Ok(changed)
}

async fn aggregate(workflow: &mut WorkflowRecord, steps: &[StepRecord], hooks_unfinished: bool) -> laravel::Result<()> {
    if hooks_unfinished || !steps.iter().all(|step| step.state.is_settled()) {
        return Ok(());
    }

    let failed = steps.iter().any(|step| step.state.activates_recovery());
    let cancelled = steps
        .iter()
        .any(|step| step.rescues_key.is_none() && !step.state.satisfies_dependency());
    let status = if failed {
        "failed"
    } else if cancelled {
        "cancelled"
    } else {
        "completed"
    };
    let now = clock::now();
    let id = workflow.id;

    db::query!(
        "UPDATE scarlett_workflows SET status = {status}, finished_at = {now}, updated_at = {now} WHERE id = {id}"
    )
    .update()
    .await?;

    workflow.status = status.to_owned();
    workflow.finished_at = Some(now);

    Ok(())
}

/// Save a definition's nodes as pending steps, with the dependency graph the stages imply.
async fn store(scarlett: &Scarlett, workflow_id: Uuid, definition: &Workflow) -> laravel::Result<()> {
    let config = scarlett.config();
    let now = clock::now();
    let pending = StepState::Pending.as_str();

    for (position, node) in definition.nodes.iter().enumerate() {
        let step_type = scarlett
            .step_type(&node.step)
            .ok_or_else(|| invalid(format!("{} must be a registered Scarlett step.", node.step)))?;
        let dependencies = definition.dependencies(node);
        let prerequisites: Vec<&str> = dependencies
            .iter()
            .map(String::as_str)
            .chain(node.parent.as_deref())
            .chain(node.rescues.as_deref())
            .collect();
        let inputs = encode_inputs(node, &prerequisites)?;
        let execution = serde_json::to_value(
            node.execution
                .clone()
                .unwrap_or_else(step_type.options)
                .snapshot(config)?,
        )?;
        let dependencies = json!(dependencies);
        let signature = signature::describe(step_type);
        let id = str::uuid();
        let priority = node.priority.unwrap_or(0);
        let queue = node.queue.clone().unwrap_or_else(|| config.queue.clone());
        let connection = node.connection.clone().or_else(|| config.connection.clone());
        // One microsecond apart, so the rows read back in the order the definition lists them...
        let created_at = clock::after_micros(now, i64::try_from(position).unwrap_or(0));

        db::table("scarlett_steps")
            .insert(values! {
                id: id,
                workflow_id: workflow_id,
                key: node.key.as_str(),
                class: node.step.as_str(),
                title: node.title.as_deref(),
                description: node.description.as_deref(),
                canonical: node.canonical.as_deref(),
                state: pending,
                dependencies: dependencies,
                inputs: inputs,
                parent_key: node.parent.as_deref(),
                rescues_key: node.rescues.as_deref(),
                execution: execution,
                not_before: node.not_before,
                priority: priority,
                queue: queue.as_str(),
                connection: connection.as_deref(),
                signature: signature,
                created_at: created_at,
                updated_at: now,
            })
            .await?;
    }

    Ok(())
}

fn encode_inputs(node: &Node, prerequisites: &[&str]) -> laravel::Result<Value> {
    let mut encoded = serde_json::Map::new();

    for (name, input) in &node.inputs {
        if name.is_empty() {
            return Err(invalid("Inputs must have parameter names."));
        }

        let binding = match input {
            Input::FromResult(step) => {
                if !prerequisites.contains(&step.as_str()) {
                    return Err(invalid(format!("Result {step} must come from a prerequisite.")));
                }

                json!({ "kind": "result", "step": step })
            }
            Input::Literal(payload) => json!({ "kind": "literal", "payload": payload }),
        };

        encoded.insert(name.clone(), binding);
    }

    Ok(Value::Object(encoded))
}

/// Store the children a running step asked for, together with the step's own completed action, and
/// park the step until they settle.
async fn admit_children(
    scarlett: &Scarlett,
    workflow: &WorkflowRecord,
    owner: &mut StepRecord,
    decision: &Decision,
) -> laravel::Result<()> {
    let Some(plan) = &decision.children else {
        return Ok(());
    };

    if decision.state != Some(StepState::Completed) {
        return Err(invalid("An acceptable result requires a successful state."));
    }

    if owner.has_children().await? {
        return Err(invalid(
            "A runtime child plan cannot be combined with predefined children.",
        ));
    }

    if plan.result_from.is_none() {
        crate::error::storable(&decision.result, "The step result")?;
    }

    let definition = qualified_children(scarlett, owner, plan)?;
    if !definition.nodes.is_empty() {
        store(scarlett, owner.workflow_id, &definition).await?;
    }

    owner.result = plan.result_from.is_none().then(|| decision.result.clone());
    owner.has_result = plan.result_from.is_none();
    owner.completion_state = Some(StepState::Completed.as_str().to_owned());
    owner.action_completed = true;
    owner.child_phase = Some(ChildPhase::Waiting);
    owner.child_result_key = plan
        .result_from
        .as_deref()
        .map(|key| child_key(owner, key))
        .transpose()?;
    owner.lease_until = None;
    owner.error = None;

    transition(
        scarlett,
        workflow,
        owner,
        StepState::WaitingForChildren,
        None,
        FailureCause::Decided,
    )
    .await
}

fn qualified_children(scarlett: &Scarlett, owner: &StepRecord, plan: &ChildPlan) -> laravel::Result<Workflow> {
    let local = Workflow::new(plan.nodes.clone());
    if !local.nodes.is_empty() {
        local.validate(scarlett)?;
    }

    let indexed: HashMap<&str, &Node> = local.nodes.iter().map(|node| (node.key.as_str(), node)).collect();

    if let Some(result_from) = &plan.result_from {
        let direct = indexed
            .get(result_from.as_str())
            .is_some_and(|source| source.parent.is_none() && source.rescues.is_none());

        if !direct {
            return Err(invalid("The result source must be a direct child in this plan."));
        }
    }

    let mut qualified = Vec::with_capacity(local.nodes.len());

    for node in &local.nodes {
        let dependencies = local.dependencies(node);
        let prerequisites: Vec<&str> = dependencies
            .iter()
            .map(String::as_str)
            .chain(node.parent.as_deref())
            .chain(node.rescues.as_deref())
            .collect();

        let mut inputs = node.inputs.clone();
        for input in inputs.values_mut() {
            if let Input::FromResult(step) = input {
                if !prerequisites.contains(&step.as_str()) {
                    return Err(invalid(format!(
                        "Result {step} must come from a prerequisite in this child plan."
                    )));
                }

                *step = child_key(owner, step)?;
            }
        }

        let (queue, connection, priority) = inherited_routing(owner, &indexed, node);

        qualified.push(Node {
            key: child_key(owner, &node.key)?,
            inputs,
            parent: match (&node.parent, &node.rescues) {
                (Some(parent), _) => Some(child_key(owner, parent)?),
                (None, None) => Some(owner.key.clone()),
                (None, Some(_)) => None,
            },
            rescues: node.rescues.as_deref().map(|key| child_key(owner, key)).transpose()?,
            priority: Some(priority),
            queue: Some(queue),
            connection,
            ..node.clone()
        });
    }

    Ok(Workflow::new(qualified))
}

/// A child without its own queue, connection or priority takes its ancestor's, and the top of a plan
/// takes the owner's.
fn inherited_routing(owner: &StepRecord, indexed: &HashMap<&str, &Node>, node: &Node) -> (String, Option<String>, i64) {
    let defaults = match node
        .parent
        .as_deref()
        .or(node.rescues.as_deref())
        .and_then(|ancestor| indexed.get(ancestor))
    {
        Some(ancestor) => inherited_routing(owner, indexed, ancestor),
        None => (owner.queue.clone(), owner.connection.clone(), owner.priority),
    };

    (
        node.queue.clone().unwrap_or(defaults.0),
        node.connection.clone().or(defaults.1),
        node.priority.unwrap_or(defaults.2),
    )
}

fn child_key(owner: &StepRecord, key: &str) -> laravel::Result<String> {
    let qualified = format!("{}/{key}", owner.id);

    if qualified.chars().count() > MAX_KEY_LENGTH {
        return Err(invalid("Runtime child identity exceeds the storage length limit."));
    }

    Ok(qualified)
}

pub(crate) async fn cancel_workflow(scarlett: &Scarlett, workflow_id: Uuid) -> laravel::Result<bool> {
    let scarlett = scarlett.clone();

    db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        let Some(mut workflow) = WorkflowRecord::lock(workflow_id).await? else {
            return Ok(false);
        };
        if workflow.finished_at.is_some() {
            return Ok(false);
        }

        for mut step in StepRecord::lock_for_workflow(workflow_id).await? {
            if !step.state.is_settled() {
                transition(
                    &scarlett,
                    &workflow,
                    &mut step,
                    StepState::Cancelled,
                    Some("Workflow execution authority withdrawn."),
                    FailureCause::Decided,
                )
                .await?;
            }
        }

        failures::cancel(workflow_id).await?;
        advance(&scarlett, &mut workflow).await?;

        Ok(true)
    })
    .await
}

const RECOVERY_BATCH_SIZE: i64 = 100;

/// One page of steps a recovery pass must look at: running with an expired lease, or queued and due
/// with a delivery that was never sent or was sent long enough ago to be presumed lost.
async fn candidates_batch(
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
                "SELECT s.id FROM scarlett_steps s
                 JOIN scarlett_workflows w ON w.id = s.workflow_id
                 WHERE w.status = 'running' AND s.workflow_id = {workflow_id} AND s.id > {after}
                   AND (
                        (s.state = 'running' AND s.lease_until IS NOT NULL AND s.lease_until <= {now})
                        OR (s.state = 'queued' AND s.available_at <= {now} AND EXISTS (
                            SELECT 1 FROM scarlett_deliveries d
                            WHERE d.step_id = s.id AND d.attempt = s.attempt
                              AND (d.publishing_until IS NULL OR d.publishing_until <= {now})
                              AND (d.sent_at IS NULL OR (d.sent_at <= {cutoff} AND d.available_at <= {cutoff}))
                        ))
                   )
                 ORDER BY s.id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
        (Some(workflow_id), None) => {
            db::query!(
                "SELECT s.id FROM scarlett_steps s
                 JOIN scarlett_workflows w ON w.id = s.workflow_id
                 WHERE w.status = 'running' AND s.workflow_id = {workflow_id}
                   AND (
                        (s.state = 'running' AND s.lease_until IS NOT NULL AND s.lease_until <= {now})
                        OR (s.state = 'queued' AND s.available_at <= {now} AND EXISTS (
                            SELECT 1 FROM scarlett_deliveries d
                            WHERE d.step_id = s.id AND d.attempt = s.attempt
                              AND (d.publishing_until IS NULL OR d.publishing_until <= {now})
                              AND (d.sent_at IS NULL OR (d.sent_at <= {cutoff} AND d.available_at <= {cutoff}))
                        ))
                   )
                 ORDER BY s.id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
        (None, Some(after)) => {
            db::query!(
                "SELECT s.id FROM scarlett_steps s
                 JOIN scarlett_workflows w ON w.id = s.workflow_id
                 WHERE w.status = 'running' AND s.id > {after}
                   AND (
                        (s.state = 'running' AND s.lease_until IS NOT NULL AND s.lease_until <= {now})
                        OR (s.state = 'queued' AND s.available_at <= {now} AND EXISTS (
                            SELECT 1 FROM scarlett_deliveries d
                            WHERE d.step_id = s.id AND d.attempt = s.attempt
                              AND (d.publishing_until IS NULL OR d.publishing_until <= {now})
                              AND (d.sent_at IS NULL OR (d.sent_at <= {cutoff} AND d.available_at <= {cutoff}))
                        ))
                   )
                 ORDER BY s.id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
        (None, None) => {
            db::query!(
                "SELECT s.id FROM scarlett_steps s
                 JOIN scarlett_workflows w ON w.id = s.workflow_id
                 WHERE w.status = 'running'
                   AND (
                        (s.state = 'running' AND s.lease_until IS NOT NULL AND s.lease_until <= {now})
                        OR (s.state = 'queued' AND s.available_at <= {now} AND EXISTS (
                            SELECT 1 FROM scarlett_deliveries d
                            WHERE d.step_id = s.id AND d.attempt = s.attempt
                              AND (d.publishing_until IS NULL OR d.publishing_until <= {now})
                              AND (d.sent_at IS NULL OR (d.sent_at <= {cutoff} AND d.available_at <= {cutoff}))
                        ))
                   )
                 ORDER BY s.id LIMIT {limit}"
            )
            .select_as::<Uuid>()
            .await
        }
    }
}

pub(crate) async fn stalled(scarlett: &Scarlett, workflow_id: Option<Uuid>) -> laravel::Result<bool> {
    if !candidates_batch(scarlett, workflow_id, None, 1).await?.is_empty() {
        return Ok(true);
    }

    failures::has_recovery_candidate(scarlett, workflow_id).await
}

pub(crate) async fn resume(scarlett: &Scarlett, workflow_id: Option<Uuid>) -> laravel::Result<u64> {
    let mut recovered = 0;

    let mut after = None;
    loop {
        let batch = candidates_batch(scarlett, workflow_id, after, RECOVERY_BATCH_SIZE).await?;
        let Some(last) = batch.last().copied() else {
            break;
        };

        for step_id in batch {
            if mutate(scarlett, step_id, StepOp::Recover).await?.happened() {
                recovered += 1;
            }
        }

        after = Some(last);
    }

    let mut after = None;
    loop {
        let batch = failures::recovery_candidates_batch(scarlett, workflow_id, after, RECOVERY_BATCH_SIZE).await?;
        let Some(last) = batch.last().copied() else {
            break;
        };

        for failure_id in batch {
            if failures::recover(scarlett, failure_id).await? {
                recovered += 1;
            }
        }

        after = Some(last);
    }

    Ok(recovered)
}
