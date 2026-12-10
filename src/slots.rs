use std::collections::HashMap;

use laravel::db;
use laravel::str::Uuid;

use crate::Scarlett;
use crate::admission;
use crate::definition::{Subject, SubjectSlot, Workflow};
use crate::engine;
use crate::error::invalid;
use crate::history;
use crate::records::{StepRecord, WorkflowRecord};

#[derive(Debug, thiserror::Error)]
#[error("The replacement was vetoed.")]
struct ReplacementVetoed;

#[derive(Debug, thiserror::Error)]
#[error("The deletion was vetoed.")]
struct DeletionVetoed;

/// Cancel the slot's current workflow and start the one `prepare` returns in its place, all or
/// nothing. `prepare` sees the cancelled workflow and returns `None` to veto, which keeps the old one.
pub(crate) async fn replace<F>(
    scarlett: &Scarlett,
    slot: SubjectSlot,
    prepare: F,
) -> laravel::Result<Option<WorkflowRecord>>
where
    F: AsyncFnOnce(Option<WorkflowRecord>) -> laravel::Result<Option<Workflow>> + Clone,
{
    let scarlett = scarlett.clone();

    let replaced = db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        admission::lock_shared().await?;

        let id = slot.id();
        db::query!(
            "INSERT INTO scarlett_subject_slots (id, subject_type, subject_id, name, workflow_id)
             VALUES ({id}, {slot.subject_type}, {slot.subject_id}, {slot.name}, NULL)
             ON CONFLICT (id) DO NOTHING"
        )
        .insert()
        .await?;

        let current = db::query!("SELECT workflow_id FROM scarlett_subject_slots WHERE id = {id} FOR UPDATE")
            .select_as::<Option<Uuid>>()
            .await?
            .into_iter()
            .next()
            .flatten();

        let mut previous = match current {
            Some(workflow_id) => WorkflowRecord::lock(workflow_id).await?,
            None => None,
        };
        if let Some(workflow) = &previous {
            engine::cancel_workflow(&scarlett, workflow.id).await?;
            previous = WorkflowRecord::find(workflow.id).await?;
        }

        let Some(definition) = prepare(previous).await? else {
            return Err(ReplacementVetoed.into());
        };

        if definition
            .subject_type
            .as_ref()
            .is_some_and(|subject_type| *subject_type != slot.subject_type)
            || definition
                .subject_id
                .as_ref()
                .is_some_and(|subject_id| *subject_id != slot.subject_id)
        {
            return Err(invalid("Replacement workflow subject must match its slot."));
        }

        let definition = Workflow {
            subject_type: Some(slot.subject_type.clone()),
            subject_id: Some(slot.subject_id.clone()),
            ..definition
        };
        let workflow = engine::start(&scarlett, definition).await?;
        let workflow_id = workflow.id;

        db::query!("UPDATE scarlett_subject_slots SET workflow_id = {workflow_id} WHERE id = {id}")
            .update()
            .await?;

        Ok(workflow)
    })
    .await;

    match replaced {
        Ok(workflow) => Ok(Some(workflow)),
        Err(error) if error.is::<ReplacementVetoed>() => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) async fn current(slot: &SubjectSlot) -> laravel::Result<Option<Uuid>> {
    let found = current_for_subjects(&slot.subject_type, std::slice::from_ref(&slot.subject_id), &slot.name).await?;

    Ok(found.get(&slot.subject_id).copied())
}

/// The current workflow of the named slot for each subject that has one.
pub(crate) async fn current_for_subjects(
    subject_type: &str,
    subject_ids: &[String],
    slot_name: &str,
) -> laravel::Result<HashMap<String, Uuid>> {
    let mut subjects_by_slot: HashMap<String, String> = HashMap::new();
    for subject_id in subject_ids {
        let slot = SubjectSlot::new(subject_type, subject_id.clone(), slot_name)?;
        subjects_by_slot.insert(slot.id(), slot.subject_id);
    }

    if subjects_by_slot.is_empty() {
        return Ok(HashMap::new());
    }

    let slot_ids: Vec<&String> = subjects_by_slot.keys().collect();
    let assignments = db::query!(
        "SELECT s.id, w.id FROM scarlett_subject_slots s
         JOIN scarlett_workflows w ON w.id = s.workflow_id
         WHERE s.id IN ({...slot_ids})"
    )
    .select_as::<(String, Uuid)>()
    .await?;

    Ok(assignments
        .into_iter()
        .filter_map(|(slot_id, workflow_id)| {
            subjects_by_slot
                .get(&slot_id)
                .map(|subject_id| (subject_id.clone(), workflow_id))
        })
        .collect())
}

const STEP_LOCK_CHUNK_SIZE: usize = 500;

/// A workflow locked for a subject deletion, with its steps.
#[derive(Debug, Clone, PartialEq)]
pub struct LockedWorkflow {
    pub workflow: WorkflowRecord,
    pub steps: Vec<StepRecord>,
}

/// Erase a subject's workflows, running or not, with their slots. Admission stops while it runs, and
/// `prepare` sees every locked workflow of the subject and of the guards; it returns false to veto.
pub(crate) async fn delete_subject<F>(
    scarlett: &Scarlett,
    subject: Subject,
    guards: Vec<Subject>,
    prepare: F,
) -> laravel::Result<bool>
where
    F: AsyncFnOnce(Vec<LockedWorkflow>) -> laravel::Result<bool> + Clone,
{
    let scarlett = scarlett.clone();

    let deleted = db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        admission::lock_exclusive().await?;

        let mut subjects = vec![subject.clone()];
        subjects.extend(guards);

        let locked = lock_workflows(&subjects).await?;
        let targets: Vec<Uuid> = locked
            .iter()
            .filter(|locked| {
                subject.matches(
                    locked.workflow.subject_type.as_deref(),
                    locked.workflow.subject_id.as_deref(),
                )
            })
            .map(|locked| locked.workflow.id)
            .collect();

        if !prepare(locked).await? {
            return Err(DeletionVetoed.into());
        }

        for workflow_id in targets {
            if !history::delete(&scarlett, workflow_id, true).await? {
                return Err(laravel::Error::msg("Revoked workflow history could not be deleted."));
            }
        }

        let slot_ids = db::query!(
            "SELECT id FROM scarlett_subject_slots
             WHERE subject_type = {subject.subject_type} AND subject_id = {subject.subject_id} FOR UPDATE"
        )
        .select_as::<String>()
        .await?;
        if !slot_ids.is_empty() {
            db::query!("DELETE FROM scarlett_subject_slots WHERE id IN ({...slot_ids})")
                .delete()
                .await?;
        }

        Ok(())
    })
    .await;

    match deleted {
        Ok(()) => Ok(true),
        Err(error) if error.is::<DeletionVetoed>() => Ok(false),
        Err(error) => Err(error),
    }
}

async fn lock_workflows(subjects: &[Subject]) -> laravel::Result<Vec<LockedWorkflow>> {
    let mut workflows: Vec<WorkflowRecord> = Vec::new();

    for subject in subjects {
        let found: Vec<WorkflowRecord> = db::query!(
            "SELECT * FROM scarlett_workflows
             WHERE subject_type = {subject.subject_type} AND subject_id = {subject.subject_id}
             ORDER BY id FOR UPDATE"
        )
        .select_as()
        .await?;

        for workflow in found {
            if !workflows.iter().any(|known| known.id == workflow.id) {
                workflows.push(workflow);
            }
        }
    }

    workflows.sort_by_key(|workflow| workflow.id);

    // One read per chunk of workflows, always in the same order, so two deletions cannot deadlock.
    let ids: Vec<Uuid> = workflows.iter().map(|workflow| workflow.id).collect();
    let mut steps_by_workflow: HashMap<Uuid, Vec<StepRecord>> = HashMap::new();
    for chunk in ids.chunks(STEP_LOCK_CHUNK_SIZE) {
        let chunk = chunk.to_vec();
        let steps: Vec<StepRecord> = db::query!(
            "SELECT * FROM scarlett_steps WHERE workflow_id IN ({...chunk}) ORDER BY workflow_id, id FOR UPDATE"
        )
        .select_as()
        .await?;

        for step in steps {
            steps_by_workflow.entry(step.workflow_id).or_default().push(step);
        }
    }

    Ok(workflows
        .into_iter()
        .map(|workflow| {
            let steps = steps_by_workflow.remove(&workflow.id).unwrap_or_default();

            LockedWorkflow { workflow, steps }
        })
        .collect())
}
