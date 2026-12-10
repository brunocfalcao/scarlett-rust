//! Port of tests/Collision/SubjectDeletionTest.php.

use std::sync::{Arc, Mutex};

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{Node, StepState, Subject, SubjectSlot, Workflow, WorkflowRecord};

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

async fn serializes_deletion_and_a_guarded_consumer_write_with_optional_rollback_veto(
    app: &Application,
    veto: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    harness::create_consumer_records().await;

    let subject = harness::consumer_record().await;
    let slot = SubjectSlot::new("consumer", subject.to_string(), "current")?;
    let flow = scarlett
        .replace(slot, async |_previous| Ok(Some(Workflow::new(vec![ok("active")]))))
        .await?
        .unwrap();
    let (id, attempt) = harness::claimed(&scarlett, flow.id, "active").await;
    let (writer, deleter) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            operation(async move {
                writer
                    .while_current(id, attempt, move || harness::increment(subject))
                    .await
            }),
            operation(async move {
                deleter
                    .delete_subject(
                        Subject::new("consumer", subject.to_string())?,
                        Vec::new(),
                        async move |_locked| {
                            let found = db::query!("SELECT id FROM consumer_records WHERE id = {subject} FOR UPDATE")
                                .select_as::<Uuid>()
                                .await?;
                            assert_eq!(found.len(), 1);
                            harness::increment(subject).await?;

                            Ok(!veto)
                        },
                    )
                    .await
            }),
        ],
    )
    .await?;

    assert_eq!(results[1], !veto);
    assert_eq!(harness::workflow_exists(flow.id).await, veto);
    assert_eq!(scarlett.is_current(id, attempt).await?, veto);
    assert_eq!(
        harness::writes(subject).await,
        Some(if veto { 1 } else { 1 + i64::from(results[0]) })
    );

    Ok(())
}

cases!(serializes_deletion_and_a_guarded_consumer_write_with_optional_rollback_veto:
    serializes_deletion_and_a_guarded_consumer_write(false),
    serializes_a_vetoed_deletion_and_a_guarded_consumer_write(true),
);

#[laravel::test(app = crate::harness::create)]
async fn stabilizes_a_related_subjects_running_state_veto_against_a_simultaneous_worker_claim(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let (subject, guard_subject) = (laravel::str::uuid().to_string(), laravel::str::uuid().to_string());
    let flow = scarlett
        .start(Workflow::new(vec![ok("target")]).for_subject("consumer", subject.clone()))
        .await?;
    let guard = scarlett
        .start(Workflow::new(vec![ok("send")]).for_subject("consumer", guard_subject.clone()))
        .await?;
    let send = step(guard.id, "send").await;
    let (id, attempt) = (send.id, send.attempt.unwrap());
    let (claimer, deleter) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Workflow(guard.id),
        vec![
            operation(async move { Ok(claimer.claim(id, attempt).await?.is_some()) }),
            operation(async move {
                deleter
                    .delete_subject(
                        Subject::new("consumer", subject)?,
                        vec![Subject::new("consumer", guard_subject)?],
                        async |locked| {
                            let running = locked
                                .iter()
                                .any(|flow| flow.steps.iter().any(|step| step.state == StepState::Running));

                            Ok(!running)
                        },
                    )
                    .await
            }),
        ],
    )
    .await?;

    assert!(results[0]);
    assert_eq!(status_of(guard.id).await, "running");
    assert!(scarlett.is_current(id, attempt).await?);
    assert_eq!(harness::workflow_exists(flow.id).await, !results[1]);

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn serializes_subject_deletion_with_independent_admission_and_consumer_existence_checks(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    harness::create_consumer_records().await;

    let subject = harness::consumer_record().await;
    let (admitter, deleter) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Control,
        vec![
            operation(async move {
                let admitted: laravel::Result<Uuid> = db::transaction(async move |_tx| {
                    let workflow = admitter
                        .start(
                            Workflow::new(vec![Node::of::<Echo>("admitted")])
                                .for_subject("consumer", subject.to_string()),
                        )
                        .await?;
                    let found = db::query!("SELECT id FROM consumer_records WHERE id = {subject} FOR UPDATE")
                        .select_as::<Uuid>()
                        .await?;
                    if found.is_empty() {
                        return Err(laravel::Error::msg("The consumer record is gone."));
                    }

                    Ok(workflow.id)
                })
                .await;

                match admitted {
                    Ok(id) => Ok((Some(id), false)),
                    Err(error) if error.to_string() == "The consumer record is gone." => Ok((None, false)),
                    Err(error) => Err(error),
                }
            }),
            operation(async move {
                let deleted = deleter
                    .delete_subject(
                        Subject::new("consumer", subject.to_string())?,
                        Vec::new(),
                        async move |_locked| {
                            let found = db::query!("SELECT id FROM consumer_records WHERE id = {subject} FOR UPDATE")
                                .select_as::<Uuid>()
                                .await?;
                            assert_eq!(found.len(), 1);
                            db::query!("DELETE FROM consumer_records WHERE id = {subject}")
                                .delete()
                                .await?;

                            Ok(true)
                        },
                    )
                    .await?;

                Ok((None, deleted))
            }),
        ],
    )
    .await?;

    assert!(results[1].1);
    assert_eq!(harness::writes(subject).await, None);
    assert_eq!(
        WorkflowRecord::for_subject("consumer", &subject.to_string())
            .await?
            .len(),
        0
    );

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn deletes_exact_subject_identities_despite_case_and_trailing_space_insensitive_database_comparisons(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let target = SubjectSlot::new("Document", "0", "current")?;
    let other_slots = [
        SubjectSlot::new("document", "0", "current")?,
        SubjectSlot::new("Document", "0 ", "current")?,
    ];
    let flow = scarlett
        .replace(target.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![ok("target")])))
        })
        .await?
        .unwrap();
    let mut others = Vec::new();
    for slot in &other_slots {
        others.push(
            scarlett
                .replace(slot.clone(), async |_previous| {
                    Ok(Some(Workflow::new(vec![ok("other")])))
                })
                .await?
                .unwrap()
                .id,
        );
    }

    assert!(
        scarlett
            .delete_subject(Subject::new("Document", "0")?, Vec::new(), async |_locked| Ok(true))
            .await?
    );

    assert!(!harness::workflow_exists(flow.id).await);
    assert_eq!(scarlett.current(&target).await?, None);
    for (slot, other) in other_slots.iter().zip(others) {
        assert_eq!(scarlett.current(slot).await?, Some(other));
        assert_eq!(status_of(other).await, "running");
    }

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn deletes_current_history_even_when_the_outer_transaction_predates_admission_or_completion(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let subject = laravel::str::uuid().to_string();
    let old = scarlett
        .start(Workflow::new(vec![ok("complete-later")]).for_subject("consumer", subject.clone()))
        .await?;
    let old_id = old.id;
    let admitted_later = Arc::new(Mutex::new(None));
    let (runner, deleter) = (scarlett.clone(), scarlett.clone());
    let (admitted, seen, later_subject, deleted_subject) = (
        Arc::clone(&admitted_later),
        Arc::clone(&admitted_later),
        subject.clone(),
        subject,
    );

    let deleted = harness::outer_transaction(
        operation(async move {
            assert_eq!(step(old_id, "complete-later").await.state, StepState::Queued);

            Ok(())
        }),
        operation(async move {
            run_step(&runner, old_id, "complete-later").await;
            let new = runner
                .start(Workflow::new(vec![ok("admit-later")]).for_subject("consumer", later_subject))
                .await?;
            *admitted.lock().unwrap() = Some(new.id);

            Ok(())
        }),
        operation(async move {
            let new_id = seen.lock().unwrap().expect("the later workflow was admitted");

            deleter
                .delete_subject(
                    Subject::new("consumer", deleted_subject)?,
                    Vec::new(),
                    async move |locked| {
                        let sole_state = |id: Uuid| {
                            let flow = locked
                                .iter()
                                .find(|flow| flow.workflow.id == id)
                                .expect("the workflow is locked");
                            assert_eq!(flow.steps.len(), 1);

                            flow.steps[0].state
                        };
                        assert_eq!(sole_state(old_id), StepState::Completed);
                        assert_eq!(sole_state(new_id), StepState::Queued);

                        Ok(true)
                    },
                )
                .await
        }),
        true,
    )
    .await?;

    assert!(deleted);
    assert!(!harness::workflow_exists(old_id).await);
    let admitted_later = admitted_later.lock().unwrap().unwrap();
    assert!(!harness::workflow_exists(admitted_later).await);

    Ok(())
}
