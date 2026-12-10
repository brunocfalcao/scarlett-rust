//! Port of tests/Feature/SubjectSlotsTest.php.

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{ExecuteStep, HistoryRecord, InvalidArgument, SubjectSlot, Workflow};
use serde_json::json;

use crate::common::*;

fn one(key: &'static str) -> Workflow {
    Workflow::new(vec![ok(key)])
}

#[laravel::test(app = crate::common::create)]
async fn replaces_only_a_named_current_slot_and_revokes_the_old_attempt_before_preparing_the_replacement(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let slot = SubjectSlot::new("document", "0", "current")?;
    assert_eq!(scarlett.current(&slot).await?, None);

    let old = scarlett
        .replace(slot.clone(), async |_previous| Ok(Some(one("old"))))
        .await?
        .unwrap();
    let mail = scarlett
        .replace(SubjectSlot::new("document", "0", "mail")?, async |_previous| {
            Ok(Some(one("mail")))
        })
        .await?
        .unwrap();
    let running = step(old.id, "old").await;
    let attempt = running.attempt.unwrap();
    scarlett.claim(running.id, attempt).await?;

    let (engine, old_id) = (scarlett.clone(), old.id);
    let next = scarlett
        .replace(slot.clone(), async move |previous| {
            assert_eq!(previous.map(|previous| previous.id), Some(old_id));
            assert!(
                !engine
                    .while_current(running.id, attempt, || async {
                        Err(laravel::Error::msg("Obsolete write"))
                    })
                    .await?
            );

            Ok(Some(one("new").metadata(json!({ "revision": 2 }))))
        })
        .await?
        .unwrap();

    assert_eq!(scarlett.current(&slot).await?, Some(next.id));
    assert_eq!(next.subject_type.as_deref(), Some("document"));
    assert_eq!(next.subject_id.as_deref(), Some("0"));
    assert_eq!(next.metadata, Some(json!({ "revision": 2 })));
    assert_eq!(status_of(old.id).await, "cancelled");
    assert_eq!(status_of(mail.id).await, "running");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rolls_back_cancellation_pointer_and_callback_writes_when_replacement_is_vetoed(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let slot = SubjectSlot::new("document", "42", "current")?;

    let old = scarlett
        .replace(slot.clone(), async |_previous| Ok(Some(one("old"))))
        .await?
        .unwrap();
    let running = step(old.id, "old").await;
    let attempt = running.attempt.unwrap();
    scarlett.claim(running.id, attempt).await?;
    let history = HistoryRecord::for_step(running.id).await?.len();
    let metadata = workflow(old.id).await.metadata;

    let result = scarlett
        .replace(slot.clone(), async |previous| {
            let id = previous.unwrap().id;
            let marked = json!({ "must_rollback": true });
            db::query!("UPDATE scarlett_workflows SET metadata = {marked} WHERE id = {id}")
                .update()
                .await?;

            Ok(None)
        })
        .await?;

    assert!(result.is_none());
    assert_eq!(scarlett.current(&slot).await?, Some(old.id));
    assert!(scarlett.is_current(running.id, attempt).await?);
    assert_eq!(workflow(old.id).await.metadata, metadata);
    assert_eq!(status_of(old.id).await, "running");
    assert_eq!(HistoryRecord::for_step(running.id).await?.len(), history);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rolls_back_a_failed_definition_or_callback_and_never_publishes_replacement_jobs(
    _app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = scarlett();

    for invalid in [true, false] {
        let slot = SubjectSlot::new("document", format!("42-{invalid}"), "current")?;
        let old = scarlett
            .replace(slot.clone(), async |_previous| Ok(Some(one("old"))))
            .await?
            .unwrap();
        let pushed = fake.pushed::<ExecuteStep>().len();

        let error = scarlett
            .replace(slot.clone(), async move |_previous| {
                if invalid {
                    return Ok(Some(Workflow::new(vec![])));
                }

                Err(laravel::Error::msg("Consumer refused"))
            })
            .await
            .unwrap_err();

        assert_eq!(error.is::<InvalidArgument>(), invalid);
        assert_eq!(
            error.to_string(),
            if invalid {
                "A workflow needs at least one step."
            } else {
                "Consumer refused"
            }
        );
        assert_eq!(scarlett.current(&slot).await?, Some(old.id));
        assert_eq!(status_of(old.id).await, "running");
        assert_eq!(fake.pushed::<ExecuteStep>().len(), pushed);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_slot_identities_exact_and_handles_held_completed_and_deleted_current_workflows(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let slot = SubjectSlot::new("Document", "42", "current")?;

    scarlett.cooldown().await?;
    let flow = scarlett
        .replace(slot.clone(), async |_previous| Ok(Some(one("held"))))
        .await?
        .unwrap();
    assert_eq!(flow.status, "held");
    assert_eq!(
        scarlett
            .current(&SubjectSlot::new("document", "42", "current")?)
            .await?,
        None
    );
    assert_ne!(slot.id(), SubjectSlot::new("document", "42", "current")?.id());

    scarlett.reopen().await?;
    run_step(&scarlett, flow.id, "held").await;
    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(scarlett.current(&slot).await?, Some(flow.id));

    assert!(scarlett.delete(flow.id, false).await?);
    assert_eq!(scarlett.current(&slot).await?, None);

    let next = scarlett
        .replace(slot.clone(), async |previous| {
            assert!(previous.is_none());

            Ok(Some(one("next")))
        })
        .await?
        .unwrap();
    assert_eq!(scarlett.current(&slot).await?, Some(next.id));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn defers_publication_to_the_outer_commit_and_restores_replacement_on_outer_rollback(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let (scarlett, wire) = wired(|_| {});
    let slot = SubjectSlot::new("document", "outer-transaction", "current")?;

    let old = scarlett
        .replace(slot.clone(), async |_previous| Ok(Some(one("old"))))
        .await?
        .unwrap();
    assert_eq!(wire.step_count(), 1);

    let (engine, inner_slot, inner_wire) = (scarlett.clone(), slot.clone(), wire.clone());
    let rolled_back: laravel::Result<()> = db::transaction(async move |_tx| {
        let replacement = engine
            .replace(inner_slot.clone(), async |_previous| Ok(Some(one("new"))))
            .await?
            .unwrap();
        assert_eq!(engine.current(&inner_slot).await?, Some(replacement.id));
        assert_eq!(inner_wire.step_count(), 1);

        Err(laravel::Error::msg("outer rollback"))
    })
    .await;

    assert_eq!(rolled_back.unwrap_err().to_string(), "outer rollback");
    assert_eq!(scarlett.current(&slot).await?, Some(old.id));
    assert_eq!(status_of(old.id).await, "running");
    assert_eq!(wire.step_count(), 1);

    let (engine, inner_slot, inner_wire) = (scarlett.clone(), slot.clone(), wire.clone());
    let committed = db::transaction(async move |_tx| {
        let replacement = engine
            .replace(inner_slot, async |_previous| Ok(Some(one("committed"))))
            .await?
            .unwrap();
        assert_eq!(
            inner_wire.step_count(),
            1,
            "nothing is published before the outer commit"
        );

        Ok(replacement.id)
    })
    .await?;

    assert_eq!(scarlett.current(&slot).await?, Some(committed));
    assert_eq!(status_of(old.id).await, "cancelled");
    assert_eq!(wire.step_count(), 2);

    Ok(())
}
