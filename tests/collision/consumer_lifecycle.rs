//! Port of tests/Collision/ConsumerLifecycleTest.php.

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{FailureStatus, Node, Scarlett, SubjectSlot, Workflow};

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

fn replacement(scarlett: &Scarlett, slot: &SubjectSlot) -> harness::Operation<Option<Uuid>> {
    let (scarlett, slot) = (scarlett.clone(), slot.clone());

    operation(async move {
        let replaced = scarlett
            .replace(slot, async |_previous| {
                Ok(Some(Workflow::new(vec![Node::of::<Echo>("replaced")])))
            })
            .await?;

        Ok(replaced.map(|workflow| workflow.id))
    })
}

#[laravel::test(app = crate::harness::create)]
async fn serializes_competing_replacements_for_the_same_slot_without_consumer_retries(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let subject = laravel::str::uuid().to_string();
    let slot = SubjectSlot::new("consumer", subject.clone(), "current")?;
    let old = scarlett
        .replace(slot.clone(), async |_previous| Ok(Some(Workflow::new(vec![ok("old")]))))
        .await?
        .unwrap();
    let other = scarlett
        .replace(
            SubjectSlot::new("consumer", subject.clone(), "mail")?,
            async |_previous| Ok(Some(Workflow::new(vec![ok("mail")]))),
        )
        .await?
        .unwrap();

    let ids = race(
        Lock::Slot(slot.id()),
        vec![replacement(&scarlett, &slot), replacement(&scarlett, &slot)],
    )
    .await?;
    let ids: Vec<Uuid> = ids.into_iter().map(Option::unwrap).collect();

    assert_ne!(ids[0], ids[1]);
    let current = scarlett.current(&slot).await?.unwrap();
    assert!(ids.contains(&current));
    assert_eq!(status_of(old.id).await, "cancelled");
    assert_eq!(status_of(other.id).await, "running");

    let superseded = ids.into_iter().find(|id| *id != current).unwrap();
    assert_eq!(status_of(superseded).await, "cancelled");
    assert_eq!(status_of(current).await, "running");

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn serializes_first_admission_of_a_subject_slot(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    let slot = SubjectSlot::new("consumer", laravel::str::uuid().to_string(), "current")?;

    let ids = race(
        Lock::Control,
        vec![replacement(&scarlett, &slot), replacement(&scarlett, &slot)],
    )
    .await?;
    let ids: Vec<Uuid> = ids.into_iter().map(Option::unwrap).collect();

    assert_ne!(ids[0], ids[1]);
    assert!(ids.contains(&scarlett.current(&slot).await?.unwrap()));
    let mut running = 0;
    for id in ids {
        running += i32::from(status_of(id).await == "running");
    }
    assert_eq!(running, 1);

    Ok(())
}

async fn keeps_workflow_before_consumer_lock_ordering_when_replacing_against_a_guarded_writer(
    app: &Application,
    veto: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    harness::create_consumer_records().await;

    let record = harness::consumer_record().await;
    let slot = SubjectSlot::new("consumer", record.to_string(), "current")?;
    let old = scarlett
        .replace(slot.clone(), async |_previous| Ok(Some(Workflow::new(vec![ok("old")]))))
        .await?
        .unwrap();
    let (id, attempt) = harness::claimed(&scarlett, old.id, "old").await;
    let (writer, replacer, replaced_slot) = (scarlett.clone(), scarlett.clone(), slot.clone());

    let results = race(
        Lock::Workflow(old.id),
        vec![
            operation(async move {
                Ok((
                    writer
                        .while_current(id, attempt, move || harness::increment(record))
                        .await?,
                    None,
                ))
            }),
            operation(async move {
                let replaced = replacer
                    .replace(replaced_slot, async move |_previous| {
                        let found = db::query!("SELECT id FROM consumer_records WHERE id = {record} FOR UPDATE")
                            .select_as::<Uuid>()
                            .await?;
                        assert_eq!(found.len(), 1);
                        harness::increment(record).await?;

                        Ok(if veto {
                            None
                        } else {
                            Some(Workflow::new(vec![Node::of::<Echo>("replaced")]))
                        })
                    })
                    .await?;

                Ok((false, replaced.map(|workflow| workflow.id)))
            }),
        ],
    )
    .await?;

    assert_eq!(
        harness::writes(record).await,
        Some(if veto { 1 } else { 1 + i64::from(results[0].0) })
    );
    assert_eq!(scarlett.is_current(id, attempt).await?, veto);
    assert_eq!(
        scarlett.current(&slot).await?,
        if veto { Some(old.id) } else { results[1].1 }
    );
    assert_eq!(results[1].1.is_none(), veto);

    Ok(())
}

cases!(keeps_workflow_before_consumer_lock_ordering_when_replacing_against_a_guarded_writer:
    keeps_workflow_before_consumer_lock_ordering_when_a_replacement_is_vetoed(true),
    keeps_workflow_before_consumer_lock_ordering_when_a_replacement_goes_through(false),
);

#[laravel::test(app = crate::harness::create)]
async fn claims_a_failure_hook_only_once_under_duplicate_worker_delivery_and_fences_an_expired_handler(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    harness::create_consumer_records().await;

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<FailureAware>("action")
                .input("name", "action")
                .input("mode", "fail"),
        ]))
        .await?;
    let failure = harness::failed_hook(&scarlett, flow.id, "action").await;
    let (failure_id, attempt, step_id, workflow_id) = (failure.id, failure.attempt.unwrap(), failure.step_id, flow.id);

    let claim = || {
        let scarlett = scarlett.clone();

        operation(async move { Ok(scarlett.claim_failure(failure_id, attempt).await?.is_some()) })
    };
    let claims = race(Lock::Workflow(flow.id), vec![claim(), claim()]).await?;
    assert_eq!(claims.iter().filter(|claimed| **claimed).count(), 1, "{claims:?}");
    assert_eq!(harness::failure(failure_id).await.status, FailureStatus::Running);

    let record = harness::consumer_record().await;
    harness::expire_failure_lease(failure_id).await;
    let (recoverer, context) = (
        scarlett.clone(),
        scarlett.context(workflow_id, step_id, attempt, 0, Some(failure_id)),
    );

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            operation(async move { recoverer.recover_failure(failure_id).await }),
            operation(async move { context.while_current(move || harness::increment(record)).await }),
        ],
    )
    .await?;

    assert_eq!(results, vec![true, false]);
    assert_eq!(harness::writes(record).await, Some(0));
    let recovered = harness::failure(failure_id).await;
    assert_eq!(recovered.status, FailureStatus::Queued);
    assert_eq!(recovered.failures, 1);

    Ok(())
}
