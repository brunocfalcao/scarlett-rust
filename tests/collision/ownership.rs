//! Port of tests/Collision/OwnershipTest.php.

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{Decision, StepState, Workflow, WorkflowRecord};
use serde_json::json;

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

#[laravel::test(app = crate::harness::create)]
async fn admits_exactly_one_of_two_concurrent_workers_for_the_same_attempt(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let queued = step(flow.id, "a").await;
    assert_eq!(queued.state, StepState::Queued);
    let (id, attempt) = (queued.id, queued.attempt.unwrap());

    let claim = || {
        let scarlett = scarlett.clone();
        operation(async move { Ok(scarlett.claim(id, attempt).await?.is_some()) })
    };
    let results = race(Lock::Workflow(flow.id), vec![claim(), claim()]).await?;

    assert_eq!(results.iter().filter(|claimed| **claimed).count(), 1, "{results:?}");
    assert_eq!(step(flow.id, "a").await.state, StepState::Running);

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn serializes_cancellation_against_a_worker_start(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let queued = step(flow.id, "a").await;
    let (id, attempt) = (queued.id, queued.attempt.unwrap());
    let (claimer, canceller) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            operation(async move { Ok(claimer.claim(id, attempt).await?.is_some()) }),
            operation(async move { canceller.cancel(id, false).await }),
        ],
    )
    .await?;

    assert_eq!(results.iter().filter(|won| **won).count(), 1, "{results:?}");
    assert_eq!(
        step(flow.id, "a").await.state,
        if results[0] {
            StepState::Running
        } else {
            StepState::Cancelled
        }
    );

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn releases_a_parallel_successor_only_once_under_simultaneous_completion(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![ok("a"), ok("b"), ok("next").stage(1)]))
        .await?;
    let mut operations = Vec::new();
    for key in ["a", "b"] {
        let running = step(flow.id, key).await;
        let (id, attempt) = (running.id, running.attempt.unwrap());
        scarlett.claim(id, attempt).await?;
        assert!(scarlett.save_action(id, attempt, json!(key)).await?);

        let scarlett = scarlett.clone();
        operations.push(operation(async move { scarlett.finish(id, attempt).await }));
    }
    assert_eq!(states_of(flow.id).await["next"], "pending");

    let results = race(Lock::Workflow(flow.id), operations).await?;

    assert_eq!(results, vec![true, true]);
    assert_eq!(
        states_of(flow.id).await,
        states([("a", "completed"), ("b", "completed"), ("next", "queued")])
    );
    let next = step(flow.id, "next").await.id;
    let deliveries = db::query!("SELECT count(*) FROM scarlett_deliveries WHERE step_id = {next}")
        .select_one_as::<i64>()
        .await?;
    assert_eq!(deliveries, Some(1));

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn rejects_an_expired_worker_while_recovery_creates_a_fresh_attempt(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let original = step(flow.id, "a").await;
    let (id, attempt) = (original.id, original.attempt.unwrap());
    scarlett.claim(id, attempt).await?;
    expire_lease(id).await;
    let (recoverer, stale) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            operation(async move { recoverer.recover(id).await }),
            operation(async move { stale.decide(id, attempt, Decision::fail()).await }),
        ],
    )
    .await?;

    assert_eq!(results, vec![true, false]);
    let recovered = step(flow.id, "a").await;
    assert_eq!(recovered.state, StepState::Queued);
    assert_eq!(recovered.failures, 1);
    assert_ne!(recovered.attempt, Some(attempt));

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn serializes_admission_against_cooldown_without_partially_starting_a_held_workflow(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    let (admitter, cooler) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Control,
        vec![
            operation(async move { Ok(Some(admitter.start(Workflow::new(vec![ok("admitted")])).await?.id)) }),
            operation(async move {
                cooler.cooldown().await?;

                Ok(None)
            }),
        ],
    )
    .await?;

    let flow = WorkflowRecord::find(results[0].unwrap()).await?.unwrap();
    assert!(matches!(flow.status.as_str(), "held" | "running"), "{}", flow.status);
    let held = flow.status == "held";
    assert_eq!(
        step(flow.id, "admitted").await.state,
        if held { StepState::Pending } else { StepState::Queued }
    );
    assert_eq!(flow.started_at.is_none(), held);

    let next = scarlett.start(Workflow::new(vec![ok("next")])).await?;
    assert_eq!(next.status, "held");

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn serializes_consumer_database_writes_with_workflow_revocation_and_rejects_every_later_write(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    harness::create_consumer_records().await;

    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    let record = harness::consumer_record().await;
    let running = step(flow.id, "a").await;
    let (id, attempt, workflow_id) = (running.id, running.attempt.unwrap(), flow.id);
    scarlett.claim(id, attempt).await?;
    assert_eq!(harness::writes(record).await, Some(0));
    let (writer, revoker) = (scarlett.clone(), scarlett.clone());

    let results = race(
        Lock::Workflow(flow.id),
        vec![
            operation(async move {
                writer
                    .while_current(id, attempt, move || harness::increment(record))
                    .await
            }),
            operation(async move { revoker.cancel_workflow(workflow_id).await }),
        ],
    )
    .await?;

    assert!(results[1]);
    assert_eq!(harness::writes(record).await, Some(i64::from(results[0])));
    assert_eq!(status_of(flow.id).await, "cancelled");

    assert!(
        !scarlett
            .while_current(id, attempt, move || harness::increment(record))
            .await?
    );
    assert_eq!(harness::writes(record).await, Some(i64::from(results[0])));

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn fences_conflicting_admission_while_creating_a_workflow(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let outcome: laravel::Result<()> = db::transaction(async move |_tx| {
        let flow = scarlett.start(Workflow::new(vec![ok("shared-gate")])).await?;
        assert_eq!(flow.status, "running");

        // Another connection may still read the gate, but cannot take it for a change of state.
        let probe = db::default_connection()?.outside_transaction();
        let shared = probe
            .query(db::sqlx::AssertSqlSafe(
                "SELECT id::text FROM scarlett_control WHERE id = 'admission' FOR SHARE NOWAIT".to_owned(),
            ))
            .select_as::<String>()
            .await?;
        assert_eq!(shared, vec!["admission".to_owned()]);

        let exclusive = probe
            .query(db::sqlx::AssertSqlSafe(
                "SELECT id::text FROM scarlett_control WHERE id = 'admission' FOR UPDATE NOWAIT".to_owned(),
            ))
            .select_as::<String>()
            .await
            .unwrap_err();
        assert!(exclusive.to_string().contains("could not obtain lock"), "{exclusive}");

        Err(laravel::Error::msg("roll back the admission"))
    })
    .await;

    assert_eq!(outcome.unwrap_err().to_string(), "roll back the admission");
    let workflows = db::query!("SELECT count(*) FROM scarlett_workflows")
        .select_one_as::<i64>()
        .await?;
    assert_eq!(workflows, Some(0));

    Ok(())
}
