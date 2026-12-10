//! Port of tests/Collision/MigrationsTest.php. The crate ships one forward-only migration, so the
//! PHP rollback steps map to repeated migrate runs over committed workflow data (see PARITY.md).

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{Node, Workflow};

use crate::common::*;
use crate::harness;

#[laravel::test(app = crate::harness::create)]
async fn leaves_repeated_migrations_and_committed_workflow_data_untouched(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("existing")])).await?;
    let existing = step(flow.id, "existing").await;
    let id = existing.id;
    // A row admitted before execution options existed has no snapshot.
    db::query!("UPDATE scarlett_steps SET execution = NULL WHERE id = {id}")
        .update()
        .await?;

    app.command("migrate").await.assert_successful();
    let kept = step(flow.id, "existing").await;
    assert_eq!(kept.attempt, existing.attempt);
    assert_eq!(kept.execution, None);
    assert!(kept.not_before.is_none());

    app.command("migrate").await.assert_successful();
    run_step(&scarlett, flow.id, "existing").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn keeps_case_accent_and_trailing_space_keys_distinct(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    let keys = ["Review", "review", "cafe", "café", "tail", "tail "];

    let flow = scarlett
        .start(Workflow::new(keys.iter().map(|key| ok(key)).collect::<Vec<_>>()))
        .await?;
    for key in keys {
        run_step(&scarlett, flow.id, key).await;
    }

    assert_eq!(status_of(flow.id).await, "completed");
    let mut stored: Vec<String> = workflow(flow.id)
        .await
        .steps()
        .await?
        .into_iter()
        .map(|step| step.key)
        .collect();
    stored.sort();
    let mut expected: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
    expected.sort();
    assert_eq!(stored, expected);

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn stores_future_scheduled_dates_beyond_2038(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    let when: Timestamp = "2040-01-01T12:00:00Z".parse().unwrap();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<Echo>("future").not_before(when)]))
        .await?;
    let future = step(flow.id, "future").await;
    let id = future.id;

    assert_eq!(future.not_before, Some(when));
    assert_eq!(future.available_at, Some(when));
    let delivery = db::query!("SELECT available_at FROM scarlett_deliveries WHERE step_id = {id}")
        .select_one_as::<Timestamp>()
        .await?;
    assert_eq!(delivery, Some(when));

    app.command("migrate").await.assert_successful();
    assert_eq!(step(flow.id, "future").await.attempt, future.attempt);

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn preserves_exact_keys_and_far_future_dates_across_repeated_migrations(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    let when: Timestamp = "2040-01-01T00:00:00Z".parse().unwrap();

    let flow = scarlett.start(Workflow::new(vec![ok("Case"), ok("case")])).await?;
    let id = step(flow.id, "Case").await.id;
    db::query!("UPDATE scarlett_steps SET not_before = {when} WHERE id = {id}")
        .update()
        .await?;

    app.command("migrate").await.assert_successful();

    let mut keys: Vec<String> = workflow(flow.id)
        .await
        .steps()
        .await?
        .into_iter()
        .map(|step| step.key)
        .collect();
    keys.sort();
    assert_eq!(keys, vec!["Case", "case"]);
    assert_eq!(step(flow.id, "Case").await.not_before, Some(when));
    assert_eq!(step(flow.id, "case").await.not_before, None);

    Ok(())
}
