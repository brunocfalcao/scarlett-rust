//! Port of tests/Feature/StorageTest.php. The model-reference and date-payload cases belong to the
//! PHP payload codec and have no counterpart (see PARITY.md).

use laravel::queue;
use laravel::str;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    DEFAULT_BATCH_SIZE, Decision, Node, Outcome, RecordNotFound, Scarlett, Workflow, WorkflowRecord, clock,
};

use crate::common::*;

fn echo(key: &str) -> Node {
    Node::of::<Echo>(key)
}

#[laravel::test(app = crate::common::create)]
async fn purges_only_archived_settled_history_and_preserves_active_and_newer_workflows(
    app: Application,
) -> laravel::Result<()> {
    app.freeze_second();
    let scarlett = Scarlett::resolve().await?;

    let settled = scarlett.start(Workflow::new(vec![echo("done")])).await?;
    let untouched = scarlett.start(Workflow::new(vec![echo("new")])).await?;
    assert_eq!(status_of(settled.id).await, "completed");

    let _queue = queue::fake();
    let active = scarlett.start(Workflow::new(vec![echo("active")])).await?;

    assert!(!scarlett.archive(active.id).await?);
    assert!(scarlett.archive(settled.id).await?);

    app.travel(1.seconds());

    assert_eq!(scarlett.purge(clock::now(), DEFAULT_BATCH_SIZE).await?, 1);
    assert_eq!(WorkflowRecord::find(settled.id).await?, None);
    assert_eq!(step_count(settled.id).await, 0);
    assert_eq!(status_of(untouched.id).await, "completed");
    assert_eq!(status_of(active.id).await, "running");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn dispatches_eligible_priority_order_and_keeps_queue_routing_per_step(_app: Application) -> laravel::Result<()> {
    let (scarlett, wire) = wired(|_| {});

    let flow = scarlett
        .start(Workflow::new(vec![
            echo("low").priority(1).queue("slow"),
            echo("high").priority(10).queue("urgent"),
            echo("later").stage(1).priority(100),
        ]))
        .await?;

    let queues: Vec<String> = wire
        .steps
        .lock()
        .unwrap()
        .iter()
        .map(|dispatch| dispatch.queue.clone())
        .collect();
    assert_eq!(queues, vec!["urgent", "slow"]);
    assert_eq!(
        states_of(flow.id).await,
        states([("high", "queued"), ("later", "pending"), ("low", "queued")])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn purges_by_the_cutoff_instant_regardless_of_its_timezone(app: Application) -> laravel::Result<()> {
    // 05:00 UTC written in New York, Tokyo and UTC wall-clock time.
    for cutoff in [
        "2026-01-01T00:00:00-05:00",
        "2026-01-01T14:00:00+09:00",
        "2026-01-01T05:00:00Z",
    ] {
        app.travel_to("2026-01-01T03:00:00Z".parse::<Timestamp>().unwrap());
        let scarlett = Scarlett::resolve().await?;

        let old = scarlett.start(Workflow::new(vec![echo("old")])).await?;
        assert!(scarlett.archive(old.id).await?);

        app.travel(3.hours());
        let new = scarlett.start(Workflow::new(vec![echo("new")])).await?;
        assert!(scarlett.archive(new.id).await?);

        let cutoff: Timestamp = cutoff.parse().unwrap();
        assert_eq!(cutoff, "2026-01-01T05:00:00Z".parse::<Timestamp>().unwrap());
        assert_eq!(status_of(old.id).await, "completed");

        assert_eq!(scarlett.purge(cutoff, DEFAULT_BATCH_SIZE).await?, 1);
        assert_eq!(scarlett.purge(cutoff, DEFAULT_BATCH_SIZE).await?, 0);
        assert_eq!(WorkflowRecord::find(old.id).await?, None);
        assert_eq!(status_of(new.id).await, "completed");

        // Leave nothing behind for the next cutoff.
        assert!(scarlett.delete(new.id, false).await?);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_unknown_archive_exceptional_and_unknown_deletion_idempotent(_app: Application) -> laravel::Result<()> {
    let scarlett = scarlett();
    let id = str::uuid();

    let error = scarlett.archive(id).await.unwrap_err();
    assert!(error.is::<RecordNotFound>());
    assert_eq!(error.to_string(), "No query results for WorkflowRecord.");

    assert!(!scarlett.delete(id, false).await?);
    assert!(!scarlett.delete(id, true).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn inherits_an_owner_priority_and_queue_for_runtime_children(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![echo("parent").priority(9)])).await?;
    let parent = step(flow.id, "parent").await;
    scarlett.claim(parent.id, parent.attempt.unwrap()).await?;

    assert!(
        scarlett
            .decide(
                parent.id,
                parent.attempt.unwrap(),
                Decision::children(Outcome::children(vec![echo("inherited")]))
            )
            .await?
    );

    let children = children_of(flow.id, "parent").await;
    assert_eq!(children.len(), 1);
    assert_eq!(step(flow.id, "parent").await.priority, 9);
    assert_eq!(children[0].priority, 9);
    assert_eq!(children[0].queue, parent.queue);
    assert_eq!(children[0].connection, parent.connection);

    Ok(())
}
