//! Port of tests/Collision/ScaleAndChaosCollisionTest.php.

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{Node, StepState, Subject, SubjectSlot, Workflow, WorkflowRecord, clock};
use serde_json::json;

use crate::common::*;
use crate::harness::{self, Lock, operation, race};
use crate::queue_redis;

#[laravel::test(app = crate::harness::create)]
async fn serializes_a_10_way_concurrent_subject_slot_replace_stampede_across_10_connections(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    harness::create_consumer_records().await;

    let subject_id = unique("stampede");
    let slot = SubjectSlot::new("consumer", subject_id.clone(), "current")?;
    let record = harness::consumer_record().await;
    let seed = scarlett
        .replace(slot.clone(), async |_previous| {
            Ok(Some(Workflow::new(vec![Node::of::<Echo>("seed")])))
        })
        .await?
        .unwrap();

    let operations = (0..10)
        .map(|_| {
            let (scarlett, slot) = (scarlett.clone(), slot.clone());

            operation(async move {
                let replaced = scarlett
                    .replace(slot, async move |_previous| {
                        let found = db::query!("SELECT id FROM consumer_records WHERE id = {record} FOR UPDATE")
                            .select_as::<Uuid>()
                            .await?;
                        assert_eq!(found.len(), 1);
                        harness::increment(record).await?;

                        Ok(Some(Workflow::new(vec![Node::of::<Echo>("replaced")])))
                    })
                    .await?;

                Ok(replaced.unwrap().id)
            })
        })
        .collect();
    let created = race(Lock::Slot(slot.id()), operations).await?;

    let winner = scarlett.current(&slot).await?.unwrap();
    assert_eq!(created.len(), 10);
    let mut unique_ids = created.clone();
    unique_ids.sort();
    unique_ids.dedup();
    assert_eq!(unique_ids.len(), 10);
    assert!(created.contains(&winner));
    assert_eq!(harness::writes(record).await, Some(10));

    let workflows = WorkflowRecord::for_subject("consumer", &subject_id).await?;
    assert_eq!(workflows.len(), 11);
    let running: Vec<Uuid> = workflows
        .iter()
        .filter(|flow| flow.status == "running")
        .map(|flow| flow.id)
        .collect();
    assert_eq!(running, vec![winner]);
    let cancelled: Vec<&WorkflowRecord> = workflows.iter().filter(|flow| flow.status == "cancelled").collect();
    assert_eq!(cancelled.len(), 10);
    assert_eq!(status_of(seed.id).await, "cancelled");
    assert!(cancelled.iter().all(|flow| flow.finished_at.is_some()));
    let slot_id = slot.id();
    let held = db::query!("SELECT workflow_id FROM scarlett_subject_slots WHERE id = {slot_id}")
        .select_one_as::<Uuid>()
        .await?;
    assert_eq!(held, Some(winner));

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn releases_a_12_way_parallel_barrier_exactly_once_under_12_connection_simultaneous_finish_contention(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let mut nodes: Vec<Node> = (0..12).map(|index| ok(&format!("branch-{index}"))).collect();
    nodes.push(ok("join").stage(1));
    let flow = scarlett.start(Workflow::new(nodes)).await?;
    let mut operations = Vec::new();
    for index in 0..12 {
        let key = format!("branch-{index}");
        operations.push(harness::finish(
            &scarlett,
            harness::saved(&scarlett, flow.id, &key, json!(key)).await,
        ));
    }

    let results = race(Lock::Workflow(flow.id), operations).await?;

    assert_eq!(results.iter().filter(|finished| **finished).count(), 12);
    let join = step(flow.id, "join").await;
    assert_eq!(join.state, StepState::Queued);
    assert_eq!(harness::delivery_count(join.id).await, 1);

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn handles_2000_workflow_scale_for_current_for_subjects_selective_recovery_batched_retention_and_throttle_pruning(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let now = clock::now();
    let old = clock::after(now, -45 * 86_400);
    let (leased, expired) = (clock::after(now, 600), clock::after(now, -1));
    db::query!(
        "INSERT INTO scarlett_workflows
            (id, status, subject_type, subject_id, started_at, finished_at, archived_at, created_at, updated_at)
         SELECT ('00000000-0000-4000-8000-' || lpad(to_hex(i), 12, '0'))::uuid,
                CASE WHEN i < 1500 THEN 'completed' ELSE 'running' END,
                CASE WHEN i >= 1499 AND i < 1999 THEN 'position' END,
                CASE WHEN i >= 1499 AND i < 1999 THEN 'pos-' || (i - 1499) END,
                {old}, CASE WHEN i < 1500 THEN {old} END, CASE WHEN i < 1000 THEN {old} END, {old}, {old}
         FROM generate_series(0, 1999) AS i"
    )
    .insert()
    .await?;

    let (dependencies, inputs) = (json!([]), json!({}));
    let execution = json!({
        "worker_timeout": 240,
        "lease_seconds": 300,
        "retry": { "attempts": 3, "backoff_seconds": [0] },
        "verification": { "attempts": 3, "backoff_seconds": [0] },
    });
    db::query!(
        "INSERT INTO scarlett_steps
            (id, workflow_id, key, class, state, dependencies, inputs, execution, priority, queue, attempt, failures,
             verifications, action_completed, available_at, lease_until, started_at, finished_at, created_at, updated_at)
         SELECT ('00000000-0000-4000-9000-' || lpad(to_hex(i), 12, '0'))::uuid,
                ('00000000-0000-4000-8000-' || lpad(to_hex(i), 12, '0'))::uuid,
                'work', 'echo', CASE WHEN i < 1500 THEN 'completed' ELSE 'running' END,
                {dependencies}, {inputs}, {execution}, 0, 'scarlett', gen_random_uuid(), 0, 0, false, {now},
                CASE WHEN i = 1999 THEN {expired} WHEN i >= 1500 THEN {leased} END,
                {old}, CASE WHEN i < 1500 THEN {old} END, {old}, {old}
         FROM generate_series(0, 1999) AS i"
    )
    .insert()
    .await?;

    let workflow_of = |index: i64| Uuid::parse_str(&format!("00000000-0000-4000-8000-{index:012x}")).unwrap();
    let mut subject_ids = Vec::new();
    for index in 1499..1999_i64 {
        let subject_id = format!("pos-{}", index - 1499);
        let (id, workflow_id) = (
            SubjectSlot::new("position", subject_id.clone(), "main")?.id(),
            workflow_of(index),
        );
        db::query!(
            "INSERT INTO scarlett_subject_slots (id, subject_type, subject_id, name, workflow_id)
             VALUES ({id}, 'position', {subject_id}, 'main', {workflow_id})"
        )
        .insert()
        .await?;
        subject_ids.push(subject_id);
    }

    let (expired_ms, future_ms) = (
        clock::after(now, -5).as_millisecond(),
        clock::after(now, 300).as_millisecond(),
    );
    let empty = json!([]);
    db::query!(
        "INSERT INTO scarlett_throttles (id, grants, max_requests, per_seconds, expires_at)
         SELECT encode(sha256(convert_to('expired-' || i, 'UTF8')), 'hex'), {empty}, 1, 60, {expired_ms} FROM generate_series(0, 1499) AS i"
    )
    .insert()
    .await?;
    db::query!(
        "INSERT INTO scarlett_throttles (id, grants, max_requests, per_seconds, expires_at)
         SELECT encode(sha256(convert_to('active-' || i, 'UTF8')), 'hex'), {empty}, 1, 60, {future_ms} FROM generate_series(0, 4) AS i"
    )
    .insert()
    .await?;

    assert_eq!(
        scarlett
            .current_for_subjects("position", &subject_ids, "main")
            .await?
            .len(),
        500
    );
    assert!(scarlett.stalled(None).await?);

    let recovered = app.command("scarlett:recover").await;
    recovered.assert_successful();
    recovered.assert_error_output_contains("Recovered 1 execution(s).");
    assert!(!scarlett.stalled(None).await?);
    let stalled = workflow_of(1999);
    assert_eq!(step(stalled, "work").await.state, StepState::Queued);
    assert_eq!(status_of(stalled).await, "running");

    let archived = app.command_args(["scarlett:archive", "--days=30", "--batch=250"]).await;
    archived.assert_successful();
    archived.assert_error_output_contains("Archived 500 workflow(s).");
    let purged = app.command_args(["scarlett:purge", "--days=30", "--batch=250"]).await;
    purged.assert_successful();
    purged.assert_error_output_contains("Purged 1000 workflow(s).");
    let workflows = db::query!("SELECT count(*) FROM scarlett_workflows")
        .select_one_as::<i64>()
        .await?;
    assert_eq!(workflows, Some(1000));

    app.command_args(["scarlett:prune-throttles", "--batch=500"])
        .await
        .assert_successful();
    let throttles = db::query!("SELECT count(*) FROM scarlett_throttles")
        .select_one_as::<i64>()
        .await?;
    assert_eq!(throttles, Some(5));

    Ok(())
}

#[laravel::test(app = crate::queue_redis::create)]
async fn survives_multi_worker_redis_chaos_with_cooldown_pulses_slot_replacements_and_subject_deletions(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let scarlett = queue_redis::scarlett();
    let queue = queue_redis::queue_name("chaos");

    let mut runtime = Vec::new();
    for index in 0..8 {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<RuntimeParent>("root")
                    .queue(queue.clone())
                    .input("depth", 1)
                    .input("value", format!("ok-{index}")),
                Node::of::<Echo>("after")
                    .stage(1)
                    .queue(queue.clone())
                    .input_from("value", "root"),
            ]))
            .await?;
        runtime.push(flow.id);
    }
    let mut replacements = Vec::new();
    for index in 0..4 {
        let slot = SubjectSlot::new("order", format!("ord-{index}"), "primary")?;
        let (first_queue, second_queue) = (queue.clone(), queue.clone());
        scarlett
            .replace(slot.clone(), async move |_previous| {
                Ok(Some(Workflow::new(vec![ok("first").queue(first_queue)])))
            })
            .await?;
        let replaced = scarlett
            .replace(slot.clone(), async move |_previous| {
                Ok(Some(Workflow::new(vec![
                    Node::of::<Echo>("second")
                        .queue(second_queue)
                        .input("value", format!("replaced-{index}")),
                ])))
            })
            .await?
            .unwrap();
        replacements.push((slot, replaced.id));
    }
    let victim_queue = queue.clone();
    let deleted = scarlett
        .replace(
            SubjectSlot::new("order", "ord-delete", "primary")?,
            async move |_previous| {
                Ok(Some(Workflow::new(vec![
                    Node::of::<Echo>("victim").queue(victim_queue).input("value", "victim"),
                ])))
            },
        )
        .await?
        .unwrap();

    scarlett.cooldown().await?;
    let held = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("held-after-pulse")
                .queue(queue.clone())
                .input("value", "pulse-ok"),
        ]))
        .await?;
    assert_eq!(held.status, "held");
    scarlett.reopen().await?;
    assert!(
        scarlett
            .delete_subject(Subject::new("order", "ord-delete")?, Vec::new(), async |_locked| Ok(
                true
            ))
            .await?
    );

    tokio::join!(
        queue_redis::work(&app, &queue, 1),
        queue_redis::work(&app, &queue, 1),
        queue_redis::work(&app, &queue, 1),
        queue_redis::work(&app, &queue, 1)
    );
    // A worker that found the queue empty between two stages leaves the rest to the next pass.
    queue_redis::work(&app, &queue, 1).await;
    queue_redis::forget(&queue).await;

    for (index, workflow_id) in runtime.into_iter().enumerate() {
        assert_eq!(status_of(workflow_id).await, "completed", "runtime workflow {index}");
        assert_eq!(
            step(workflow_id, "after").await.result,
            Some(json!(format!("ok-{index}")))
        );
    }
    for (slot, expected) in replacements {
        assert_eq!(status_of(expected).await, "completed");
        assert_eq!(scarlett.current(&slot).await?, Some(expected));
    }
    assert!(!harness::workflow_exists(deleted.id).await);
    assert_eq!(status_of(held.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::queue_redis::create)]
async fn drains_200_sequential_and_fan_out_steps_inside_one_continuous_redis_worker_without_errors(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let scarlett = queue_redis::scarlett();
    let queue = queue_redis::queue_name("soak");

    let mut workflows = Vec::new();
    for index in 0..50 {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<Echo>("a").queue(queue.clone()).input("value", index),
                Node::of::<Echo>("b").queue(queue.clone()).input("value", index * 2),
                Node::of::<Echo>("c")
                    .stage(1)
                    .queue(queue.clone())
                    .input_from("value", "a"),
                Node::of::<Echo>("d")
                    .stage(2)
                    .queue(queue.clone())
                    .input_from("value", "c"),
            ]))
            .await?;
        workflows.push(flow.id);
    }

    queue_redis::work(&app, &queue, 1).await;
    queue_redis::forget(&queue).await;

    let mut completed = 0;
    for workflow_id in &workflows {
        completed += i32::from(status_of(*workflow_id).await == "completed");
    }
    assert_eq!(completed, 50);
    assert_eq!(step(workflows[49], "d").await.result, Some(json!(49)));
    let steps = db::query!("SELECT count(*) FROM scarlett_steps WHERE state = 'completed'")
        .select_one_as::<i64>()
        .await?;
    assert_eq!(steps, Some(200));

    Ok(())
}
