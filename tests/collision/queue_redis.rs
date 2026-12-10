//! Port of tests/Collision/QueueRedisTest.php: the same engine over a real Redis queue and real
//! queue workers. Each test uses its own queue name and removes its keys afterwards.

use std::time::Duration;

use laravel::cache;
use laravel::redis;
use laravel::testing::prelude::*;
use scarlett::{
    ExecutionOptions, FailureStatus, Node, Scarlett, ScarlettServiceProvider, StepState, ThrottlePolicy, Workflow,
    clock, keeper,
};
use serde_json::json;

use crate::common::*;
use crate::harness;
use crate::queue::{Enums, Priority, SlowFailureAware, Status};

fn provider() -> ScarlettServiceProvider {
    crate::queue::provider().configure(|config| {
        config.minimum_throttle_seconds = 1;
        config.throttles.insert(
            "burst".to_owned(),
            ThrottlePolicy {
                max_requests: 1,
                per_seconds: 1,
            },
        );
    })
}

pub fn create() -> Application {
    harness::configure()
        .with_env("QUEUE_CONNECTION", "redis")
        .with_env("REDIS_DB", "14")
        .with_providers(|providers| {
            providers.add(provider());
        })
        .create()
}

pub(crate) fn scarlett() -> Scarlett {
    provider().build()
}

pub(crate) fn queue_name(purpose: &str) -> String {
    format!("scarlett-redis-{purpose}-{}", laravel::str::uuid().simple())
}

fn key(queue: &str, suffix: &str) -> String {
    format!("queues:{{{queue}}}{suffix}")
}

async fn delayed(queue: &str) -> i64 {
    redis::default_connection()
        .unwrap()
        .command("ZCARD")
        .arg(key(queue, ":delayed"))
        .await
        .unwrap()
}

pub(crate) async fn forget(queue: &str) {
    for suffix in ["", ":delayed", ":reserved", ":payloads", ":attempts", ":notify"] {
        redis::del(key(queue, suffix)).await.unwrap();
    }
}

pub(crate) async fn work(app: &Application, queue: &str, concurrency: u32) {
    app.command_args([
        "queue:work".to_owned(),
        "redis".to_owned(),
        format!("--queue={queue}"),
        "--stop-when-empty".to_owned(),
        "--sleep=0".to_owned(),
        format!("--concurrency={concurrency}"),
    ])
    .await
    .assert_successful();
}

async fn executes_nested_runtime_plans_structured_payloads_and_enums_over_real_redis_queue_workers(
    app: &Application,
    separate_workers: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let scarlett = scarlett();
    let queue = queue_name("plans");

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<RuntimeParent>("parent")
                .queue(queue.clone())
                .input("depth", 2),
            Node::of::<Enums>("enums")
                .queue(queue.clone())
                .input("status", json!(Status::Done))
                .input("priority", json!(Priority::High)),
            Node::of::<Echo>("amount")
                .stage(1)
                .queue(queue.clone())
                .input("value", json!({ "minor_units": 4250 })),
            Node::of::<Echo>("after")
                .stage(1)
                .queue(queue.clone())
                .input_from("value", "parent"),
        ]))
        .await?;

    if separate_workers {
        tokio::join!(work(app, &queue, 1), work(app, &queue, 1), work(app, &queue, 1));
    } else {
        work(app, &queue, 3).await;
    }
    // A worker that found the queue empty between two stages leaves the rest to the next pass.
    work(app, &queue, 1).await;
    forget(&queue).await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        step(flow.id, "amount").await.result,
        Some(json!({ "minor_units": 4250 }))
    );
    assert_eq!(step(flow.id, "after").await.result, Some(json!("backup result")));
    assert_eq!(
        step(flow.id, "enums").await.result,
        Some(json!({ "status": "done", "priority": 3 }))
    );

    Ok(())
}

cases!(crate::queue_redis::create => executes_nested_runtime_plans_structured_payloads_and_enums_over_real_redis_queue_workers:
    executes_nested_runtime_plans_structured_payloads_and_enums_over_three_real_redis_queue_workers(true),
    executes_nested_runtime_plans_structured_payloads_and_enums_over_one_concurrent_redis_queue_worker(false),
);

#[laravel::test(app = crate::queue_redis::create)]
async fn holds_throttled_redis_jobs_until_due_without_spending_retries(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let scarlett = scarlett();
    let queue = queue_name("delay");
    let limited = || {
        Node::of::<RateLimited>("limited")
            .queue(queue.clone())
            .input("policy", "burst")
            .input("account", "acct-1")
            .execution(ExecutionOptions::new().attempts(1).backoff_seconds(vec![0]))
    };

    let first = scarlett.start(Workflow::new(vec![limited()])).await?;
    work(&app, &queue, 1).await;
    assert_eq!(status_of(first.id).await, "completed");

    let second = scarlett
        .start(Workflow::new(vec![limited(), ok("next").stage(1).queue(queue.clone())]))
        .await?;
    let before = clock::now();
    work(&app, &queue, 1).await;
    let after = clock::now();

    let held = step(second.id, "limited").await;
    assert_eq!(status_of(second.id).await, "running");
    assert_eq!(held.state, StepState::Queued);
    assert_eq!(held.failures, 0);
    let due = held.available_at.unwrap();
    assert!(
        due >= clock::after(before, 1) && due <= clock::after(after, 1),
        "{due} is not one second after the throttled run"
    );
    assert_eq!(delayed(&queue).await, 1);

    work(&app, &queue, 1).await;
    assert_eq!(format!("{:?}", step(second.id, "limited").await), format!("{held:?}"));
    assert_eq!(delayed(&queue).await, 1);

    tokio::time::sleep(Duration::from_millis(1200)).await;
    work(&app, &queue, 1).await;
    let remaining = delayed(&queue).await;
    forget(&queue).await;

    assert_eq!(status_of(second.id).await, "completed");
    assert_eq!(step(second.id, "limited").await.failures, 0);
    assert_eq!(remaining, 0);
    assert_eq!(step(second.id, "next").await.state, StepState::Completed);

    Ok(())
}

#[laravel::test(app = crate::queue_redis::create)]
async fn recovers_terminal_failure_effects_after_a_redis_worker_timeout(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let scarlett = scarlett();
    let queue = queue_name("kill");

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<SlowFailureAware>("timeout")
                .queue(queue.clone())
                .input("name", "timeout")
                .input("mode", "slow-action")
                .execution(ExecutionOptions::new().worker_timeout(1).lease_seconds(5).attempts(1)),
        ]))
        .await?;

    work(&app, &queue, 1).await;
    let timed_out = step(flow.id, "timeout").await;
    assert_eq!(timed_out.state, StepState::Running, "{:?}", timed_out.error);

    expire_lease(timed_out.id).await;
    scarlett.resume(Some(flow.id)).await?;
    work(&app, &queue, 1).await;
    forget(&queue).await;

    let settled = workflow(flow.id).await;
    assert_eq!(settled.status, "failed");
    let failures = settled.failures().await?;
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].status, FailureStatus::Completed);
    assert_eq!(settled.metadata.unwrap()["failures"][0]["cause"], json!("attempt_lost"));

    Ok(())
}

/// No PHP counterpart: the keeper heartbeat is the port of Friday's readiness check (see PARITY.md).
#[laravel::test(app = crate::queue_redis::create)]
async fn keeps_the_keeper_heartbeat_in_a_redis_store_that_every_engine_reads(_app: Application) -> laravel::Result<()> {
    let key = format!("scarlett:keeper:test-{}", laravel::str::uuid().simple());
    let engine = || {
        provider()
            .configure(|config| {
                config.keeper_cache_store = Some("redis".to_owned());
                config.keeper_heartbeat_key = key.clone();
            })
            .build()
    };
    let (keeper_side, readiness_side) = (engine(), engine());

    assert_eq!(keeper::last_heartbeat(&readiness_side).await?, None);
    assert!(!keeper::is_alive(&readiness_side).await?);

    let before = clock::now().as_second();
    keeper::record_heartbeat(&keeper_side).await?;
    let after = clock::now().as_second();

    let seen = keeper::last_heartbeat(&readiness_side)
        .await?
        .expect("the heartbeat is in Redis");
    assert!((before..=after).contains(&seen), "{before} <= {seen} <= {after}");
    assert!(keeper::is_alive(&readiness_side).await?);
    assert_eq!(cache::store("redis")?.get::<i64>(&key).await?, Some(seen));
    assert_eq!(
        cache::get::<i64>(&key).await?,
        None,
        "nothing was kept in this process's memory"
    );

    cache::store("redis")?.forget(&key).await?;
    assert!(!keeper::is_alive(&readiness_side).await?);

    Ok(())
}
