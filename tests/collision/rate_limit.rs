//! Port of tests/Collision/RateLimitTest.php.

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{RateLimit, Scarlett, Throttle, ThrottlePolicy, Workflow, clock};
use serde_json::{Value, json};

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

fn shared() -> Scarlett {
    harness::engine(|config| {
        config.throttles.insert(
            "shared".to_owned(),
            ThrottlePolicy {
                max_requests: 1,
                per_seconds: 60,
            },
        );
    })
}

async fn grants(id: &str) -> Option<Value> {
    db::query!("SELECT grants FROM scarlett_throttles WHERE id = {id}")
        .select_one_as::<Value>()
        .await
        .unwrap()
}

#[laravel::test(app = crate::harness::create)]
async fn grants_one_shared_allowance_to_simultaneous_attempts_in_different_workflows(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = shared();

    let policy = RateLimit::new(&scarlett, "shared", unique("race"))?;
    let id = policy.id();
    let empty = json!([]);
    db::query!("INSERT INTO scarlett_throttles (id, grants, expires_at, max_requests, per_seconds) VALUES ({id}, {empty}, 0, 1, 60)")
        .insert()
        .await?;

    let mut operations = Vec::new();
    let mut steps = Vec::new();
    for name in ["first", "second"] {
        let flow = scarlett.start(Workflow::new(vec![ok(name)])).await?;
        let (step_id, attempt) = harness::claimed(&scarlett, flow.id, name).await;
        steps.push((flow.id, name, attempt));

        let (context, policy) = (scarlett.context(flow.id, step_id, attempt, 0, None), policy.clone());
        operations.push(operation(async move {
            Ok(vec![policy.delay(&context).await?, policy.delay(&context).await?])
        }));
    }
    assert_eq!(grants(&id).await, Some(json!([])));

    let results = race(Lock::Throttle(id.clone()), operations).await?;

    let mut sorted = results.clone();
    sorted.sort();
    assert_eq!(sorted, vec![vec![None, None], vec![Some(60), Some(60)]]);
    assert_eq!(grants(&id).await, Some(json!([clock::now().as_millisecond()])));

    for (index, (workflow_id, name, attempt)) in steps.into_iter().enumerate() {
        let receipt = results[index][0]
            .is_none()
            .then(|| json!({ "attempt": attempt.to_string(), "limits": [id] }));
        let stored = step(workflow_id, name).await;
        assert_eq!(stored.throttle_reservations, receipt, "{name}");
        assert_eq!(stored.failures, 0, "{name}");
    }

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn reads_the_latest_receipt_even_inside_an_older_consumer_transaction_snapshot(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = shared();

    let flow = scarlett.start(Workflow::new(vec![ok("snapshot")])).await?;
    let (step_id, attempt) = harness::claimed(&scarlett, flow.id, "snapshot").await;
    let context = scarlett.context(flow.id, step_id, attempt, 0, None);
    let policy = RateLimit::new(&scarlett, "shared", "snapshot")?;
    let workflow_id = flow.id;
    let (outside, inside) = ((context.clone(), policy.clone()), (context, policy.clone()));

    let delay = harness::outer_transaction(
        operation(async move {
            assert_eq!(step(workflow_id, "snapshot").await.throttle_reservations, None);

            Ok(())
        }),
        operation(async move {
            assert_eq!(outside.1.delay(&outside.0).await?, None);

            Ok(())
        }),
        operation(async move { inside.1.delay(&inside.0).await }),
        true,
    )
    .await?;

    assert_eq!(delay, None);
    assert_eq!(grants(&policy.id()).await, Some(json!([clock::now().as_millisecond()])));

    Ok(())
}
