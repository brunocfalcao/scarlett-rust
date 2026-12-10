//! Port of tests/Feature/RateLimitTest.php.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    Context, Decision, InvalidArgument, LogicError, Node, RateLimit, Scarlett, StepState, Throttle, ThrottlePolicy,
    Workflow, WorkflowRecord, clock,
};
use serde_json::{Value, json};

use crate::common::*;

fn limits() -> BTreeMap<String, ThrottlePolicy> {
    [("slow", 1, 60), ("fast", 1, 10), ("bulk", 20, 60)]
        .into_iter()
        .map(|(name, max_requests, per_seconds)| {
            (
                name.to_owned(),
                ThrottlePolicy {
                    max_requests,
                    per_seconds,
                },
            )
        })
        .collect()
}

fn limited_engine() -> Scarlett {
    engine(|config| config.throttles = limits())
}

async fn limited(scarlett: &Scarlett, policy: &str, account: &str, fail: bool) -> WorkflowRecord {
    scarlett
        .start(Workflow::new(vec![
            Node::of::<RateLimited>("call")
                .input("policy", policy)
                .input("account", account)
                .input("fail", fail),
        ]))
        .await
        .unwrap()
}

/// Claim the workflow's only step and return the context of that running attempt.
async fn running(scarlett: &Scarlett, flow: &WorkflowRecord) -> Context {
    let call = step(flow.id, "call").await;
    scarlett.claim(call.id, call.attempt.unwrap()).await.unwrap();

    scarlett.context(flow.id, call.id, call.attempt.unwrap(), call.failures, None)
}

async fn bucket(id: &str) -> Option<(Value, i64, i64, i64)> {
    db::query!("SELECT grants, expires_at, max_requests, per_seconds FROM scarlett_throttles WHERE id = {id}")
        .select_as::<(Value, i64, i64, i64)>()
        .await
        .unwrap()
        .into_iter()
        .next()
}

fn in_seconds(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap())
}

fn calls(flow: &WorkflowRecord) -> usize {
    probe::entries(flow.id, "rate-calls").len()
}

#[laravel::test(app = crate::common::create)]
async fn shares_an_allowance_across_workflows_while_isolating_five_different_keys(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let mut flows = Vec::new();
    for account in ["one", "two", "three", "four", "five"] {
        flows.push(limited(&scarlett, "slow", account, false).await);
    }

    for flow in &flows {
        assert_eq!(states_of(flow.id).await, states([("call", "queued")]));
        let call = step(flow.id, "call").await;
        run_step(&scarlett, flow.id, "call").await;
        assert_eq!(status_of(flow.id).await, "completed");
        assert_eq!(probe::entries(flow.id, "rate-calls"), vec![json!(call.id.to_string())]);
    }

    let blocked = limited(&scarlett, "slow", "one", false).await;
    run_step(&scarlett, blocked.id, "call").await;

    let waiting = step(blocked.id, "call").await;
    assert_eq!(waiting.available_at, in_seconds(60));
    assert_eq!(waiting.state, StepState::Queued);
    assert_eq!(waiting.failures, 0);
    assert_eq!(calls(&blocked), 0);
    assert_eq!(flows.iter().map(calls).sum::<usize>(), 5);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_independent_sixty_and_ten_second_policies_without_repeatedly_deferring_admitted_work(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let mut firsts = Vec::new();
    let mut seconds = BTreeMap::new();
    for policy in ["slow", "fast"] {
        let first = limited(&scarlett, policy, "account", false).await;
        run_step(&scarlett, first.id, "call").await;
        let second = limited(&scarlett, policy, "account", false).await;
        run_step(&scarlett, second.id, "call").await;
        firsts.push(first);
        seconds.insert(policy, second);
    }
    let total = |firsts: &[WorkflowRecord], seconds: &BTreeMap<&str, WorkflowRecord>| {
        firsts.iter().chain(seconds.values()).map(calls).sum::<usize>()
    };
    assert_eq!(total(&firsts, &seconds), 2);

    app.travel(10.seconds());
    run_step(&scarlett, seconds["fast"].id, "call").await;
    run_step(&scarlett, seconds["slow"].id, "call").await;

    assert_eq!(status_of(seconds["fast"].id).await, "completed");
    assert_eq!(states_of(seconds["slow"].id).await, states([("call", "queued")]));

    app.travel(50.seconds());
    run_step(&scarlett, seconds["slow"].id, "call").await;

    assert_eq!(status_of(seconds["slow"].id).await, "completed");
    assert_eq!(total(&firsts, &seconds), 4);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn allows_twenty_admissions_in_a_rolling_minute_and_releases_only_expired_capacity(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();
    let policy = RateLimit::new(&scarlett, "bulk", "provider")?;

    let first = running(&scarlett, &limited(&scarlett, "bulk", "provider", false).await).await;
    assert_eq!(policy.delay(&first).await?, None);

    app.travel(10.seconds());
    for _index in 1..20 {
        let context = running(&scarlett, &limited(&scarlett, "bulk", "provider", false).await).await;
        assert_eq!(policy.delay(&context).await?, None);
    }

    let waiting = running(&scarlett, &limited(&scarlett, "bulk", "provider", false).await).await;
    assert_eq!(policy.delay(&waiting).await?, Some(50));

    app.travel(50.seconds());
    assert_eq!(policy.delay(&waiting).await?, None);

    let another = running(&scarlett, &limited(&scarlett, "bulk", "provider", false).await).await;
    assert_eq!(policy.delay(&another).await?, Some(10));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_charge_the_same_current_attempt_twice_even_after_its_bucket_is_pruned(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let flow = limited(&scarlett, "slow", "account", false).await;
    let context = running(&scarlett, &flow).await;
    let policy = RateLimit::new(&scarlett, "slow", "account")?;

    assert_eq!(policy.delay(&context).await?, None);
    let before = bucket(&policy.id()).await.unwrap();
    assert_eq!(
        before,
        (
            json!([clock::now().as_millisecond()]),
            clock::now().as_millisecond() + 60_000,
            1,
            60
        )
    );

    assert_eq!(policy.delay(&context).await?, None);
    assert_eq!(bucket(&policy.id()).await.unwrap(), before);

    // The receipt names the attempt and the limits it holds, and nothing else.
    let receipt = step(flow.id, "call").await.throttle_reservations.unwrap();
    assert_eq!(
        receipt,
        json!({ "attempt": context.attempt.to_string(), "limits": [policy.id()] })
    );

    app.travel(60.seconds());
    app.command("scarlett:prune-throttles").await.assert_successful();
    assert!(bucket(&policy.id()).await.is_none());

    assert_eq!(policy.delay(&context).await?, None);
    assert!(bucket(&policy.id()).await.is_none());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn spends_retries_only_for_failed_calls_and_rechecks_quota_before_the_next_call(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let flow = limited(&scarlett, "slow", "account", true).await;
    let id = flow.id;
    run_step(&scarlett, id, "call").await;

    let call = step(id, "call").await;
    let old_attempt = call.attempt;
    let one_call = json!(call.id.to_string());
    assert_eq!(call.failures, 1);
    assert_eq!(call.available_at, in_seconds(5));
    assert_eq!(probe::entries(id, "rate-calls"), vec![one_call.clone()]);

    app.travel(5.seconds());
    run_step(&scarlett, id, "call").await;
    let call = step(id, "call").await;
    assert_eq!(call.failures, 1);
    assert_eq!(call.available_at, in_seconds(55));
    assert_eq!(probe::entries(id, "rate-calls"), vec![one_call.clone()]);

    app.travel(55.seconds());
    run_step(&scarlett, id, "call").await;
    let call = step(id, "call").await;
    assert_eq!(call.failures, 2);
    assert_eq!(
        probe::entries(id, "rate-calls"),
        vec![one_call.clone(), one_call.clone()]
    );
    assert_ne!(call.attempt, old_attempt);

    app.travel(5.seconds());
    run_step(&scarlett, id, "call").await;
    assert_eq!(step(id, "call").await.failures, 2);
    assert_eq!(calls(&flow), 2);

    app.travel(55.seconds());
    run_step(&scarlett, id, "call").await;
    assert_eq!(step(id, "call").await.failures, 3);
    assert_eq!(states_of(id).await, states([("call", "failed")]));
    assert_eq!(
        probe::entries(id, "rate-calls"),
        vec![one_call.clone(), one_call.clone(), one_call]
    );

    app.travel(60.seconds());
    run_step(&scarlett, id, "call").await;
    assert_eq!(calls(&flow), 3);
    assert_eq!(step(id, "call").await.failures, 3);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_cancelled_expired_and_superseded_attempts_without_consuming_another_allowance(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    for loss in ["cancel", "expire", "retry"] {
        let account = format!("account-{loss}");
        let flow = limited(&scarlett, "slow", &account, false).await;
        let context = running(&scarlett, &flow).await;

        match loss {
            "cancel" => assert!(scarlett.cancel_workflow(flow.id).await?),
            "expire" => expire_lease(context.step_id).await,
            _ => assert!(
                scarlett
                    .decide(context.step_id, context.attempt, Decision::retry_after(0))
                    .await?
            ),
        }

        let policy = RateLimit::new(&scarlett, "slow", account)?;
        let error = policy.delay(&context).await.unwrap_err();

        assert!(error.is::<LogicError>(), "{loss}: {error}");
        assert!(bucket(&policy.id()).await.is_none(), "{loss}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rounds_the_remaining_wait_up_and_preserves_the_other_account_allowance(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();
    let at = |milliseconds: i64| Timestamp::from_millisecond(milliseconds).unwrap();
    let start = clock::now().as_millisecond();

    app.travel_to(at(start + 400));
    let first = RateLimit::new(&scarlett, "fast", "one")?;
    assert_eq!(
        first
            .delay(&running(&scarlett, &limited(&scarlett, "fast", "one", false).await).await)
            .await?,
        None
    );

    app.travel_to(at(start + 10_000));
    let waiting = running(&scarlett, &limited(&scarlett, "fast", "one", false).await).await;
    assert_eq!(first.delay(&waiting).await?, Some(1));

    let second = RateLimit::new(&scarlett, "fast", "two")?;
    assert_eq!(
        second
            .delay(&running(&scarlett, &limited(&scarlett, "fast", "two", false).await).await)
            .await?,
        None
    );

    app.travel_to(at(start + 10_400));
    assert_eq!(first.delay(&waiting).await?, None);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_malformed_named_policies_instead_of_silently_running_unthrottled(
    _app: Application,
) -> laravel::Result<()> {
    let message = "A named throttle requires a non-empty sharing key, positive integer max_requests and representable positive per_seconds.";

    let unknown = RateLimit::new(&scarlett(), "bad", "account").unwrap_err();
    assert!(unknown.is::<InvalidArgument>());
    assert_eq!(unknown.to_string(), message);

    for (max_requests, per_seconds) in [(0, 60), (1, 0), (1, -1), (-1, 10), (1, i64::MAX)] {
        let scarlett = engine(|config| {
            config.throttles = [(
                "bad".to_owned(),
                ThrottlePolicy {
                    max_requests,
                    per_seconds,
                },
            )]
            .into();
        });

        let error = RateLimit::new(&scarlett, "bad", "account").unwrap_err();
        assert!(error.is::<InvalidArgument>(), "{max_requests}/{per_seconds}");
        assert_eq!(error.to_string(), message);
    }

    let empty_key = RateLimit::new(&limited_engine(), "slow", "").unwrap_err();
    assert_eq!(empty_key.to_string(), message);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_a_valid_utf8_sharing_key_usable_as_a_quota_identity(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let policy = RateLimit::new(&scarlett, "slow", "café 名前")?;
    let context = running(&scarlett, &limited(&scarlett, "slow", "café 名前", false).await).await;

    assert_eq!(policy.id().len(), 64);
    assert!(policy.id().bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_ne!(policy.id(), RateLimit::new(&scarlett, "slow", "cafe 名前")?.id());
    assert_eq!(policy.delay(&context).await?, None);
    assert!(bucket(&policy.id()).await.is_some());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn refuses_a_window_that_stops_being_representable_after_the_policy_was_accepted(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let boundary = (i64::MAX - clock::now().as_millisecond()) / 1000;
    let scarlett = engine(|config| {
        config.throttles = limits();
        config.throttles.insert(
            "slow".to_owned(),
            ThrottlePolicy {
                max_requests: 1,
                per_seconds: boundary,
            },
        );
    });

    let policy = RateLimit::new(&scarlett, "slow", "account")?;
    let context = running(&scarlett, &limited(&scarlett, "slow", "account", false).await).await;

    app.travel(1.seconds());
    let error = policy.delay(&context).await.unwrap_err();

    assert!(error.is::<InvalidArgument>());
    assert_eq!(
        error.to_string(),
        "A named throttle requires a representable positive per_seconds."
    );
    assert!(RateLimit::new(&scarlett, "slow", "account").is_err());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn accepts_a_window_that_is_representable_when_the_quota_is_checked(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let policy = RateLimit::new(&scarlett, "slow", "account")?;
    app.travel(1.seconds());

    assert_eq!(
        policy
            .delay(&running(&scarlett, &limited(&scarlett, "slow", "account", false).await).await)
            .await?,
        None
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rolls_quota_and_receipt_back_together_without_disturbing_another_policy(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let first = Arc::new(running(&scarlett, &limited(&scarlett, "slow", "account", false).await).await);
    let other = RateLimit::new(&scarlett, "fast", "account")?;
    assert_eq!(
        other
            .delay(&running(&scarlett, &limited(&scarlett, "fast", "account", false).await).await)
            .await?,
        None
    );
    let snapshot = bucket(&other.id()).await.unwrap();

    let policy = RateLimit::new(&scarlett, "slow", "account")?;
    let (inner_policy, inner_context) = (policy.clone(), Arc::clone(&first));
    let outcome: laravel::Result<()> = db::transaction(async move |_tx| {
        assert_eq!(inner_policy.delay(&inner_context).await?, None);
        assert!(bucket(&inner_policy.id()).await.is_some());

        Err(laravel::Error::msg("rollback"))
    })
    .await;

    assert_eq!(outcome.unwrap_err().to_string(), "rollback");
    assert!(bucket(&policy.id()).await.is_none());
    assert_eq!(bucket(&other.id()).await.unwrap(), snapshot);
    assert_eq!(
        scarlett::StepRecord::find(first.step_id)
            .await?
            .unwrap()
            .throttle_reservations,
        None
    );

    assert_eq!(policy.delay(&first).await?, None);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rechecks_lease_expiry_after_acquiring_the_shared_quota_lock(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let context = running(&scarlett, &limited(&scarlett, "slow", "account", false).await).await;
    let policy = RateLimit::new(&scarlett, "slow", "account")?;

    // Time passes while the attempt waits for the bucket lock.
    let armed = Arc::new(AtomicBool::new(true));
    let later =
        Timestamp::from_microsecond(clock::now().as_microsecond() + scarlett.config().lease_seconds * 1_000_000)
            .unwrap();
    let (traveller, trigger) = (app.clone(), Arc::clone(&armed));
    db::listen(move |query| {
        let sql = query.sql.to_lowercase();
        if sql.starts_with("select") && sql.contains("scarlett_throttles") && trigger.swap(false, Ordering::SeqCst) {
            traveller.travel_to(later);
        }
    });

    let error = policy.delay(&context).await.unwrap_err();

    assert!(!armed.load(Ordering::SeqCst), "the bucket lock query was never seen");
    assert!(error.is::<LogicError>());
    assert_eq!(
        error.to_string(),
        "The attempt lost ownership while waiting for its throttle."
    );
    assert!(bucket(&policy.id()).await.is_none());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_an_admitted_allowance_after_worker_loss_and_charges_the_recovered_attempt_separately(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let flow = limited(&scarlett, "slow", "account", false).await;
    let context = running(&scarlett, &flow).await;
    let policy = RateLimit::new(&scarlett, "slow", "account")?;
    assert_eq!(policy.delay(&context).await?, None);

    expire_lease(context.step_id).await;
    assert!(scarlett.recover(context.step_id).await?);

    app.travel(5.seconds());
    let recovered = running(&scarlett, &flow).await;
    assert_ne!(recovered.attempt, context.attempt);
    assert_eq!(policy.delay(&recovered).await?, Some(55));

    app.travel(55.seconds());
    assert_eq!(policy.delay(&recovered).await?, None);
    assert_eq!(
        step(flow.id, "call").await.throttle_reservations.unwrap()["attempt"],
        json!(recovered.attempt.to_string())
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn refuses_inconsistent_worker_quotas_until_the_existing_window_expires(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    for seconds in [10_i64, 120] {
        let account = format!("account-{seconds}");
        let scarlett = limited_engine();
        let policy = RateLimit::new(&scarlett, "slow", account.clone())?;
        assert_eq!(
            policy
                .delay(&running(&scarlett, &limited(&scarlett, "slow", &account, false).await).await)
                .await?,
            None
        );

        let other_worker = engine(|config| {
            config.throttles = limits();
            config.throttles.insert(
                "slow".to_owned(),
                ThrottlePolicy {
                    max_requests: 1,
                    per_seconds: seconds,
                },
            );
        });
        let changed = RateLimit::new(&other_worker, "slow", account.clone())?;
        let context = running(&other_worker, &limited(&other_worker, "slow", &account, false).await).await;

        let error = changed.delay(&context).await.unwrap_err();
        assert!(error.is::<LogicError>());
        assert_eq!(
            error.to_string(),
            "An active throttle has different limits. Drain its window before changing the named policy."
        );

        app.travel(60.seconds());
        assert_eq!(changed.delay(&context).await?, None);
        let next = running(&other_worker, &limited(&other_worker, "slow", &account, false).await).await;
        assert_eq!(changed.delay(&next).await?, Some(u64::try_from(seconds).unwrap()));
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn prunes_only_expired_identities_with_bounded_batches_and_rejects_invalid_options(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let slow = RateLimit::new(&scarlett, "slow", "account")?;
    let fast = RateLimit::new(&scarlett, "fast", "account")?;
    assert_eq!(
        slow.delay(&running(&scarlett, &limited(&scarlett, "slow", "account", false).await).await)
            .await?,
        None
    );
    assert_eq!(
        fast.delay(&running(&scarlett, &limited(&scarlett, "fast", "account", false).await).await)
            .await?,
        None
    );
    let snapshot = bucket(&slow.id()).await.unwrap();

    app.travel(10.seconds());
    let refused = app.command_args(["scarlett:prune-throttles", "--batch=0"]).await;
    refused.assert_exit_code(2);
    refused.assert_error_output_contains("The batch size must be a positive integer.");
    assert!(bucket(&fast.id()).await.is_some());

    let pruned = app.command_args(["scarlett:prune-throttles", "--batch=1"]).await;
    pruned.assert_exit_code(0);
    pruned.assert_error_output_contains("Removed 1 expired throttle identities.");
    assert!(bucket(&fast.id()).await.is_none());
    assert_eq!(bucket(&slow.id()).await.unwrap(), snapshot);

    let error = scarlett.prune_throttles(0).await.unwrap_err();
    assert_eq!(error.to_string(), "Throttle pruning batch size must be positive.");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn deletes_expired_throttle_buckets_one_batch_per_statement_and_never_removes_a_renewed_bucket(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = limited_engine();

    let empty = json!([]);
    for index in 0..250 {
        let id = format!("expired-{index}");
        db::query!(
            "INSERT INTO scarlett_throttles (id, grants, expires_at, max_requests, per_seconds) VALUES ({id}, {empty}, 0, 1, 60)"
        )
        .insert()
        .await?;
    }
    let renewed_until = clock::now().as_millisecond() + 60_000;
    db::query!(
        "INSERT INTO scarlett_throttles (id, grants, expires_at, max_requests, per_seconds)
         VALUES ('renewed', {empty}, {renewed_until}, 1, 60)"
    )
    .insert()
    .await?;

    let deletes = Arc::new(AtomicUsize::new(0));
    let counting = Arc::new(AtomicBool::new(true));
    let (seen, active) = (Arc::clone(&deletes), Arc::clone(&counting));
    db::listen(move |query| {
        if active.load(Ordering::SeqCst) && query.sql.to_lowercase().starts_with("delete") {
            seen.fetch_add(1, Ordering::SeqCst);
        }
    });

    let removed = scarlett.prune_throttles(100).await?;
    counting.store(false, Ordering::SeqCst);

    assert_eq!(removed, 250);
    assert_eq!(deletes.load(Ordering::SeqCst), 3);
    let left = db::query!("SELECT id FROM scarlett_throttles ORDER BY id")
        .select_as::<String>()
        .await?;
    assert_eq!(left, vec!["renewed".to_owned()]);

    Ok(())
}
