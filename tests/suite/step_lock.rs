//! The exclusive step lock with owner take-back: the port of Friday's StepLock and
//! BackgroundStep::exclusively, with no PHP Scarlett counterpart. See PARITY.md.

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    Context, Inputs, InvalidArgument, Node, Outcome, Scarlett, Step, StepLock, StepPolicy, StepRecord, StepState,
    WhenBusy, Workflow, async_trait, clock, exclusively,
};
use serde_json::json;

use crate::common::*;

fn in_seconds(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap())
}

async fn stored(name: &str) -> Option<(String, Timestamp)> {
    db::query!("SELECT owner, expires_at FROM scarlett_step_locks WHERE name = {name}")
        .select_as::<(String, Timestamp)>()
        .await
        .unwrap()
        .into_iter()
        .next()
}

#[laravel::test(app = crate::common::create)]
async fn takes_a_free_lock_for_the_asked_time(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");

    let lock = StepLock::acquire(&name, 30, "first")
        .await?
        .expect("a free lock is taken");

    assert_eq!((lock.name(), lock.owner()), (name.as_str(), "first"));
    assert_eq!(stored(&name).await, Some(("first".to_owned(), in_seconds(30).unwrap())));
    assert!(StepLock::held(&name).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn refuses_a_lock_another_owner_holds_and_leaves_it_untouched(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");
    StepLock::acquire(&name, 30, "first").await?.unwrap();
    let before = stored(&name).await;

    app.travel(10.seconds());
    assert_eq!(StepLock::acquire(&name, 500, "second").await?, None);

    assert_eq!(
        stored(&name).await,
        before,
        "a refused owner neither takes nor extends the lock"
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_owner_takes_its_own_lock_back_and_renews_it(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");
    StepLock::acquire(&name, 30, "first").await?.unwrap();

    app.travel(10.seconds());
    let again = StepLock::acquire(&name, 45, "first").await?;

    assert!(
        again.is_some(),
        "a rerun of the same step is not locked out by its own earlier run"
    );
    assert_eq!(stored(&name).await, Some(("first".to_owned(), in_seconds(45).unwrap())));
    assert_eq!(
        db::query!("SELECT count(*) FROM scarlett_step_locks WHERE name = {name}")
            .select_one_as::<i64>()
            .await?,
        Some(1)
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_owner_can_also_shorten_its_lock(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");
    StepLock::acquire(&name, 300, "first").await?.unwrap();

    StepLock::acquire(&name, 5, "first").await?.unwrap();

    assert_eq!(stored(&name).await, Some(("first".to_owned(), in_seconds(5).unwrap())));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn an_expired_lock_is_taken_over_at_the_exact_second_it_ends(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");
    StepLock::acquire(&name, 30, "first").await?.unwrap();

    app.travel(29.seconds());
    assert_eq!(
        StepLock::acquire(&name, 30, "second").await?,
        None,
        "one second before the end"
    );
    assert!(StepLock::held(&name).await?);

    app.travel(1.seconds());
    assert!(
        !StepLock::held(&name).await?,
        "a lock that reached its end is no longer held"
    );
    let taken = StepLock::acquire(&name, 20, "second")
        .await?
        .expect("an expired lock is free");

    assert_eq!(taken.owner(), "second");
    assert_eq!(
        stored(&name).await,
        Some(("second".to_owned(), in_seconds(20).unwrap()))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_lock_lasts_at_least_one_second(app: Application) -> laravel::Result<()> {
    app.freeze_second();

    for seconds in [0, -1, -3600, i64::MIN] {
        let name = unique("lock");
        StepLock::acquire(&name, seconds, "first").await?.unwrap();

        assert_eq!(
            stored(&name).await,
            Some(("first".to_owned(), in_seconds(1).unwrap())),
            "{seconds}"
        );
        assert_eq!(StepLock::acquire(&name, 30, "second").await?, None, "{seconds}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn only_the_owner_releases_a_lock(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");
    let lock = StepLock::acquire(&name, 30, "first").await?.unwrap();
    let before = stored(&name).await;

    assert!(!StepLock::release_held_by(&name, "second").await?);
    assert_eq!(stored(&name).await, before);

    assert!(lock.release().await?);
    assert_eq!(stored(&name).await, None);
    assert!(!StepLock::held(&name).await?);

    assert!(!lock.release().await?, "releasing twice reports that nothing was held");
    assert!(StepLock::acquire(&name, 30, "second").await?.is_some());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_late_release_does_not_free_the_lock_of_the_run_that_took_over(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");
    let slow = StepLock::acquire(&name, 30, "slow").await?.unwrap();

    app.travel(30.seconds());
    StepLock::acquire(&name, 30, "fast").await?.unwrap();
    let held = stored(&name).await;

    assert!(!slow.release().await?);
    assert_eq!(stored(&name).await, held);
    assert_eq!(StepLock::acquire(&name, 30, "third").await?, None);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn reports_whether_a_lock_is_held(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let name = unique("lock");

    assert!(!StepLock::held(&name).await?, "never taken");

    StepLock::acquire(&name, 10, "first").await?.unwrap();
    assert!(StepLock::held(&name).await?);

    app.travel(9.seconds());
    assert!(StepLock::held(&name).await?);
    app.travel(1.seconds());
    assert!(!StepLock::held(&name).await?, "expired");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn forgetting_frees_a_lock_whoever_holds_it_and_nothing_else(_app: Application) -> laravel::Result<()> {
    let (name, other) = (unique("lock"), unique("lock"));
    StepLock::acquire(&name, 300, "first").await?.unwrap();
    StepLock::acquire(&other, 300, "first").await?.unwrap();

    StepLock::forget(&name).await?;
    StepLock::forget(&unique("never-taken")).await?;

    assert!(!StepLock::held(&name).await?);
    assert!(StepLock::held(&other).await?);
    assert!(StepLock::acquire(&name, 30, "second").await?.is_some());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn locks_with_different_names_do_not_touch_each_other(_app: Application) -> laravel::Result<()> {
    let prefix = unique("lock");
    let names: Vec<String> = (0..20).map(|index| format!("{prefix}:{index}")).collect();

    for (index, name) in names.iter().enumerate() {
        assert!(StepLock::acquire(name, 60, &format!("owner-{index}")).await?.is_some());
    }
    for (index, name) in names.iter().enumerate() {
        assert_eq!(
            stored(name).await.map(|(owner, _)| owner),
            Some(format!("owner-{index}"))
        );
        assert_eq!(StepLock::acquire(name, 60, "intruder").await?, None);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn refuses_a_name_or_owner_that_is_empty_or_too_long(_app: Application) -> laravel::Result<()> {
    let long = "n".repeat(256);

    for (name, owner, label) in [
        ("", "owner", "name"),
        (long.as_str(), "owner", "name"),
        ("lock", "", "owner"),
        ("lock", long.as_str(), "owner"),
    ] {
        let error = StepLock::acquire(name, 30, owner)
            .await
            .expect_err("an invalid lock is refused");

        assert!(error.is::<InvalidArgument>());
        assert_eq!(
            error.to_string(),
            format!("A step lock {label} must be a non-empty string of at most 255 characters.")
        );
    }
    assert_eq!(
        db::query!("SELECT count(*) FROM scarlett_step_locks WHERE name IN ('', 'lock')")
            .select_one_as::<i64>()
            .await?,
        Some(0)
    );

    let longest = format!("{}{}", unique("l"), "é".repeat(200));
    assert!(longest.chars().count() <= 255);
    assert!(
        StepLock::acquire(&longest, 30, &"o".repeat(255)).await?.is_some(),
        "255 characters fit, counted as characters"
    );

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// A step working under a lock
// ---------------------------------------------------------------------------------------------

/// Does its work under the lock named by its input, and reacts to a busy lock as asked.
struct Exclusive {
    lock: String,
    busy: String,
    fails: bool,
}

#[async_trait]
impl Step for Exclusive {
    const NAME: &'static str = "exclusive";
    const POLICY: Option<StepPolicy> = Some(StepPolicy::new());

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            lock: inputs.get("lock")?,
            busy: inputs
                .optional::<String>("busy")?
                .unwrap_or_else(|| "return".to_owned()),
            fails: inputs.optional::<bool>("fails")?.unwrap_or(false),
        })
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        let when_busy = match self.busy.as_str() {
            "continue" => WhenBusy::ContinueAfter(9),
            "retry" => WhenBusy::RetryAfter(9),
            _ => WhenBusy::Return(json!("someone else is on it")),
        };
        let (workflow, lock, fails) = (context.workflow_id, self.lock.clone(), self.fails);

        let value = exclusively(
            context,
            &self.lock,
            Self::POLICY.unwrap().exclusive_lease_seconds(),
            when_busy,
            || async move {
                probe::bump(workflow, "worked");
                let holder = stored(&lock).await.map(|(owner, _)| owner);
                probe::log(workflow, "holder", json!(holder));

                if fails {
                    return Err(laravel::Error::msg("the work broke"));
                }

                Ok(json!("worked"))
            },
        )
        .await?;

        Ok(Outcome::Value(value))
    }
}

fn exclusive_engine() -> Scarlett {
    provider().step::<Exclusive>().build()
}

async fn begin(scarlett: &Scarlett, lock: &str, busy: &str) -> laravel::Result<(Uuid, StepRecord)> {
    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Exclusive>("a").input("lock", lock).input("busy", busy),
        ]))
        .await?
        .id;

    Ok((flow, step(flow, "a").await))
}

#[laravel::test(app = crate::common::create)]
async fn a_step_works_under_its_lock_as_the_owner_and_frees_it_afterwards(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = exclusive_engine();
    let name = unique("lock");
    let (flow, queued) = begin(&scarlett, &name, "return").await?;

    run_step(&scarlett, flow, "a").await;

    let done = step(flow, "a").await;
    assert_eq!(
        (done.state, done.result.clone()),
        (StepState::Completed, Some(json!("worked")))
    );
    assert_eq!(
        probe::entries(flow, "holder"),
        vec![json!(queued.id.to_string())],
        "the step itself owns the lock while it works"
    );
    assert_eq!(stored(&name).await, None, "the lock is free once the work is done");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_lock_is_freed_when_the_work_fails_and_the_error_is_the_works_own(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = exclusive_engine();
    let name = unique("lock");
    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Exclusive>("a")
                .input("lock", name.as_str())
                .input("fails", true),
        ]))
        .await?
        .id;

    run_step(&scarlett, flow, "a").await;

    let failed = step(flow, "a").await;
    assert_eq!(
        (failed.state, failed.error.as_deref()),
        (StepState::Failed, Some("the work broke"))
    );
    assert_eq!(probe::count(flow, "worked"), 1);
    assert_eq!(stored(&name).await, None);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_busy_lock_can_be_answered_with_a_value_without_doing_the_work(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = exclusive_engine();
    let name = unique("lock");
    StepLock::acquire(&name, 300, "another run").await?.unwrap();
    let held = stored(&name).await;
    let (flow, _) = begin(&scarlett, &name, "return").await?;

    run_step(&scarlett, flow, "a").await;

    let done = step(flow, "a").await;
    assert_eq!(
        (done.state, done.result.clone()),
        (StepState::Completed, Some(json!("someone else is on it")))
    );
    assert_eq!(probe::count(flow, "worked"), 0);
    assert_eq!(stored(&name).await, held, "the other run keeps its lock");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_busy_lock_can_make_the_step_come_back_without_spending_an_attempt(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = exclusive_engine();
    let name = unique("lock");
    StepLock::acquire(&name, 300, "another run").await?.unwrap();
    let (flow, _) = begin(&scarlett, &name, "continue").await?;

    for round in 1..=4 {
        run_step(&scarlett, flow, "a").await;
        let waiting = step(flow, "a").await;

        assert_eq!(
            (waiting.state, waiting.failures, waiting.available_at),
            (StepState::Queued, 0, in_seconds(9)),
            "round {round}"
        );
        app.travel(9.seconds());
    }
    assert_eq!(probe::count(flow, "worked"), 0);

    StepLock::forget(&name).await?;
    run_step(&scarlett, flow, "a").await;
    let done = step(flow, "a").await;
    assert_eq!(
        (done.state, done.failures, done.result.clone()),
        (StepState::Completed, 0, Some(json!("worked")))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_busy_lock_can_make_the_wait_spend_attempts_so_it_ends_with_the_budget(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = exclusive_engine();
    let name = unique("lock");
    StepLock::acquire(&name, 300, "another run").await?.unwrap();
    let (flow, _) = begin(&scarlett, &name, "retry").await?;

    for failures in 1..=2 {
        run_step(&scarlett, flow, "a").await;
        let waiting = step(flow, "a").await;

        assert_eq!(
            (waiting.state, waiting.failures, waiting.available_at),
            (StepState::Queued, failures, in_seconds(9))
        );
        assert_eq!(waiting.error, Some(format!("Waiting for another run holding {name}.")));
        app.travel(9.seconds());
    }

    run_step(&scarlett, flow, "a").await;
    let failed = step(flow, "a").await;
    assert_eq!((failed.state, failed.failures), (StepState::Failed, 3));
    assert_eq!(failed.error, Some(format!("Waiting for another run holding {name}.")));
    assert_eq!(probe::count(flow, "worked"), 0);
    assert_eq!(
        stored(&name).await.map(|(owner, _)| owner),
        Some("another run".to_owned())
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_whose_worker_was_lost_takes_its_own_lock_back_instead_of_waiting_it_out(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = exclusive_engine();
    let name = unique("lock");
    let (flow, queued) = begin(&scarlett, &name, "retry").await?;

    // The first run took the lock and its worker died before it could release it.
    StepLock::acquire(&name, 360, &queued.id.to_string()).await?.unwrap();
    scarlett.claim(queued.id, queued.attempt.unwrap()).await?;
    expire_lease(queued.id).await;
    assert_eq!(scarlett.resume(Some(flow)).await?, 1);
    assert!(StepLock::held(&name).await?, "the dead run's lock is still in place");

    app.travel(10.seconds());
    run_step(&scarlett, flow, "a").await;

    let done = step(flow, "a").await;
    assert_eq!(
        (done.state, done.failures, done.result.clone()),
        (StepState::Completed, 1, Some(json!("worked")))
    );
    assert_eq!(probe::count(flow, "worked"), 1);
    assert_eq!(stored(&name).await, None);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn two_steps_that_need_the_same_lock_never_work_at_the_same_time(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = exclusive_engine();
    let name = unique("lock");
    let (first, first_step) = begin(&scarlett, &name, "continue").await?;
    let (second, _) = begin(&scarlett, &name, "continue").await?;

    // The first step holds the lock in the middle of its work.
    StepLock::acquire(&name, 360, &first_step.id.to_string())
        .await?
        .unwrap();

    run_step(&scarlett, second, "a").await;
    assert_eq!(step(second, "a").await.state, StepState::Queued);
    assert_eq!(probe::count(second, "worked"), 0);

    run_step(&scarlett, first, "a").await;
    assert_eq!(step(first, "a").await.state, StepState::Completed);

    app.travel(9.seconds());
    run_step(&scarlett, second, "a").await;
    assert_eq!(step(second, "a").await.state, StepState::Completed);
    assert_eq!(probe::count(second, "worked"), 1);

    Ok(())
}
