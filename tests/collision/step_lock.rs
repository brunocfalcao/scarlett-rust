//! The exclusive step lock under real parallel connections. No PHP Scarlett counterpart: the lock
//! is the port of Friday's StepLock (see PARITY.md).

use std::sync::Arc;

use laravel::db;
use laravel::task;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{StepLock, clock};
use tokio::sync::Barrier;

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

async fn owner_of(name: &str) -> Option<String> {
    db::query!("SELECT owner FROM scarlett_step_locks WHERE name = {name}")
        .select_as::<String>()
        .await
        .unwrap()
        .into_iter()
        .next()
}

async fn seed(name: &str, owner: &str, seconds_from_now: i64) {
    let expires_at = Timestamp::from_microsecond(clock::now().as_microsecond() + seconds_from_now * 1_000_000).unwrap();

    db::query!("INSERT INTO scarlett_step_locks (name, owner, expires_at) VALUES ({name}, {owner}, {expires_at})")
        .insert()
        .await
        .unwrap();
}

fn acquiring(name: &str, owner: String) -> harness::Operation<Option<String>> {
    let name = name.to_owned();

    operation(async move {
        Ok(StepLock::acquire(&name, 60, &owner)
            .await?
            .map(|lock| lock.owner().to_owned()))
    })
}

#[laravel::test(app = crate::harness::create)]
async fn exactly_one_of_many_simultaneous_runs_takes_a_free_lock(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let name = unique("lock");
    let barrier = Arc::new(Barrier::new(12));

    let workers: Vec<_> = (0..12)
        .map(|index| {
            let (name, barrier) = (name.clone(), Arc::clone(&barrier));

            task::spawn(async move {
                barrier.wait().await;

                let taken = StepLock::acquire(&name, 60, &format!("owner-{index}")).await?;

                laravel::Result::<Option<String>>::Ok(taken.map(|lock| lock.owner().to_owned()))
            })
        })
        .collect();

    let mut winners = Vec::new();
    for worker in workers {
        winners.extend(worker.await??);
    }

    assert_eq!(winners.len(), 1, "{winners:?}");
    assert_eq!(owner_of(&name).await, winners.first().cloned());
    assert_eq!(
        db::query!("SELECT count(*) FROM scarlett_step_locks WHERE name = {name}")
            .select_one_as::<i64>()
            .await?,
        Some(1)
    );

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn exactly_one_of_many_simultaneous_runs_takes_over_an_expired_lock(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let name = unique("lock");
    seed(&name, "dead run", -5).await;

    let results = race(
        Lock::Named(name.clone()),
        (0..8).map(|index| acquiring(&name, format!("owner-{index}"))).collect(),
    )
    .await?;

    let winners: Vec<String> = results.into_iter().flatten().collect();
    assert_eq!(winners.len(), 1, "{winners:?}");
    assert_ne!(winners[0], "dead run");
    assert_eq!(owner_of(&name).await, Some(winners[0].clone()));

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn the_owner_wins_its_live_lock_back_against_simultaneous_strangers(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let name = unique("lock");
    seed(&name, "the step", 300).await;

    let mut operations: Vec<_> = (0..5)
        .map(|index| acquiring(&name, format!("stranger-{index}")))
        .collect();
    operations.insert(2, acquiring(&name, "the step".to_owned()));
    let results = race(Lock::Named(name.clone()), operations).await?;

    let winners: Vec<String> = results.into_iter().flatten().collect();
    assert_eq!(winners, vec!["the step".to_owned()]);
    assert_eq!(owner_of(&name).await, Some("the step".to_owned()));

    Ok(())
}

#[laravel::test(app = crate::harness::create)]
async fn a_release_racing_strangers_frees_the_lock_for_at_most_one_of_them(app: Application) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let name = unique("lock");
    seed(&name, "the step", 300).await;

    let releasing = {
        let name = name.clone();

        operation(async move {
            Ok(StepLock::release_held_by(&name, "the step")
                .await?
                .then(|| "released".to_owned()))
        })
    };
    let mut operations = vec![releasing];
    operations.extend((0..4).map(|index| acquiring(&name, format!("stranger-{index}"))));
    let results = race(Lock::Named(name.clone()), operations).await?;

    assert_eq!(
        results[0],
        Some("released".to_owned()),
        "the owner's release always succeeds"
    );
    let takers: Vec<String> = results.into_iter().skip(1).flatten().collect();
    assert!(takers.len() <= 1, "{takers:?}");
    assert_eq!(
        owner_of(&name).await,
        takers.first().cloned(),
        "the lock is free, or held by the one stranger that got it"
    );

    Ok(())
}
