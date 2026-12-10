//! The keeper: `scarlett:daemon`, its heartbeat for a readiness check, and the scheduled housekeeping.
//! The port of Friday's dispatch daemon and its readiness check; PHP Scarlett has no counterpart.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{DaemonOptions, Scarlett, ScarlettConfig, StepState, Workflow, clock, keeper};

use crate::common::*;

fn ticks(ticks: u64) -> DaemonOptions {
    DaemonOptions {
        sleep: Duration::ZERO,
        recover_every: 15,
        ticks,
    }
}

fn retention_app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(provider().schedule_retention(5));
        })
        .refresh_database()
        .create()
}

fn shortest_retention_app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(provider().schedule_retention(0));
        })
        .refresh_database()
        .create()
}

/// A step whose worker was lost: claimed, with a lease that has run out.
async fn lost(scarlett: &Scarlett) -> laravel::Result<Uuid> {
    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?;
    abandon(scarlett, flow.id).await?;

    Ok(flow.id)
}

async fn abandon(scarlett: &Scarlett, flow: Uuid) -> laravel::Result<()> {
    let queued = step(flow, "a").await;
    scarlett.claim(queued.id, queued.attempt.unwrap()).await?;
    expire_lease(queued.id).await;

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The heartbeat
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn a_keeper_that_never_ran_is_not_alive(_app: Application) -> laravel::Result<()> {
    let scarlett = scarlett();

    assert_eq!(keeper::last_heartbeat(&scarlett).await?, None);
    assert!(!keeper::is_alive(&scarlett).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_heartbeat_counts_for_fifteen_seconds(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let scarlett = scarlett();
    let recorded = clock::now().as_second();

    keeper::record_heartbeat(&scarlett).await?;
    assert_eq!(keeper::last_heartbeat(&scarlett).await?, Some(recorded));
    assert!(keeper::is_alive(&scarlett).await?);

    app.travel(15.seconds());
    assert!(keeper::is_alive(&scarlett).await?, "exactly at the limit");

    app.travel(1.seconds());
    assert!(!keeper::is_alive(&scarlett).await?, "one second past the limit");
    assert_eq!(
        keeper::last_heartbeat(&scarlett).await?,
        Some(recorded),
        "a stale heartbeat can still be read"
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_stopped_keeper_leaves_nothing_behind_after_twice_the_limit(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let scarlett = scarlett();
    keeper::record_heartbeat(&scarlett).await?;

    app.travel(29.seconds());
    assert!(keeper::last_heartbeat(&scarlett).await?.is_some());

    app.travel(2.seconds());
    assert_eq!(keeper::last_heartbeat(&scarlett).await?, None);
    assert!(!keeper::is_alive(&scarlett).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_newer_heartbeat_replaces_the_older_one(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let scarlett = scarlett();
    keeper::record_heartbeat(&scarlett).await?;

    app.travel(14.seconds());
    keeper::record_heartbeat(&scarlett).await?;
    let renewed = clock::now().as_second();

    app.travel(15.seconds());
    assert_eq!(keeper::last_heartbeat(&scarlett).await?, Some(renewed));
    assert!(keeper::is_alive(&scarlett).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_limit_can_be_changed_but_never_below_five_seconds(app: Application) -> laravel::Result<()> {
    app.freeze_second();

    for (configured, effective) in [(1, 5), (4, 5), (5, 5), (6, 6), (60, 60)] {
        let key = unique("heartbeat");
        let scarlett = engine(|config| {
            config.keeper_max_age_seconds = configured;
            config.keeper_heartbeat_key = key;
        });
        assert_eq!(keeper::max_age_seconds(&scarlett), effective);

        keeper::record_heartbeat(&scarlett).await?;
        app.travel(effective.seconds());
        assert!(keeper::is_alive(&scarlett).await?, "{configured}: at the limit");
        app.travel(1.seconds());
        assert!(!keeper::is_alive(&scarlett).await?, "{configured}: past the limit");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn two_keepers_with_their_own_keys_do_not_vouch_for_each_other(_app: Application) -> laravel::Result<()> {
    let first = engine(|config| config.keeper_heartbeat_key = "keeper:first".to_owned());
    let second = engine(|config| config.keeper_heartbeat_key = "keeper:second".to_owned());

    keeper::record_heartbeat(&first).await?;

    assert!(keeper::is_alive(&first).await?);
    assert!(!keeper::is_alive(&second).await?);
    assert!(!keeper::is_alive(&scarlett()).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_heartbeat_can_live_in_a_named_cache_store(_app: Application) -> laravel::Result<()> {
    let named = engine(|config| config.keeper_cache_store = Some("memory".to_owned()));

    keeper::record_heartbeat(&named).await?;

    assert!(keeper::is_alive(&named).await?);
    assert_eq!(
        laravel::cache::store("memory")?
            .get::<i64>(keeper::DEFAULT_HEARTBEAT_KEY)
            .await?,
        keeper::last_heartbeat(&named).await?
    );

    Ok(())
}

#[test]
fn the_keeper_settings_default_to_fifteen_seconds_on_the_default_store() {
    let config = ScarlettConfig::default();

    assert_eq!(config.keeper_heartbeat_key, "scarlett:keeper:last-tick");
    assert_eq!(config.keeper_max_age_seconds, 15);
    assert_eq!(config.keeper_cache_store, None);
}

#[laravel::test(app = crate::common::create)]
async fn refuses_keeper_settings_that_cannot_work(_app: Application) -> laravel::Result<()> {
    for age in [0, -1] {
        let error = engine(|config| config.keeper_max_age_seconds = age)
            .config()
            .validate()
            .expect_err("refused");
        assert_eq!(
            error.to_string(),
            "scarlett.keeper_max_age_seconds must be a positive integer."
        );
    }

    let empty = "scarlett.keeper_heartbeat_key and scarlett.keeper_cache_store must not be empty.";
    assert_eq!(
        engine(|config| config.keeper_heartbeat_key = String::new())
            .config()
            .validate()
            .expect_err("refused")
            .to_string(),
        empty
    );
    assert_eq!(
        engine(|config| config.keeper_cache_store = Some(String::new()))
            .config()
            .validate()
            .expect_err("refused")
            .to_string(),
        empty
    );

    engine(|config| config.keeper_cache_store = Some("memory".to_owned()))
        .config()
        .validate()?;

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The daemon loop
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn the_daemon_runs_the_asked_number_of_ticks_and_reports_each_one(_app: Application) -> laravel::Result<()> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let scarlett = provider()
        .on_daemon_tick({
            let seen = Arc::clone(&seen);
            move |tick| {
                let seen = Arc::clone(&seen);
                async move { seen.lock().unwrap().push(tick) }
            }
        })
        .build();

    assert_eq!(scarlett.daemon(&ticks(3), || false).await?, 3);
    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);

    assert_eq!(scarlett.daemon(&ticks(1), || false).await?, 1);
    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3, 1], "each run counts from one");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_daemon_runs_until_it_is_told_to_stop(_app: Application) -> laravel::Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    let scarlett = provider()
        .on_daemon_tick({
            let stop = Arc::clone(&stop);
            move |tick| {
                let stop = Arc::clone(&stop);
                async move {
                    if tick == 4 {
                        stop.store(true, Ordering::SeqCst);
                    }
                }
            }
        })
        .build();

    let ran = scarlett.daemon(&ticks(0), || stop.load(Ordering::SeqCst)).await?;

    assert_eq!(ran, 4, "zero ticks means until stopped");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_daemon_told_to_stop_before_it_starts_still_finishes_its_first_tick(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let flow = lost(&scarlett).await?;

    assert_eq!(scarlett.daemon(&ticks(0), || true).await?, 1);

    assert_eq!(
        step(flow, "a").await.state,
        StepState::Queued,
        "the first tick recovered the lost step"
    );
    assert!(keeper::is_alive(&scarlett).await?);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_daemon_records_a_heartbeat_on_every_tick(app: Application) -> laravel::Result<()> {
    app.freeze_second();
    let started = clock::now().as_second();
    let scarlett = provider()
        .on_daemon_tick({
            let app = app.clone();
            move |_tick| {
                let app = app.clone();
                async move {
                    app.travel(20.seconds());
                }
            }
        })
        .build();

    scarlett.daemon(&ticks(1), || false).await?;
    assert_eq!(
        keeper::last_heartbeat(&scarlett).await?,
        Some(started),
        "recorded before the tick callback"
    );

    scarlett.daemon(&ticks(3), || false).await?;
    assert_eq!(
        keeper::last_heartbeat(&scarlett).await?,
        Some(started + 60),
        "the third tick, forty seconds after the first of this run"
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_daemon_recovers_lost_work_at_once_and_then_every_fifteen_seconds(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let base = scarlett();
    let first = lost(&base).await?;
    let second = base.start(Workflow::new(vec![ok("a")])).await?.id;
    let seen = Arc::new(Mutex::new(Vec::new()));

    let scarlett = provider()
        .on_daemon_tick({
            let (app, base, seen) = (app.clone(), base.clone(), Arc::clone(&seen));
            move |tick| {
                let (app, base, seen) = (app.clone(), base.clone(), Arc::clone(&seen));
                async move {
                    let state = step(second, "a").await.state;
                    seen.lock().unwrap().push((tick, state));

                    match tick {
                        // A second worker is lost right after the first recovery pass.
                        1 => abandon(&base, second).await.unwrap(),
                        2 => {
                            app.travel(14.seconds());
                        }
                        3 => {
                            app.travel(1.seconds());
                        }
                        _ => {}
                    }
                }
            }
        })
        .build();

    assert_eq!(scarlett.daemon(&ticks(4), || false).await?, 4);

    assert_eq!(
        step(first, "a").await.state,
        StepState::Queued,
        "recovered by the first tick"
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (1, StepState::Queued),
            (2, StepState::Running),
            (3, StepState::Running),
            (4, StepState::Queued),
        ],
        "the second lost step waits for the pass fifteen seconds after the first, not fourteen"
    );
    assert_eq!(step(second, "a").await.failures, 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_daemon_honours_another_recovery_interval(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let base = scarlett();
    let flow = base.start(Workflow::new(vec![ok("a")])).await?.id;
    let seen = Arc::new(Mutex::new(Vec::new()));

    let scarlett = provider()
        .on_daemon_tick({
            let (app, base, seen) = (app.clone(), base.clone(), Arc::clone(&seen));
            move |tick| {
                let (app, base, seen) = (app.clone(), base.clone(), Arc::clone(&seen));
                async move {
                    let state = step(flow, "a").await.state;
                    seen.lock().unwrap().push(state);

                    match tick {
                        1 => abandon(&base, flow).await.unwrap(),
                        2 => {
                            app.travel(3.seconds());
                        }
                        _ => {}
                    }
                }
            }
        })
        .build();

    scarlett
        .daemon(
            &DaemonOptions {
                sleep: Duration::ZERO,
                recover_every: 3,
                ticks: 3,
            },
            || false,
        )
        .await?;

    assert_eq!(
        *seen.lock().unwrap(),
        vec![StepState::Queued, StepState::Running, StepState::Queued]
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_heartbeat_that_cannot_be_stored_does_not_stop_recovery(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.keeper_cache_store = Some("no-such-store".to_owned()));
    let flow = lost(&scarlett).await?;

    assert_eq!(scarlett.daemon(&ticks(2), || false).await?, 2);

    assert_eq!(step(flow, "a").await.state, StepState::Queued);
    assert!(
        keeper::is_alive(&scarlett).await.is_err(),
        "a readiness check on a missing store fails loudly"
    );

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The commands
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn the_readiness_command_fails_until_the_daemon_has_ticked_and_again_once_it_is_stale(
    app: Application,
) -> laravel::Result<()> {
    app.freeze_second();

    let missing = app.command("scarlett:alive").await;
    missing.assert_exit_code(1);
    missing.assert_error_output_contains("The Scarlett keeper heartbeat is missing or older than 15s.");

    let daemon = app.command("scarlett:daemon --ticks=1 --sleep=0").await;
    daemon.assert_successful();
    daemon.assert_error_output_contains("Scarlett daemon started: recovery every 15s, heartbeat every 0ms.");

    let alive = app.command("scarlett:alive").await;
    alive.assert_successful();
    alive.assert_error_output_contains("The Scarlett keeper heartbeat is current.");

    app.travel(15.seconds());
    app.command("scarlett:alive").await.assert_successful();

    app.travel(1.seconds());
    app.command("scarlett:alive").await.assert_exit_code(1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_daemon_command_recovers_lost_work(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let flow = lost(&scarlett).await?;

    app.command("scarlett:daemon --ticks=2 --sleep=0 --recover-every=0")
        .await
        .assert_successful();

    let recovered = step(flow, "a").await;
    assert_eq!((recovered.state, recovered.failures), (StepState::Queued, 1));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_daemon_command_refuses_options_that_are_not_numbers(app: Application) -> laravel::Result<()> {
    for arguments in ["--ticks=many", "--sleep=-1", "--recover-every=soon"] {
        app.command(&format!("scarlett:daemon {arguments}"))
            .await
            .assert_failed();
    }
    assert!(!keeper::is_alive(&scarlett()).await?, "a refused daemon never ticked");

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Scheduled housekeeping
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = retention_app)]
async fn one_line_schedules_the_hourly_archive_and_the_nightly_purge(app: Application) -> laravel::Result<()> {
    let listed = app.command("schedule:list -v").await;
    listed.assert_successful();
    let output = listed.output();

    let line = |command: &str| {
        output
            .lines()
            .find(|line| line.contains(command))
            .unwrap_or_else(|| panic!("{command} is not scheduled:\n{output}"))
            .to_owned()
    };
    assert!(line("scarlett:archive --days=5").contains("0 * * * *"), "{output}");
    assert!(line("scarlett:purge --days=5").contains("5 2 * * *"), "{output}");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn nothing_is_scheduled_unless_the_application_asks(app: Application) -> laravel::Result<()> {
    let listed = app.command("schedule:list -v").await;
    let output = format!("{}{}", listed.output(), listed.error_output());

    assert!(!output.contains("scarlett:archive"), "{output}");
    assert!(!output.contains("scarlett:purge"), "{output}");

    Ok(())
}

#[laravel::test(app = shortest_retention_app)]
async fn the_shortest_retention_is_one_day(app: Application) -> laravel::Result<()> {
    let listed = app.command("schedule:list -v").await;
    let output = listed.output();

    assert!(output.contains("scarlett:archive --days=1"), "{output}");
    assert!(output.contains("scarlett:purge --days=1"), "{output}");

    Ok(())
}

#[laravel::test(app = retention_app)]
async fn the_scheduled_command_lines_run_as_written(app: Application) -> laravel::Result<()> {
    let archived = app.command("scarlett:archive --days=5").await;
    archived.assert_successful();
    archived.assert_error_output_contains("Archived 0 workflow(s).");

    let purged = app.command("scarlett:purge --days=5").await;
    purged.assert_successful();
    purged.assert_error_output_contains("Purged 0 workflow(s).");

    Ok(())
}
