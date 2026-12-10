//! Port of scarlett.test tests/Feature/StressConcurrencyTest.php.

use std::sync::{Arc, Mutex};

use laravel::db;
use laravel::testing::prelude::*;

use crate::app::stress::{self, Hooks};
use crate::support;

async fn retains_idle_workers_while_the_root_has_not_yet_released_its_children(workers: i64) -> laravel::Result<()> {
    let observation: Arc<Mutex<Option<std::path::PathBuf>>> = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&observation);
    let hooks = Hooks {
        after_seeding: stress::hook(move |run| {
            let seen = Arc::clone(&seen);
            async move {
                let replaced = db::query!("UPDATE scarlett_steps SET class = 'observed-stress' WHERE key = 'root'")
                    .update()
                    .await?;
                assert_eq!(replaced, 1);
                let path = std::env::temp_dir().join(format!("scarlett-worker-observation-{}", run.queue));
                std::fs::write(&path, "")?;
                *seen.lock().unwrap() = Some(path);

                Ok(())
            }
        }),
        ..Hooks::default()
    };
    let mut plan = support::stress_plan(1, 2, 1, workers).await;
    plan.timing.timeout_seconds = 10;

    let outcome = stress::run(&plan, &hooks).await;

    let path = observation
        .lock()
        .unwrap()
        .clone()
        .expect("the root step must have been replaced");
    let observed = std::fs::read_to_string(&path);
    let _ = std::fs::remove_file(&path);
    let report = outcome?;
    assert_eq!((report.steps, report.completed), (3, 1));
    assert_eq!(observed?, workers.to_string());

    Ok(())
}

#[laravel::test(app = crate::support::stress)]
async fn retains_the_single_idle_worker_while_the_root_has_not_yet_released_its_children(
    _app: Application,
) -> laravel::Result<()> {
    retains_idle_workers_while_the_root_has_not_yet_released_its_children(1).await
}

#[laravel::test(app = crate::support::stress)]
async fn retains_four_idle_workers_while_the_root_has_not_yet_released_its_children(
    _app: Application,
) -> laravel::Result<()> {
    retains_idle_workers_while_the_root_has_not_yet_released_its_children(4).await
}
