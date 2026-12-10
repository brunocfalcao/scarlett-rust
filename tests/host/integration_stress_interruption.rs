//! Port of scarlett.test tests/Integration/StressInterruptionTest.php. PHP finds the disposable
//! SQLite file through a private temporary folder; here the run gets a database name prefix of
//! its own, and the test looks for databases that carry it.

use std::time::{Duration, Instant};

use laravel::testing::prelude::*;

use crate::support;

#[cfg(unix)]
mod unix_interruption {
    use std::process::Command;
    use std::time::{Duration, Instant};

    use laravel::console::Signal;
    use laravel::process::Process;
    use laravel::testing::prelude::*;

    use crate::support;

    fn workers_of(parent: u32) -> Vec<u32> {
        let listing = Command::new("ps")
            .args(["-axo", "pid=,ppid=,command="])
            .output()
            .expect("ps must be available");

        String::from_utf8_lossy(&listing.stdout)
            .lines()
            .filter_map(|line| {
                let mut parts = line.split_whitespace();
                let (pid, ppid) = (parts.next()?.parse::<u32>().ok()?, parts.next()?.parse::<u32>().ok()?);
                let command = parts.collect::<Vec<_>>().join(" ");

                (ppid == parent && command.contains("queue:work database")).then_some(pid)
            })
            .collect()
    }

    fn still_running(pids: &[u32]) -> Vec<u32> {
        pids.iter()
            .copied()
            .filter(|pid| {
                Command::new("ps")
                    .args(["-p", &pid.to_string(), "-o", "command="])
                    .output()
                    .is_ok_and(|listing| String::from_utf8_lossy(&listing.stdout).contains("queue:work database"))
            })
            .collect()
    }

    fn stop(pids: &[u32]) {
        for pid in still_running(pids) {
            let _ = Command::new("kill").args(["-KILL", &pid.to_string()]).status();
        }
    }

    pub async fn run() -> laravel::Result<()> {
        let prefix = format!("{}_", support::unique("scarlett_rust_stress_"));
        let process = Process::new([
            support::HOST_BINARY.to_string_lossy().into_owned(),
            "scarlett:stress".to_owned(),
            "--workflows=30".to_owned(),
            "--width=3".to_owned(),
            "--depth=3".to_owned(),
            "--workers=4".to_owned(),
            "--timeout=30".to_owned(),
            "--busy-timeout=30000".to_owned(),
        ])
        .env("APP_ENV", "local")
        .env("DATABASE_URL", support::host_url())
        .env("SCARLETT_STRESS_DATABASE_PREFIX", prefix.as_str())
        .timeout(40.seconds())
        .start()?;
        let parent = process.id().expect("the stress run must have a process id");

        let mut worker_pids: Vec<u32> = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while worker_pids.is_empty() && process.running() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            worker_pids = workers_of(parent);
        }
        let databases = support::databases_like(&prefix);

        let outcome = async {
            assert_eq!(databases, 1, "the run must have created its disposable database");
            assert!(!worker_pids.is_empty(), "the run must have started its workers");

            process.signal(Signal::Terminate)?;
            let result = process.wait().await?;
            assert!(result.failed(), "{}{}", result.error_output(), result.output());
            assert!(
                result.error_output().contains("Stress run interrupted."),
                "{}",
                result.error_output()
            );

            let deadline = Instant::now() + Duration::from_secs(10);
            let mut remaining = still_running(&worker_pids);
            while !remaining.is_empty() && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
                remaining = still_running(&worker_pids);
            }
            assert_eq!(remaining, Vec::<u32>::new());
            assert_eq!(support::databases_like(&prefix), 0);

            laravel::Result::Ok(())
        }
        .await;

        stop(&worker_pids);

        outcome
    }
}

#[cfg(windows)]
mod windows_interruption {
    use std::time::{Duration, Instant};

    use tokio::sync::Notify;

    use crate::app::stress::{self, Hooks};
    use crate::support;

    pub async fn run() -> laravel::Result<()> {
        let mut plan = support::stress_plan(30, 3, 3, 4).await;
        plan.timing.timeout_seconds = 30;
        plan.timing.busy_timeout_ms = 30_000;
        let prefix = plan.database_prefix.clone();
        let interrupt = std::sync::Arc::new(Notify::new());
        let trigger = std::sync::Arc::clone(&interrupt);
        let watched = prefix.clone();

        let watcher = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(20);
            while support::databases_like(&watched) == 0 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let created = support::databases_like(&watched);
            tokio::time::sleep(Duration::from_millis(400)).await;
            trigger.notify_one();
            created
        });

        let error = stress::run_until(&plan, &Hooks::default(), interrupt.notified())
            .await
            .expect_err("interrupted stress run must fail");
        let created = watcher.await.expect("watcher task");

        assert_eq!(created, 1, "the run must have created its disposable database");
        assert!(error.to_string().contains("Stress run interrupted."), "{error}");
        assert_eq!(support::databases_like(&prefix), 0);

        Ok(())
    }
}

#[laravel::test(app = crate::support::stress)]
async fn cleans_the_disposable_stress_database_after_termination(_app: Application) -> laravel::Result<()> {
    let _ = (Duration::ZERO, Instant::now(), support::host_url());
    #[cfg(unix)]
    {
        unix_interruption::run().await
    }
    #[cfg(windows)]
    {
        windows_interruption::run().await
    }
}
