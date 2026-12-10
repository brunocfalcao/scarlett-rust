use std::time::Duration;

use laravel::console::{Console, command};
use laravel::str::Uuid;
use laravel::time::Timestamp;

use crate::clock;
use crate::error::{InvalidArgument, invalid};
use crate::history;
use crate::keeper;
use crate::throttle;
use crate::{DaemonOptions, Scarlett};

const INVALID: u8 = 2;

/// Recover expired executions and replay lost deliveries.
#[command("scarlett:recover")]
pub async fn recover(
    /// Limit recovery to one workflow.
    workflow: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let workflow = match workflow.as_deref().map(Uuid::parse_str) {
        Some(Ok(workflow)) => Some(workflow),
        Some(Err(_)) => {
            console.error("The workflow must be a UUID.");

            return Ok(INVALID);
        }
        None => None,
    };

    let recovered = Scarlett::resolve().await?.resume(workflow).await?;
    console.info(format!("Recovered {recovered} execution(s)."));

    Ok(0)
}

/// Archive old settled workflows without changing existing archive timestamps.
#[command("scarlett:archive")]
pub async fn archive(
    /// Archive workflows finished more than this many minutes ago.
    #[arg(long)]
    minutes: Option<String>,
    /// Archive workflows finished more than this many days ago.
    #[arg(long)]
    days: Option<String>,
    /// Maximum workflows fetched per batch.
    #[arg(long)]
    batch: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let (cutoff, batch) = match retention(minutes.as_deref(), days.as_deref(), batch.as_deref()) {
        Ok(retention) => retention,
        Err(error) => return refuse(console, error),
    };

    let archived = Scarlett::resolve().await?.archive_before(cutoff, batch).await?;
    console.info(format!("Archived {archived} workflow(s)."));

    Ok(0)
}

/// Delete workflows that were archived long enough ago.
#[command("scarlett:purge")]
pub async fn purge(
    /// Purge workflows archived more than this many minutes ago.
    #[arg(long)]
    minutes: Option<String>,
    /// Purge workflows archived more than this many days ago.
    #[arg(long)]
    days: Option<String>,
    /// Maximum workflows fetched per batch.
    #[arg(long)]
    batch: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let (cutoff, batch) = match retention(minutes.as_deref(), days.as_deref(), batch.as_deref()) {
        Ok(retention) => retention,
        Err(error) => return refuse(console, error),
    };

    let purged = Scarlett::resolve().await?.purge(cutoff, batch).await?;
    console.info(format!("Purged {purged} workflow(s)."));

    Ok(0)
}

/// Remove expired Scarlett throttle identities without affecting active quotas.
#[command("scarlett:prune-throttles")]
pub async fn prune_throttles(
    /// Maximum identities fetched per batch.
    #[arg(long)]
    batch: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let Some(batch) = positive(batch.as_deref(), throttle::DEFAULT_PRUNE_BATCH_SIZE) else {
        console.error("The batch size must be a positive integer.");

        return Ok(INVALID);
    };

    let removed = Scarlett::resolve().await?.prune_throttles(batch).await?;
    console.info(format!("Removed {removed} expired throttle identities."));

    Ok(0)
}

/// Keep background work moving: recover lost or abandoned work and record a heartbeat.
#[command("scarlett:daemon", long_running)]
pub async fn daemon(
    /// Milliseconds between heartbeats.
    #[arg(long, default_value_t = 1000)]
    sleep: u64,
    /// Seconds between recovery passes.
    #[arg(long, default_value_t = 15)]
    recover_every: u64,
    /// Stop after this many heartbeats; 0 runs until stopped.
    #[arg(long, default_value_t = 0)]
    ticks: u64,
    console: &mut Console,
) -> laravel::Result<u8> {
    let scarlett = Scarlett::resolve().await?;
    let shutdown = console.trap_shutdown()?;
    let options = DaemonOptions {
        sleep: Duration::from_millis(sleep),
        recover_every: i64::try_from(recover_every.max(1)).unwrap_or(15),
        ticks,
    };

    console.info(format!(
        "Scarlett daemon started: recovery every {}s, heartbeat every {sleep}ms.",
        options.recover_every
    ));

    scarlett.daemon(&options, || shutdown.is_requested()).await?;

    Ok(0)
}

/// Report whether the keeper recorded a heartbeat recently enough, for a readiness check.
#[command("scarlett:alive")]
pub async fn alive(console: &mut Console) -> laravel::Result<u8> {
    let scarlett = Scarlett::resolve().await?;
    if keeper::is_alive(&scarlett).await? {
        console.info("The Scarlett keeper heartbeat is current.");

        return Ok(0);
    }
    console.error(format!(
        "The Scarlett keeper heartbeat is missing or older than {}s.",
        keeper::max_age_seconds(&scarlett)
    ));

    Ok(1)
}

fn refuse(console: &mut Console, error: laravel::Error) -> laravel::Result<u8> {
    if error.is::<InvalidArgument>() {
        console.error(error.to_string());

        return Ok(INVALID);
    }

    Err(error)
}

fn positive(value: Option<&str>, default: i64) -> Option<i64> {
    match value {
        None => Some(default),
        Some(value) => value.trim().parse::<i64>().ok().filter(|parsed| *parsed >= 1),
    }
}

fn retention(minutes: Option<&str>, days: Option<&str>, batch: Option<&str>) -> laravel::Result<(Timestamp, i64)> {
    let cutoff = cutoff(minutes, days)?;
    let batch =
        positive(batch, history::DEFAULT_BATCH_SIZE).ok_or_else(|| invalid("--batch must be a positive integer."))?;

    Ok((cutoff, batch))
}

fn cutoff(minutes: Option<&str>, days: Option<&str>) -> laravel::Result<Timestamp> {
    let (age, unit) = match (minutes, days) {
        (Some(minutes), None) => (minutes, 60),
        (None, Some(days)) => (days, 86_400),
        _ => return Err(invalid("Provide exactly one age: --minutes or --days.")),
    };

    let age = age
        .trim()
        .parse::<i64>()
        .ok()
        .filter(|age| *age >= 0)
        .ok_or_else(|| invalid("Retention age must be a non-negative integer."))?;

    let now = clock::now();
    age.checked_mul(unit)
        .and_then(|seconds| seconds.checked_mul(1_000_000))
        .and_then(|microseconds| now.as_microsecond().checked_sub(microseconds))
        .and_then(|microseconds| Timestamp::from_microsecond(microseconds).ok())
        .filter(|cutoff| cutoff.as_second() >= -62_135_596_800)
        .ok_or_else(|| invalid("Retention age is outside the supported date range."))
}
