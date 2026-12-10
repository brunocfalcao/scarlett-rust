use std::time::Duration;

use laravel::queue::{Attempt, Queueable, job};
use laravel::str::Uuid;
use laravel::time::ToSpan;

use crate::Scarlett;
use crate::clock;
use crate::failures;
use crate::records::{FailureRecord, StepRecord};
use crate::runner;
use crate::state::{FailureStatus, Phase};
use crate::step::Decision;

/// Runs one attempt of a step.
///
/// The framework's job options are fixed per job type, so the job itself carries a generous limit
/// and each run enforces its own step's `worker_timeout`.
#[derive(Queueable)]
pub struct ExecuteStep {
    pub step_id: Uuid,
    pub attempt: Uuid,
    pub timeout: i64,
}

#[job(name = "scarlett.execute-step", tries = 1000000, timeout = 86400.seconds())]
impl ExecuteStep {
    pub async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let outcome = match Scarlett::resolve().await {
            Ok(scarlett) => execute_step(&scarlett, self.step_id, self.attempt, self.timeout).await,
            Err(error) => Err(error),
        };

        settle(attempt, outcome);

        Ok(())
    }
}

/// Runs one attempt of a failure hook.
#[derive(Queueable)]
pub struct ExecuteFailure {
    pub failure_id: Uuid,
    pub attempt: Uuid,
    pub timeout: i64,
}

#[job(name = "scarlett.execute-failure", tries = 1000000, timeout = 86400.seconds())]
impl ExecuteFailure {
    pub async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let outcome = match Scarlett::resolve().await {
            Ok(scarlett) => execute_failure(&scarlett, self.failure_id, self.attempt, self.timeout).await,
            Err(error) => Err(error),
        };

        settle(attempt, outcome);

        Ok(())
    }
}

/// The queue never retries these jobs on its own: Scarlett's recovery owns every retry.
fn settle(attempt: &Attempt, outcome: laravel::Result<Option<i64>>) {
    match outcome {
        Ok(Some(seconds)) => attempt.release(seconds.seconds()),
        Ok(None) => {}
        Err(error) => attempt.fail(error),
    }
}

fn seconds_until(available_at: laravel::time::Timestamp) -> i64 {
    let microseconds = available_at.as_microsecond() - clock::now().as_microsecond();

    (microseconds + 999_999).div_euclid(1_000_000).max(1)
}

fn limit(timeout: i64) -> Duration {
    Duration::from_secs(u64::try_from(timeout).unwrap_or(1).max(1))
}

/// Returns the seconds to wait when the message arrived before the attempt is due.
pub(crate) async fn execute_step(
    scarlett: &Scarlett,
    step_id: Uuid,
    attempt: Uuid,
    timeout: i64,
) -> laravel::Result<Option<i64>> {
    if let Some(step) = StepRecord::find(step_id).await?
        && step.attempt == Some(attempt)
        && step.state.phase() == Phase::Queued
        && let Some(available_at) = step.available_at.filter(|available_at| clock::is_future(*available_at))
    {
        return Ok(Some(seconds_until(available_at)));
    }

    if tokio::time::timeout(limit(timeout), runner::run(scarlett, step_id, attempt))
        .await
        .is_err()
    {
        timed_out(scarlett, step_id, attempt).await?;
    } else {
        return Ok(None);
    }

    Ok(None)
}

/// A run cut off by its time limit keeps its lease until recovery takes the step back, unless the
/// step type asks to fail at once.
async fn timed_out(scarlett: &Scarlett, step_id: Uuid, attempt: Uuid) -> laravel::Result<()> {
    tracing::warn!(step = %step_id, "A Scarlett step exceeded its worker timeout");

    let Some(step) = StepRecord::find(step_id).await? else {
        return Ok(());
    };
    let Some(reason) = scarlett
        .step_type(&step.class)
        .and_then(|step_type| step_type.fails_on_timeout)
    else {
        return Ok(());
    };

    scarlett
        .decide(step_id, attempt, Decision::fail().reason(reason))
        .await?;

    Ok(())
}

pub(crate) async fn execute_failure(
    scarlett: &Scarlett,
    failure_id: Uuid,
    attempt: Uuid,
    timeout: i64,
) -> laravel::Result<Option<i64>> {
    if let Some(failure) = FailureRecord::find(failure_id).await?
        && failure.attempt == Some(attempt)
        && failure.status == FailureStatus::Queued
        && let Some(available_at) = failure
            .available_at
            .filter(|available_at| clock::is_future(*available_at))
    {
        return Ok(Some(seconds_until(available_at)));
    }

    if tokio::time::timeout(limit(timeout), failures::run(scarlett, failure_id, attempt))
        .await
        .is_err()
    {
        tracing::warn!(failure = %failure_id, "A Scarlett failure hook exceeded its worker timeout");
    }

    Ok(None)
}
