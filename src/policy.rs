//! Opt-in step settings: one constant on a step type gives it a retry budget, a doubling backoff,
//! a time limit with a matching lease, and a rule for each kind of error.

#[cfg(feature = "sqlite")]
use laravel::db::sqlx::error::DatabaseError;
use laravel::db::sqlx::{self, error::ErrorKind};

use crate::config::ExecutionOptions;
use crate::error::{Throttled, find_sqlx_error};
use crate::step::Failure;

/// The reason saved on a step that was failed because it ran past its time limit.
pub const TIMED_OUT_REASON: &str = "The run took longer than its time limit.";

/// The lease outlives the time limit by this much, so recovery never takes a step from a worker
/// that is still inside its limit.
pub const LEASE_MARGIN_SECONDS: i64 = 60;

pub const TRANSIENT_BACKOFF_CAP_SECONDS: i64 = 240;

/// Database errors that pass on their own: serialization failure, deadlock, lost or refused
/// connection, and a server that is shutting down or starting.
pub const RETRYABLE_SQL_STATES: [&str; 8] = ["40001", "40P01", "08006", "08001", "08004", "57P01", "57P02", "57P03"];

/// Database errors a retry cannot fix: unique, not-null and foreign key violations, a missing
/// table or column, a syntax error and a number out of range.
pub const PERMANENT_SQL_STATES: [&str; 7] = ["23505", "23502", "23503", "42P01", "42703", "42601", "22003"];

pub const RETRYABLE_SQL_MESSAGES: [&str; 11] = [
    "deadlock detected",
    "could not serialize access",
    "canceling statement due to lock timeout",
    "server closed the connection unexpectedly",
    "connection reset by peer",
    "SSL connection has been closed unexpectedly",
    "too many connections",
    "deadlock found when trying to get lock",
    "lock wait timeout exceeded",
    "database is locked",
    "database table is locked",
];

const MAX_REASON_CHARACTERS: usize = 2000;

/// The settings of one step type. Set them with `const POLICY: Option<StepPolicy>` on the step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepPolicy {
    /// How many times the step may run before it fails. At least one.
    pub attempts: i64,
    /// The time limit of one run.
    pub timeout_seconds: i64,
    /// The wait before the first retry.
    pub backoff_seconds: i64,
    /// When larger than `backoff_seconds`, each retry waits twice as long as the one before, up
    /// to this many seconds.
    pub max_backoff_seconds: i64,
    /// When false, an error on the last attempt is offered to `Step::ignores` instead of being
    /// retried, so a step that ignores it completes and the workflow carries on.
    pub failure_stops_workflow: bool,
    /// Fail the step as soon as a run passes its time limit, instead of waiting for recovery.
    pub fail_on_timeout: bool,
    /// Fail on the first error of any kind, without a retry.
    pub fail_on_any_exception: bool,
    /// When false, a run whose worker was lost is not started again: the step fails. Takes effect
    /// only when the application chooses [`crate::policies::NeverRerunLostWork`] as its retry policy.
    pub rerun_after_lost_worker: bool,
}

impl Default for StepPolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl StepPolicy {
    pub const fn new() -> Self {
        Self {
            attempts: 3,
            timeout_seconds: 300,
            backoff_seconds: 10,
            max_backoff_seconds: 0,
            failure_stops_workflow: true,
            fail_on_timeout: false,
            fail_on_any_exception: false,
            rerun_after_lost_worker: true,
        }
    }

    pub const fn attempts(mut self, attempts: i64) -> Self {
        self.attempts = attempts;
        self
    }

    pub const fn timeout_seconds(mut self, seconds: i64) -> Self {
        self.timeout_seconds = seconds;
        self
    }

    pub const fn backoff_seconds(mut self, seconds: i64) -> Self {
        self.backoff_seconds = seconds;
        self
    }

    pub const fn max_backoff_seconds(mut self, seconds: i64) -> Self {
        self.max_backoff_seconds = seconds;
        self
    }

    pub const fn failure_stops_workflow(mut self, stops: bool) -> Self {
        self.failure_stops_workflow = stops;
        self
    }

    pub const fn fail_on_timeout(mut self, fail: bool) -> Self {
        self.fail_on_timeout = fail;
        self
    }

    pub const fn fail_on_any_exception(mut self, fail: bool) -> Self {
        self.fail_on_any_exception = fail;
        self
    }

    pub const fn rerun_after_lost_worker(mut self, rerun: bool) -> Self {
        self.rerun_after_lost_worker = rerun;
        self
    }

    /// The waits between attempts: one fixed wait, or a doubling series up to the cap.
    pub fn backoff_schedule(&self) -> Vec<i64> {
        let base = self.backoff_seconds.max(0);
        if self.max_backoff_seconds <= base {
            return vec![base];
        }

        (0..(self.attempts - 1).max(1))
            .map(|retry| self.max_backoff_seconds.min(base.max(1).saturating_mul(doubled(retry))))
            .collect()
    }

    pub fn execution_options(&self) -> ExecutionOptions {
        self.execution_options_with_timeout(self.timeout_seconds)
    }

    /// The same settings with another time limit, for a step whose limit depends on its work.
    pub fn execution_options_with_timeout(&self, timeout_seconds: i64) -> ExecutionOptions {
        ExecutionOptions::new()
            .worker_timeout(timeout_seconds)
            .lease_seconds(timeout_seconds + LEASE_MARGIN_SECONDS)
            .attempts(self.attempts.max(1))
            .backoff_seconds(self.backoff_schedule())
    }

    /// How long an exclusive lock of this step should last: as long as its lease.
    pub const fn exclusive_lease_seconds(&self) -> i64 {
        self.timeout_seconds + LEASE_MARGIN_SECONDS
    }

    /// A growing wait for an error that is known to pass, such as an overloaded provider: 15
    /// seconds doubling to four minutes, and beyond that up to `max_backoff_seconds` when it is
    /// larger. Return it from `Step::retry_delay`.
    pub fn transient_delay(&self, failures: i64) -> u64 {
        let retry = failures.clamp(0, 20);
        let wait = TRANSIENT_BACKOFF_CAP_SECONDS.min(15_i64.saturating_mul(doubled(retry)));
        let wait = if self.max_backoff_seconds <= wait {
            wait
        } else {
            self.max_backoff_seconds.min(wait.saturating_mul(doubled(retry)))
        };

        u64::try_from(wait).unwrap_or(0)
    }
}

fn doubled(retry: i64) -> i64 {
    1_i64 << retry.clamp(0, 20)
}

/// A step asks to run again after a wait, spending an attempt.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct RetryLater {
    pub seconds: u64,
    pub reason: String,
}

/// The error a step returns to run again after `seconds`, spending an attempt.
pub fn retry_later(seconds: u64, reason: impl Into<String>) -> laravel::Error {
    RetryLater {
        seconds,
        reason: reason.into(),
    }
    .into()
}

/// The error a step returns to carry on from its saved progress after `seconds`, without spending
/// an attempt.
pub fn continue_later(seconds: u64) -> laravel::Error {
    Throttled::new(seconds)
        .with_message("Continuing from saved progress.")
        .into()
}

/// Whether a failure hook was reached because the step ran past its time limit.
pub fn timed_out(failure: &Failure) -> bool {
    failure.reason.as_deref() == Some(TIMED_OUT_REASON)
}

/// The wait before a step that hit a passing database error runs again: 2, 4, then 5 seconds.
pub fn passing_database_delay(failures: i64) -> u64 {
    u64::try_from(5.min(2 * doubled(failures.clamp(0, 3)))).unwrap_or(5)
}

fn sql_state(database: &sqlx::Error) -> Option<String> {
    database
        .as_database_error()
        .and_then(|error| error.code().map(|code| code.into_owned()))
}

/// A database error that passes on its own across PostgreSQL, MySQL/MariaDB and SQLite: deadlocks,
/// serialization conflicts, lock timeouts, lost connections and server restarts.
pub fn is_passing_database_error(error: &laravel::Error) -> bool {
    let Some(database) = find_sqlx_error(error) else {
        return false;
    };
    if laravel::db::is_lost_connection(error) {
        return true;
    }
    if let sqlx::Error::Io(io) = database
        && matches!(
            io.kind(),
            std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::NotConnected
        )
    {
        return true;
    }
    #[cfg(feature = "sqlite")]
    if let Some(sqlite) = database
        .as_database_error()
        .and_then(|err| err.try_downcast_ref::<sqlx::sqlite::SqliteError>())
        && sqlite
            .code()
            .and_then(|code| code.parse::<u32>().ok())
            .is_some_and(|numeric| matches!(numeric & 0xff, 5 | 6))
    {
        return true;
    }
    if let Some(code) = sql_state(database) {
        if RETRYABLE_SQL_STATES.contains(&code.as_str())
            || code.starts_with("08")
            || matches!(
                code.as_str(),
                "25006" | "25P03" | "55P03" | "57014" | "57P05" | "1020" | "1040" | "1205" | "1213" | "4031"
            )
        {
            return true;
        }
        // SQLite busy/locked codes are 1-3 digit numbers (5, 6, 261, 262, 517, 518, 773).
        // Restricting length prevents 5-char SQLSTATEs (e.g. 42501, 22021) and 4-digit MySQL codes
        // from colliding with `numeric & 0xff in 5 | 6`.
        if code.len() <= 3 && code.parse::<u32>().is_ok_and(|numeric| matches!(numeric & 0xff, 5 | 6)) {
            return true;
        }
    }
    #[cfg(feature = "mysql")]
    if let Some(mysql) = database
        .as_database_error()
        .and_then(|err| err.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        && matches!(mysql.number(), 1020 | 1040 | 1205 | 1213 | 4031)
    {
        return true;
    }

    let message = database.to_string().to_lowercase();

    RETRYABLE_SQL_MESSAGES
        .iter()
        .any(|known| message.contains(&known.to_lowercase()))
}

/// A database error no retry can fix across PostgreSQL, MySQL/MariaDB and SQLite.
pub fn is_permanent_database_error(error: &laravel::Error) -> bool {
    let Some(database) = find_sqlx_error(error) else {
        return false;
    };
    if let Some(db_error) = database.as_database_error()
        && matches!(
            db_error.kind(),
            ErrorKind::UniqueViolation
                | ErrorKind::ForeignKeyViolation
                | ErrorKind::NotNullViolation
                | ErrorKind::CheckViolation
        )
    {
        return true;
    }

    sql_state(database).is_some_and(|state| {
        PERMANENT_SQL_STATES.contains(&state.as_str())
            || matches!(state.as_str(), "23000" | "42S02" | "42S22" | "42000" | "1")
    })
}

/// The reason saved on a failed step: the error's message, or a plain word when it has none. The
/// text of the step's own errors is stored as it is, as the engine does for a retried error; a step
/// that must keep it private overrides `Step::failure_reason`.
pub fn reason_of(error: &laravel::Error) -> String {
    let message = error.to_string();
    let message = if message.is_empty() {
        "Error".to_owned()
    } else {
        message
    };

    message.chars().take(MAX_REASON_CHARACTERS).collect()
}
