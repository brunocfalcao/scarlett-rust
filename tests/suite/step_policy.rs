//! The opt-in step settings (`StepPolicy`): the port of Friday's BackgroundStep rules, with no PHP
//! Scarlett counterpart. See PARITY.md.

use std::fmt;
use std::time::Duration;

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::policy::{
    self, LEASE_MARGIN_SECONDS, PERMANENT_SQL_STATES, RETRYABLE_SQL_MESSAGES, RETRYABLE_SQL_STATES, TIMED_OUT_REASON,
};
use scarlett::{
    BudgetRetryPolicy, Context, ExecuteStep, ExecutionOptions, Failure, Inputs, NeverRerunLostWork, Node, Outcome,
    RetryLater, Scarlett, Step, StepPolicy, StepRecord, StepState, StepType, Throttled, Workflow, async_trait, clock,
};
use serde_json::{Value, json};

use crate::common::*;

fn in_seconds(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap())
}

macro_rules! marker_error {
    ($name:ident, $text:literal) => {
        #[derive(Debug)]
        struct $name;

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str($text)
            }
        }

        impl std::error::Error for $name {}
    };
}

marker_error!(Transient, "The provider is overloaded.");
marker_error!(Ignorable, "The optional extra could not be added.");
marker_error!(Both, "The provider dropped the optional extra.");

/// A database error as the driver reports it, built by hand: the framework drops a connection that
/// reports a lost-connection SQLSTATE, and with it the test's transaction.
#[derive(Debug)]
struct ReportedDatabaseError {
    code: String,
    message: String,
}

impl fmt::Display for ReportedDatabaseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ReportedDatabaseError {}

impl db::sqlx::error::DatabaseError for ReportedDatabaseError {
    fn message(&self) -> &str {
        &self.message
    }

    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some(self.code.as_str().into())
    }

    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> db::sqlx::error::ErrorKind {
        db::sqlx::error::ErrorKind::Other
    }
}

fn reported(code: &str, message: &str) -> laravel::Error {
    db::sqlx::Error::Database(Box::new(ReportedDatabaseError {
        code: code.to_owned(),
        message: message.to_owned(),
    }))
    .into()
}

/// Raise a real database error with the given SQLSTATE on PostgreSQL, or build the equivalent
/// `sqlx::Error::Database` on MySQL/MariaDB and SQLite. The savepoint keeps the test's own
/// transaction usable afterwards.
async fn raise(state: String, message: String) -> laravel::Result<()> {
    if !is_postgres() {
        let leaked_state: &'static str = Box::leak(state.into_boxed_str());
        let leaked_message: &'static str = Box::leak(message.into_boxed_str());

        return Err(reported(leaked_state, leaked_message));
    }

    db::transaction_with_attempts(1, async move |_tx| {
        let sql = format!("DO $do$ BEGIN RAISE EXCEPTION '{message}' USING ERRCODE = '{state}'; END $do$");
        db::default_connection()?
            .query(db::sqlx::AssertSqlSafe(sql))
            .unprepared()
            .await?;

        Ok(())
    })
    .await
}

/// What a scripted step does on each run: one mode per run, the last one repeating.
struct Script {
    workflow: Uuid,
    name: String,
    modes: Vec<String>,
    delay: Option<u64>,
}

impl Script {
    fn from(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            workflow: context.workflow_id,
            name: inputs.optional::<String>("name")?.unwrap_or_default(),
            modes: inputs
                .optional::<Vec<String>>("modes")?
                .unwrap_or_else(|| vec!["ok".to_owned()]),
            delay: inputs.optional::<u64>("delay")?,
        })
    }

    async fn act(&self) -> laravel::Result<Outcome> {
        let run = usize::try_from(probe::count(self.workflow, &format!("run:{}", self.name))).unwrap();
        probe::bump(self.workflow, &format!("run:{}", self.name));
        let mode = self.modes[run.min(self.modes.len() - 1)].clone();

        match mode.as_str() {
            "ok" => Ok(Outcome::Value(json!("done"))),
            "plain" => Err(laravel::Error::msg("plain failure")),
            "empty" => Err(laravel::Error::msg("")),
            "long" => Err(laravel::Error::msg("x".repeat(2500))),
            "transient" => Err(Transient.into()),
            "ignorable" => Err(Ignorable.into()),
            "both" => Err(Both.into()),
            "retry-later" => Err(policy::retry_later(42, "Waiting for the provider.")),
            "continue-later" => Err(policy::continue_later(7)),
            "fake-db-text" => Err(laravel::Error::msg("deadlock detected")),
            "sleep" => {
                tokio::time::sleep(Duration::from_secs(3)).await;

                Ok(Outcome::Value(json!("late")))
            }
            other => {
                if let Some(state) = other.strip_prefix("reported:") {
                    return Err(reported(state, "private row text"));
                }
                if let Some(state) = other.strip_prefix("sql:") {
                    raise(state.to_owned(), "private row text".to_owned()).await?;
                } else if let Some(message) = other.strip_prefix("sqlmsg:") {
                    raise("P0001".to_owned(), message.to_owned()).await?;
                }

                Ok(Outcome::Value(Value::Null))
            }
        }
    }

    fn retries(&self, error: &laravel::Error) -> bool {
        probe::bump(self.workflow, &format!("retries-asked:{}", self.name));

        error.is::<Transient>() || error.is::<Both>()
    }

    fn ignores(&self, error: &laravel::Error) -> bool {
        probe::bump(self.workflow, &format!("ignores-asked:{}", self.name));

        error.is::<Ignorable>() || error.is::<Both>()
    }

    fn failed(&self, failure: &Failure) {
        probe::log(
            self.workflow,
            "failure",
            json!({"name": self.name, "reason": failure.reason, "cause": failure.cause.as_str(), "timed_out": policy::timed_out(failure)}),
        );
    }
}

macro_rules! scripted {
    ($name:ident, $key:literal, $policy:expr, { $($extra:tt)* }) => {
        struct $name(Script);

        #[async_trait]
        impl Step for $name {
            const NAME: &'static str = $key;
            const POLICY: Option<StepPolicy> = $policy;
            $($extra)*

            fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
                Ok(Self(Script::from(inputs, context)?))
            }

            async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
                self.0.act().await
            }

            fn retries(&self, error: &laravel::Error) -> bool {
                self.0.retries(error)
            }

            fn retry_delay(&self, _error: &laravel::Error, _context: &Context) -> Option<u64> {
                self.0.delay
            }

            fn ignores(&mut self, error: &laravel::Error) -> bool {
                self.0.ignores(error)
            }

            async fn on_failure(&mut self, _context: &Context, failure: &Failure) -> laravel::Result<()> {
                self.0.failed(failure);

                Ok(())
            }
        }
    };
}

scripted!(Standard, "policy-standard", Some(StepPolicy::new()), {});
scripted!(Hooked, "policy-hooked", Some(StepPolicy::new()), {
    const HANDLES_FAILURE: bool = true;
});
scripted!(
    Doubling,
    "policy-doubling",
    Some(StepPolicy::new().attempts(4).max_backoff_seconds(25)),
    {}
);
scripted!(
    Lenient,
    "policy-lenient",
    Some(StepPolicy::new().failure_stops_workflow(false)),
    {}
);
scripted!(
    Strict,
    "policy-strict",
    Some(StepPolicy::new().fail_on_any_exception(true)),
    {}
);
scripted!(Single, "policy-single", Some(StepPolicy::new().attempts(1)), {});
scripted!(Zero, "policy-zero", Some(StepPolicy::new().attempts(0)), {});
scripted!(
    Timed,
    "policy-timed",
    Some(StepPolicy::new().timeout_seconds(1).fail_on_timeout(true)),
    {
        const HANDLES_FAILURE: bool = true;
    }
);
scripted!(Untimed, "policy-untimed", Some(StepPolicy::new().timeout_seconds(1)), {
});
scripted!(
    Fragile,
    "policy-fragile",
    Some(StepPolicy::new().rerun_after_lost_worker(false)),
    {}
);
scripted!(
    FragileHooked,
    "policy-fragile-hooked",
    Some(StepPolicy::new().rerun_after_lost_worker(false)),
    {
        const HANDLES_FAILURE: bool = true;
    }
);
scripted!(Long, "policy-long", Some(StepPolicy::new().timeout_seconds(3600)), {});
scripted!(Plain, "policy-none", None, {});
scripted!(ConstFragile, "policy-const-fragile", None, {
    const RERUNS_AFTER_LOST_WORKER: bool = false;
});
scripted!(
    ConstTimeout,
    "policy-const-timeout",
    Some(StepPolicy::new().fail_on_timeout(true)),
    {
        const FAILS_ON_TIMEOUT: Option<&'static str> = Some("Custom limit.");
    }
);
scripted!(
    ConstReruns,
    "policy-const-reruns",
    Some(StepPolicy::new().rerun_after_lost_worker(false)),
    {
        const RERUNS_AFTER_LOST_WORKER: bool = true;
    }
);

fn policied_provider() -> scarlett::ScarlettServiceProvider {
    provider()
        .step::<Standard>()
        .step::<Hooked>()
        .step::<FragileHooked>()
        .step::<Doubling>()
        .step::<Lenient>()
        .step::<Strict>()
        .step::<Single>()
        .step::<Zero>()
        .step::<Timed>()
        .step::<Untimed>()
        .step::<Fragile>()
        .step::<Long>()
        .step::<Plain>()
        .step::<ConstFragile>()
        .step::<ConstTimeout>()
        .step::<ConstReruns>()
}

fn policied() -> Scarlett {
    policied_provider().build()
}

/// The engine of an application that chose never to start lost work again where a step forbids it.
fn guarded() -> Scarlett {
    policied_provider().retry_policy(NeverRerunLostWork).build()
}

fn policied_app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(policied_provider());
        })
        .refresh_database()
        .create()
}

fn script<S: Step>(key: &str, modes: &[&str]) -> Node {
    Node::of::<S>(key).input("name", key).input("modes", json!(modes))
}

async fn begin<S: Step>(scarlett: &Scarlett, modes: &[&str]) -> laravel::Result<Uuid> {
    Ok(scarlett
        .start(Workflow::new(vec![script::<S>("a", modes), ok("b").stage(1)]))
        .await?
        .id)
}

async fn run_a(scarlett: &Scarlett, flow: Uuid) -> StepRecord {
    run_step(scarlett, flow, "a").await;

    step(flow, "a").await
}

fn runs(flow: Uuid) -> i64 {
    probe::count(flow, "run:a")
}

// ---------------------------------------------------------------------------------------------
// The settings themselves
// ---------------------------------------------------------------------------------------------

#[test]
fn the_default_policy_is_three_attempts_ten_seconds_apart_inside_five_minutes() {
    let policy = StepPolicy::new();

    assert_eq!(
        policy,
        StepPolicy {
            attempts: 3,
            timeout_seconds: 300,
            backoff_seconds: 10,
            max_backoff_seconds: 0,
            failure_stops_workflow: true,
            fail_on_timeout: false,
            fail_on_any_exception: false,
            rerun_after_lost_worker: true,
        }
    );
    assert_eq!(StepPolicy::default(), policy);
    assert_eq!(LEASE_MARGIN_SECONDS, 60);
    assert_eq!(TIMED_OUT_REASON, "The run took longer than its time limit.");
}

#[test]
fn each_setter_changes_only_its_own_setting() {
    let base = StepPolicy::new();

    assert_eq!(base.attempts(7), StepPolicy { attempts: 7, ..base });
    assert_eq!(
        base.timeout_seconds(900),
        StepPolicy {
            timeout_seconds: 900,
            ..base
        }
    );
    assert_eq!(
        base.backoff_seconds(4),
        StepPolicy {
            backoff_seconds: 4,
            ..base
        }
    );
    assert_eq!(
        base.max_backoff_seconds(80),
        StepPolicy {
            max_backoff_seconds: 80,
            ..base
        }
    );
    assert_eq!(
        base.failure_stops_workflow(false),
        StepPolicy {
            failure_stops_workflow: false,
            ..base
        }
    );
    assert_eq!(
        base.fail_on_timeout(true),
        StepPolicy {
            fail_on_timeout: true,
            ..base
        }
    );
    assert_eq!(
        base.fail_on_any_exception(true),
        StepPolicy {
            fail_on_any_exception: true,
            ..base
        }
    );
    assert_eq!(
        base.rerun_after_lost_worker(false),
        StepPolicy {
            rerun_after_lost_worker: false,
            ..base
        }
    );
}

#[test]
fn the_backoff_is_one_fixed_wait_unless_a_larger_cap_asks_for_doubling() {
    let schedule = |attempts: i64, base: i64, cap: i64| {
        StepPolicy::new()
            .attempts(attempts)
            .backoff_seconds(base)
            .max_backoff_seconds(cap)
            .backoff_schedule()
    };

    assert_eq!(schedule(3, 10, 0), vec![10]);
    assert_eq!(schedule(3, 10, 10), vec![10], "a cap equal to the wait changes nothing");
    assert_eq!(schedule(3, 10, 5), vec![10], "a cap below the wait is ignored");
    assert_eq!(schedule(3, 0, 0), vec![0]);
    assert_eq!(schedule(3, -5, 0), vec![0], "a negative wait counts as none");
    assert_eq!(schedule(3, -5, -9), vec![0]);

    assert_eq!(schedule(5, 10, 60), vec![10, 20, 40, 60]);
    assert_eq!(schedule(4, 10, 25), vec![10, 20, 25]);
    assert_eq!(schedule(3, 10, 11), vec![10, 11]);
    assert_eq!(schedule(2, 10, 60), vec![10]);
    assert_eq!(schedule(1, 10, 60), vec![10], "a single attempt still stores one wait");
    assert_eq!(schedule(0, 10, 60), vec![10]);
    assert_eq!(
        schedule(3, 0, 30),
        vec![1, 2],
        "doubling starts from one second when the wait is zero"
    );
}

#[test]
fn the_doubling_stops_growing_after_twenty_steps_and_never_overflows() {
    let schedule = StepPolicy::new()
        .attempts(25)
        .backoff_seconds(1)
        .max_backoff_seconds(i64::MAX)
        .backoff_schedule();

    assert_eq!(schedule.len(), 24);
    assert_eq!(schedule[0], 1);
    assert_eq!(schedule[10], 1_024);
    assert_eq!(schedule[20], 1_048_576);
    assert_eq!(schedule[21], 1_048_576);
    assert_eq!(schedule[23], 1_048_576);

    let huge = StepPolicy::new()
        .attempts(25)
        .backoff_seconds(i64::MAX / 2)
        .max_backoff_seconds(i64::MAX)
        .backoff_schedule();
    assert_eq!(huge[0], i64::MAX / 2);
    assert_eq!(huge[2], i64::MAX, "the wait saturates instead of wrapping");
}

#[test]
fn the_lease_outlives_the_time_limit_by_one_minute() {
    let options = StepPolicy::new().execution_options();

    assert_eq!(
        options,
        ExecutionOptions::new()
            .worker_timeout(300)
            .lease_seconds(360)
            .attempts(3)
            .backoff_seconds(vec![10])
    );
    assert_eq!(StepPolicy::new().exclusive_lease_seconds(), 360);
    assert_eq!(StepPolicy::new().timeout_seconds(3600).exclusive_lease_seconds(), 3660);

    let long = StepPolicy::new()
        .timeout_seconds(3600)
        .attempts(5)
        .max_backoff_seconds(60)
        .execution_options();
    assert_eq!(
        long,
        ExecutionOptions::new()
            .worker_timeout(3600)
            .lease_seconds(3660)
            .attempts(5)
            .backoff_seconds(vec![10, 20, 40, 60])
    );

    let other = StepPolicy::new().execution_options_with_timeout(45);
    assert_eq!(
        other,
        ExecutionOptions::new()
            .worker_timeout(45)
            .lease_seconds(105)
            .attempts(3)
            .backoff_seconds(vec![10])
    );
}

#[test]
fn a_policy_never_asks_for_fewer_than_one_attempt() {
    assert_eq!(StepPolicy::new().attempts(0).execution_options().attempts, Some(1));
    assert_eq!(StepPolicy::new().attempts(-4).execution_options().attempts, Some(1));
    assert_eq!(StepPolicy::new().attempts(1).execution_options().attempts, Some(1));
    assert_eq!(StepPolicy::new().attempts(9).execution_options().attempts, Some(9));
}

#[test]
fn the_wait_for_a_passing_error_doubles_from_fifteen_seconds_to_four_minutes() {
    let policy = StepPolicy::new();

    assert_eq!(
        (0..7)
            .map(|failures| policy.transient_delay(failures))
            .collect::<Vec<_>>(),
        vec![15, 30, 60, 120, 240, 240, 240]
    );
    assert_eq!(policy.transient_delay(-3), 15);
    assert_eq!(policy.transient_delay(1_000), 240);
}

#[test]
fn a_larger_cap_lets_the_wait_for_a_passing_error_grow_beyond_four_minutes() {
    let policy = StepPolicy::new().max_backoff_seconds(600);
    assert_eq!(
        (0..6)
            .map(|failures| policy.transient_delay(failures))
            .collect::<Vec<_>>(),
        vec![15, 60, 240, 600, 600, 600]
    );

    let at_the_cap = StepPolicy::new().max_backoff_seconds(240);
    assert_eq!(
        (0..6)
            .map(|failures| at_the_cap.transient_delay(failures))
            .collect::<Vec<_>>(),
        vec![15, 60, 240, 240, 240, 240]
    );

    let below = StepPolicy::new().max_backoff_seconds(20);
    assert_eq!(
        (0..4)
            .map(|failures| below.transient_delay(failures))
            .collect::<Vec<_>>(),
        vec![15, 30, 60, 120]
    );
}

#[test]
fn the_wait_after_a_passing_database_error_is_two_four_then_five_seconds() {
    assert_eq!(
        (0..6).map(policy::passing_database_delay).collect::<Vec<_>>(),
        vec![2, 4, 5, 5, 5, 5]
    );
    assert_eq!(policy::passing_database_delay(-1), 2);
    assert_eq!(policy::passing_database_delay(i64::MAX), 5);
}

#[test]
fn the_database_error_lists_are_the_ones_friday_uses() {
    assert_eq!(
        RETRYABLE_SQL_STATES,
        ["40001", "40P01", "08006", "08001", "08004", "57P01", "57P02", "57P03"]
    );
    assert_eq!(
        PERMANENT_SQL_STATES,
        ["23505", "23502", "23503", "42P01", "42703", "42601", "22003"]
    );
    assert_eq!(
        RETRYABLE_SQL_MESSAGES,
        [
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
        ]
    );
    assert!(
        RETRYABLE_SQL_STATES
            .iter()
            .all(|state| !PERMANENT_SQL_STATES.contains(state))
    );
}

#[test]
fn an_error_that_is_not_a_database_error_is_neither_passing_nor_permanent() {
    for text in ["deadlock detected", "too many connections", "SQLSTATE 40001", "23505"] {
        let error = laravel::Error::msg(text);

        assert!(!policy::is_passing_database_error(&error), "{text}");
        assert!(!policy::is_permanent_database_error(&error), "{text}");
    }
}

#[test]
fn a_reported_database_error_is_sorted_by_its_state() {
    for state in RETRYABLE_SQL_STATES {
        let error = reported(state, "private row text");

        assert!(policy::is_passing_database_error(&error), "{state}");
        assert!(!policy::is_permanent_database_error(&error), "{state}");
    }
    for state in PERMANENT_SQL_STATES {
        let error = reported(state, "private row text");

        assert!(!policy::is_passing_database_error(&error), "{state}");
        assert!(policy::is_permanent_database_error(&error), "{state}");
    }
    for state in ["22012", "P0001", "53300", "25P02", "", "4000", "400011"] {
        let error = reported(state, "private row text");

        assert!(!policy::is_passing_database_error(&error), "{state}");
        assert!(!policy::is_permanent_database_error(&error), "{state}");
    }
}

#[test]
fn a_reported_database_error_is_also_sorted_by_its_message() {
    for message in RETRYABLE_SQL_MESSAGES {
        for text in [
            message.to_owned(),
            message.to_uppercase(),
            format!("ERROR:  {message} at character 9"),
        ] {
            assert!(policy::is_passing_database_error(&reported("XX000", &text)), "{text}");
            assert!(
                !policy::is_permanent_database_error(&reported("XX000", &text)),
                "{text}"
            );
        }
    }

    assert!(!policy::is_passing_database_error(&reported(
        "XX000",
        "dead lock detected"
    )));
    assert!(
        policy::is_permanent_database_error(&reported("23505", "deadlock detected")),
        "a state on both sides is checked as passing first"
    );
    assert!(policy::is_passing_database_error(&reported(
        "23505",
        "deadlock detected"
    )));
}

#[test]
fn a_connection_that_broke_under_the_client_counts_as_passing() {
    let broken =
        |kind: std::io::ErrorKind| laravel::Error::from(db::sqlx::Error::Io(std::io::Error::new(kind, "socket")));

    for kind in [
        std::io::ErrorKind::UnexpectedEof,
        std::io::ErrorKind::ConnectionReset,
        std::io::ErrorKind::ConnectionAborted,
        std::io::ErrorKind::BrokenPipe,
        std::io::ErrorKind::NotConnected,
    ] {
        assert!(policy::is_passing_database_error(&broken(kind)), "{kind:?}");
        assert!(!policy::is_permanent_database_error(&broken(kind)), "{kind:?}");
    }

    assert!(!policy::is_passing_database_error(&broken(
        std::io::ErrorKind::PermissionDenied
    )));
    assert!(!policy::is_passing_database_error(&laravel::Error::from(
        db::sqlx::Error::RowNotFound
    )));
    assert!(!policy::is_permanent_database_error(&laravel::Error::from(
        db::sqlx::Error::RowNotFound
    )));
    assert!(
        policy::is_passing_database_error(&reported("08003", "connection does not exist")),
        "the framework's wider lost-connection list"
    );
}

#[test]
fn the_waiting_errors_carry_their_seconds_and_text() {
    let later = policy::retry_later(42, "Waiting for the provider.");
    assert_eq!(
        later.downcast_ref::<RetryLater>(),
        Some(&RetryLater {
            seconds: 42,
            reason: "Waiting for the provider.".to_owned()
        })
    );
    assert_eq!(later.to_string(), "Waiting for the provider.");

    let resumed = policy::continue_later(7);
    let throttled = resumed
        .downcast_ref::<Throttled>()
        .expect("continuing later is a throttle");
    assert_eq!(
        (throttled.seconds, throttled.message.as_str()),
        (7, "Continuing from saved progress.")
    );
    assert!(!resumed.is::<RetryLater>());
}

#[test]
fn a_failure_reason_is_the_message_cut_to_two_thousand_characters() {
    assert_eq!(
        policy::reason_of(&laravel::Error::msg("plain failure")),
        "plain failure"
    );
    assert_eq!(policy::reason_of(&laravel::Error::msg("")), "Error");
    assert_eq!(
        policy::reason_of(&laravel::Error::msg("x".repeat(2000)))
            .chars()
            .count(),
        2000
    );
    assert_eq!(
        policy::reason_of(&laravel::Error::msg("x".repeat(2001)))
            .chars()
            .count(),
        2000
    );
    assert_eq!(
        policy::reason_of(&laravel::Error::msg("é".repeat(2500))),
        "é".repeat(2000),
        "cut by characters, not bytes"
    );
}

#[test]
fn a_step_type_takes_its_timeout_and_lost_worker_rules_from_the_policy_or_its_own_constants() {
    let of = |step_type: StepType| (step_type.fails_on_timeout, step_type.reruns_after_lost_worker);

    assert_eq!(of(StepType::of::<Plain>()), (None, true));
    assert_eq!(of(StepType::of::<Standard>()), (None, true));
    assert_eq!(of(StepType::of::<Timed>()), (Some(TIMED_OUT_REASON), true));
    assert_eq!(of(StepType::of::<Untimed>()), (None, true));
    assert_eq!(of(StepType::of::<Fragile>()), (None, false));
    assert_eq!(of(StepType::of::<ConstFragile>()), (None, false));
    assert_eq!(
        of(StepType::of::<ConstTimeout>()),
        (Some("Custom limit."), true),
        "the step's own reason wins"
    );
    assert_eq!(
        of(StepType::of::<ConstReruns>()),
        (None, false),
        "either switch is enough to forbid a rerun"
    );
}

// ---------------------------------------------------------------------------------------------
// What the engine stores
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn stores_the_policy_as_the_steps_execution_settings(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();

    let flow = scarlett
        .start(Workflow::new(vec![
            script::<Standard>("standard", &["ok"]),
            script::<Doubling>("doubling", &["ok"]),
            script::<Long>("long", &["ok"]),
            script::<Zero>("zero", &["ok"]),
            script::<Plain>("plain", &["ok"]),
            script::<Standard>("overridden", &["ok"]).execution(ExecutionOptions::new().attempts(9)),
        ]))
        .await?;

    let stored = |record: StepRecord| {
        let options = record.execution_options(scarlett.config());

        (
            options.worker_timeout,
            options.lease_seconds,
            options.retry.attempts,
            options.retry.backoff_seconds,
        )
    };

    assert_eq!(stored(step(flow.id, "standard").await), (300, 360, 3, vec![10]));
    assert_eq!(stored(step(flow.id, "doubling").await), (300, 360, 4, vec![10, 20, 25]));
    assert_eq!(stored(step(flow.id, "long").await), (3600, 3660, 3, vec![10]));
    assert_eq!(stored(step(flow.id, "zero").await), (300, 360, 1, vec![10]));
    assert_eq!(
        stored(step(flow.id, "plain").await),
        (240, 300, 3, vec![5, 30, 120]),
        "no policy: the configured defaults"
    );
    assert_eq!(
        stored(step(flow.id, "overridden").await).2,
        9,
        "a node's own settings win over the policy"
    );

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Errors under a policy
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn an_error_the_step_does_not_know_fails_at_once(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["plain"]).await?;

    let failed = run_a(&scarlett, flow).await;

    assert_eq!(failed.state, StepState::Failed);
    assert_eq!(failed.failures, 0, "no attempt is spent on a decided failure");
    assert_eq!(failed.error.as_deref(), Some("plain failure"));
    assert_eq!(runs(flow), 1);
    assert_eq!(states_of(flow).await, states([("a", "failed"), ("b", "cancelled")]));
    assert_eq!(status_of(flow).await, "failed");
    assert_eq!(probe::count(flow, "retries-asked:a"), 1);
    assert_eq!(probe::count(flow, "ignores-asked:a"), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn without_a_policy_every_error_is_retried_until_the_budget_runs_out(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Plain>(&scarlett, &["plain"]).await?;

    let first = run_a(&scarlett, flow).await;
    assert_eq!(
        (first.state, first.failures, first.available_at),
        (StepState::Queued, 1, in_seconds(5))
    );
    assert_eq!(
        probe::count(flow, "retries-asked:a"),
        0,
        "the hooks belong to the policy"
    );
    assert_eq!(probe::count(flow, "ignores-asked:a"), 0);

    app.travel(5.seconds());
    let second = run_a(&scarlett, flow).await;
    assert_eq!(
        (second.state, second.failures, second.available_at),
        (StepState::Queued, 2, in_seconds(30))
    );

    app.travel(30.seconds());
    let third = run_a(&scarlett, flow).await;
    assert_eq!((third.state, third.failures), (StepState::Failed, 3));
    assert_eq!(runs(flow), 3);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn an_error_the_step_retries_waits_the_policys_backoff_and_spends_an_attempt(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["transient"]).await?;

    let first = run_a(&scarlett, flow).await;
    assert_eq!(
        (first.state, first.failures, first.available_at),
        (StepState::Queued, 1, in_seconds(10))
    );
    assert_eq!(first.error.as_deref(), Some("The provider is overloaded."));
    assert_eq!(
        probe::count(flow, "ignores-asked:a"),
        0,
        "ignoring is not considered while a retry is possible"
    );

    app.travel(10.seconds());
    let second = run_a(&scarlett, flow).await;
    assert_eq!(
        (second.state, second.failures, second.available_at),
        (StepState::Queued, 2, in_seconds(10))
    );

    app.travel(10.seconds());
    let third = run_a(&scarlett, flow).await;
    assert_eq!((third.state, third.failures), (StepState::Failed, 3));
    assert_eq!(third.error.as_deref(), Some("The provider is overloaded."));
    assert_eq!(runs(flow), 3);
    assert_eq!(states_of(flow).await, states([("a", "failed"), ("b", "cancelled")]));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_retried_error_that_stops_happening_lets_the_workflow_finish(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["transient", "transient", "ok"]).await?;

    run_a(&scarlett, flow).await;
    app.travel(10.seconds());
    run_a(&scarlett, flow).await;
    app.travel(10.seconds());
    let done = run_a(&scarlett, flow).await;

    assert_eq!(
        (done.state, done.failures, done.result),
        (StepState::Completed, 2, Some(json!("done")))
    );
    run_step(&scarlett, flow, "b").await;
    assert_eq!(status_of(flow).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_doubling_backoff_waits_ten_twenty_then_the_cap(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Doubling>(&scarlett, &["transient"]).await?;

    for (failures, wait) in [(1, 10), (2, 20), (3, 25)] {
        let waiting = run_a(&scarlett, flow).await;
        assert_eq!(
            (waiting.state, waiting.failures, waiting.available_at),
            (StepState::Queued, failures, in_seconds(wait))
        );
        app.travel(wait.seconds());
    }

    let failed = run_a(&scarlett, flow).await;
    assert_eq!((failed.state, failed.failures), (StepState::Failed, 4));
    assert_eq!(runs(flow), 4);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_can_name_its_own_wait_for_an_error_it_retries(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = scarlett
        .start(Workflow::new(vec![
            script::<Standard>("a", &["transient"]).input("delay", 90),
        ]))
        .await?
        .id;

    let waiting = run_a(&scarlett, flow).await;
    assert_eq!(
        (waiting.state, waiting.failures, waiting.available_at),
        (StepState::Queued, 1, in_seconds(90))
    );

    let immediate = scarlett
        .start(Workflow::new(vec![
            script::<Standard>("a", &["transient"]).input("delay", 0),
        ]))
        .await?
        .id;
    let ready = run_a(&scarlett, immediate).await;
    assert_eq!(
        (ready.state, ready.failures, ready.available_at),
        (StepState::Queued, 1, in_seconds(0))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_single_attempt_fails_on_the_first_retried_error(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    for flow in [
        begin::<Single>(&scarlett, &["transient"]).await?,
        begin::<Zero>(&scarlett, &["transient"]).await?,
    ] {
        let failed = run_a(&scarlett, flow).await;

        assert_eq!((failed.state, failed.failures), (StepState::Failed, 1));
        assert_eq!(runs(flow), 1);
    }

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Retry later and continue later
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn retry_later_waits_the_asked_seconds_and_spends_an_attempt(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["retry-later"]).await?;

    let first = run_a(&scarlett, flow).await;
    assert_eq!(
        (first.state, first.failures, first.available_at),
        (StepState::Queued, 1, in_seconds(42))
    );
    assert_eq!(first.error.as_deref(), Some("Waiting for the provider."));
    assert_eq!(
        probe::count(flow, "retries-asked:a"),
        0,
        "the step asked for the wait itself"
    );

    app.travel(42.seconds());
    let second = run_a(&scarlett, flow).await;
    assert_eq!(
        (second.state, second.failures, second.available_at),
        (StepState::Queued, 2, in_seconds(42))
    );

    app.travel(42.seconds());
    let third = run_a(&scarlett, flow).await;
    assert_eq!((third.state, third.failures), (StepState::Failed, 3));
    assert_eq!(third.error.as_deref(), Some("Waiting for the provider."));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn retry_later_works_without_a_policy_and_beats_fail_on_any_exception(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    for flow in [
        begin::<Plain>(&scarlett, &["retry-later"]).await?,
        begin::<Strict>(&scarlett, &["retry-later"]).await?,
    ] {
        let waiting = run_a(&scarlett, flow).await;

        assert_eq!(
            (waiting.state, waiting.failures, waiting.available_at),
            (StepState::Queued, 1, in_seconds(42))
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn continue_later_waits_without_spending_an_attempt_however_often_it_happens(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    for flow in [
        begin::<Standard>(&scarlett, &["continue-later"]).await?,
        begin::<Single>(&scarlett, &["continue-later"]).await?,
    ] {
        for round in 1..=5 {
            let waiting = run_a(&scarlett, flow).await;

            assert_eq!(
                (waiting.state, waiting.failures, waiting.available_at),
                (StepState::Queued, 0, in_seconds(7)),
                "round {round}"
            );
            app.travel(7.seconds());
        }
        assert_eq!(runs(flow), 5);
        assert_eq!(probe::count(flow, "retries-asked:a"), 0);
        assert_eq!(status_of(flow).await, "running");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_that_continues_later_finishes_on_the_run_that_has_nothing_left(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Single>(&scarlett, &["continue-later", "continue-later", "ok"]).await?;

    run_a(&scarlett, flow).await;
    app.travel(7.seconds());
    run_a(&scarlett, flow).await;
    app.travel(7.seconds());
    let done = run_a(&scarlett, flow).await;

    assert_eq!(
        (done.state, done.failures, done.result),
        (StepState::Completed, 0, Some(json!("done")))
    );

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Fail on any exception
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn fail_on_any_exception_fails_at_once_whatever_the_error(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    for (mode, reason) in [
        ("plain", "plain failure"),
        ("transient", "The provider is overloaded."),
        ("ignorable", "The optional extra could not be added."),
        ("both", "The provider dropped the optional extra."),
        ("sql:40001", "private row text"),
        ("sql:23505", "private row text"),
        ("empty", "Error"),
    ] {
        let flow = begin::<Strict>(&scarlett, &[mode]).await?;
        let failed = run_a(&scarlett, flow).await;

        assert_eq!((failed.state, failed.failures), (StepState::Failed, 0), "{mode}");
        if mode.starts_with("sql:") {
            assert!(
                failed.error.as_deref().is_some_and(|error| error.contains(reason)),
                "{mode}: {:?}",
                failed.error
            );
        } else {
            assert_eq!(failed.error.as_deref(), Some(reason), "{mode}");
        }
        assert_eq!(runs(flow), 1, "{mode}");
        assert_eq!(
            probe::count(flow, "retries-asked:a") + probe::count(flow, "ignores-asked:a"),
            0,
            "{mode}"
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Database errors
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn every_passing_database_state_is_retried_after_two_seconds(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    let modes = RETRYABLE_SQL_STATES
        .iter()
        .map(|state| format!("reported:{state}"))
        .chain(["sql:40001".to_owned(), "sql:40P01".to_owned()]);
    for state in modes {
        let flow = begin::<Standard>(&scarlett, &[&state]).await?;
        let waiting = run_a(&scarlett, flow).await;

        assert_eq!(
            (waiting.state, waiting.failures, waiting.available_at),
            (StepState::Queued, 1, in_seconds(2)),
            "{state}"
        );
        assert!(
            waiting
                .error
                .as_deref()
                .is_some_and(|error| error.contains("private row text")),
            "{:?}",
            waiting.error
        );
        assert_eq!(
            probe::count(flow, "retries-asked:a"),
            0,
            "{state}: decided before the step is asked"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_passing_database_error_waits_two_then_four_seconds_and_fails_with_the_budget(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["sql:40P01"]).await?;

    let first = run_a(&scarlett, flow).await;
    assert_eq!((first.failures, first.available_at), (1, in_seconds(2)));
    app.travel(2.seconds());

    let second = run_a(&scarlett, flow).await;
    assert_eq!((second.failures, second.available_at), (2, in_seconds(4)));
    app.travel(4.seconds());

    let third = run_a(&scarlett, flow).await;
    assert_eq!((third.state, third.failures), (StepState::Failed, 3));
    assert!(
        third
            .error
            .as_deref()
            .is_some_and(|error| error.contains("private row text")),
        "{:?}",
        third.error
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn every_passing_database_message_is_retried_whatever_its_state_or_letter_case(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    for (index, message) in RETRYABLE_SQL_MESSAGES.iter().enumerate() {
        let message = if index % 2 == 0 {
            message.to_uppercase()
        } else {
            format!("ERROR: {message} (while saving)")
        };
        let flow = begin::<Standard>(&scarlett, &[&format!("sqlmsg:{message}")]).await?;
        let waiting = run_a(&scarlett, flow).await;

        assert_eq!(
            (waiting.state, waiting.failures, waiting.available_at),
            (StepState::Queued, 1, in_seconds(2)),
            "{message}"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_same_words_in_an_error_that_is_not_a_database_error_change_nothing(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["fake-db-text"]).await?;

    let failed = run_a(&scarlett, flow).await;

    assert_eq!((failed.state, failed.failures), (StepState::Failed, 0));
    assert_eq!(failed.error.as_deref(), Some("deadlock detected"));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn every_permanent_database_state_fails_at_once(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();

    for state in PERMANENT_SQL_STATES {
        let flow = begin::<Standard>(&scarlett, &[&format!("sql:{state}")]).await?;
        let failed = run_a(&scarlett, flow).await;

        assert_eq!((failed.state, failed.failures), (StepState::Failed, 0), "{state}");
        assert!(
            failed
                .error
                .as_deref()
                .is_some_and(|error| error.contains("private row text")),
            "{state}: {:?}",
            failed.error
        );
        assert_eq!(runs(flow), 1, "{state}");
        assert_eq!(
            probe::count(flow, "retries-asked:a"),
            0,
            "{state}: decided before the step is asked"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_database_state_on_neither_list_is_left_to_the_steps_own_rules(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();

    for state in ["22012", "P0001", "53300", "25P02"] {
        let flow = begin::<Standard>(&scarlett, &[&format!("sql:{state}")]).await?;
        let failed = run_a(&scarlett, flow).await;

        assert_eq!((failed.state, failed.failures), (StepState::Failed, 0), "{state}");
        assert_eq!(probe::count(flow, "retries-asked:a"), 1, "{state}");
        assert_eq!(probe::count(flow, "ignores-asked:a"), 1, "{state}");
    }

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Ignored errors, and a failure that does not stop the workflow
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn an_error_the_step_ignores_completes_it_with_no_result(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["ignorable"]).await?;

    let done = run_a(&scarlett, flow).await;

    assert_eq!(
        (done.state, done.failures, done.has_result),
        (StepState::Completed, 0, true)
    );
    assert_eq!(scarlett::work::result(&done), Some(Value::Null));
    assert_eq!(states_of(flow).await, states([("a", "completed"), ("b", "queued")]));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_that_must_not_stop_the_workflow_retries_first_and_ignores_the_last_attempt(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Lenient>(&scarlett, &["both"]).await?;

    let first = run_a(&scarlett, flow).await;
    assert_eq!(
        (first.state, first.failures, first.available_at),
        (StepState::Queued, 1, in_seconds(10))
    );
    app.travel(10.seconds());

    let second = run_a(&scarlett, flow).await;
    assert_eq!(
        (second.state, second.failures, second.available_at),
        (StepState::Queued, 2, in_seconds(10))
    );
    assert_eq!(
        probe::count(flow, "ignores-asked:a"),
        0,
        "not ignored while a retry is left"
    );
    app.travel(10.seconds());

    let last = run_a(&scarlett, flow).await;
    assert_eq!((last.state, last.failures), (StepState::Completed, 2));
    assert_eq!(probe::count(flow, "ignores-asked:a"), 1);
    assert_eq!(runs(flow), 3);

    run_step(&scarlett, flow, "b").await;
    assert_eq!(status_of(flow).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_same_error_under_a_stopping_policy_is_retried_to_the_end_and_fails(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();
    let flow = begin::<Standard>(&scarlett, &["both"]).await?;

    for _ in 0..2 {
        run_a(&scarlett, flow).await;
        app.travel(10.seconds());
    }
    let last = run_a(&scarlett, flow).await;

    assert_eq!((last.state, last.failures), (StepState::Failed, 3));
    assert_eq!(
        probe::count(flow, "ignores-asked:a"),
        0,
        "a retried error is never offered for ignoring"
    );
    assert_eq!(status_of(flow).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_lenient_step_still_fails_on_an_error_it_does_not_ignore(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    let flow = begin::<Lenient>(&scarlett, &["transient"]).await?;
    for _ in 0..2 {
        run_a(&scarlett, flow).await;
        app.travel(10.seconds());
    }
    let last = run_a(&scarlett, flow).await;
    assert_eq!(
        (last.state, last.failures),
        (StepState::Failed, 2),
        "the last attempt is decided, not retried"
    );
    assert_eq!(last.error.as_deref(), Some("The provider is overloaded."));
    assert_eq!(status_of(flow).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_lenient_step_does_not_let_a_database_error_decide_its_last_attempt(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = policied();

    let passing = begin::<Lenient>(&scarlett, &["sql:40001"]).await?;
    for wait in [2, 4] {
        let waiting = run_a(&scarlett, passing).await;
        assert_eq!(
            (waiting.state, waiting.available_at),
            (StepState::Queued, in_seconds(wait))
        );
        app.travel(wait.seconds());
    }
    let last = run_a(&scarlett, passing).await;
    assert_eq!((last.state, last.failures), (StepState::Failed, 2));
    assert_eq!(
        probe::count(passing, "ignores-asked:a"),
        1,
        "the last attempt is offered for ignoring instead of a retry"
    );

    let permanent = begin::<Lenient>(&scarlett, &["sql:23505"]).await?;
    let failed = run_a(&scarlett, permanent).await;
    assert_eq!((failed.state, failed.failures), (StepState::Failed, 0));
    assert_eq!(
        probe::count(permanent, "retries-asked:a"),
        1,
        "a lenient step is asked before a permanent error fails it"
    );

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The failure reason
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn the_failure_hook_gets_the_reason_cut_to_two_thousand_characters(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();

    let flow = begin::<Hooked>(&scarlett, &["long"]).await?;
    let failed = run_a(&scarlett, flow).await;
    assert_eq!(failed.error, Some("x".repeat(2000)));
    assert_eq!(
        status_of(flow).await,
        "running",
        "the workflow settles once its failure hook has run"
    );

    run_failure(&scarlett, flow, "a").await;
    assert_eq!(
        probe::entries(flow, "failure"),
        vec![json!({"name": "a", "reason": "x".repeat(2000), "cause": "decided", "timed_out": false})]
    );
    assert_eq!(status_of(flow).await, "failed");

    let empty = begin::<Standard>(&scarlett, &["empty"]).await?;
    assert_eq!(run_a(&scarlett, empty).await.error.as_deref(), Some("Error"));

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The time limit
// ---------------------------------------------------------------------------------------------

async fn deliver(app: &Application, scarlett: &Scarlett, flow: Uuid) -> StepRecord {
    let queued = step(flow, "a").await;
    let timeout = queued.execution_options(scarlett.config()).worker_timeout;

    app.job(ExecuteStep {
        step_id: queued.id,
        attempt: queued.attempt.unwrap(),
        timeout,
    })
    .await
    .assert_succeeded();

    step(flow, "a").await
}

#[laravel::test(app = policied_app)]
async fn a_step_that_fails_on_timeout_is_failed_the_moment_its_run_passes_the_limit(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();
    let flow = begin::<Timed>(&scarlett, &["sleep"]).await?;

    let failed = deliver(&app, &scarlett, flow).await;

    assert_eq!((failed.state, failed.failures), (StepState::Failed, 0));
    assert_eq!(failed.error.as_deref(), Some(TIMED_OUT_REASON));
    assert_eq!(failed.lease_until, None);
    assert_eq!(states_of(flow).await, states([("a", "failed"), ("b", "cancelled")]));

    run_failure(&scarlett, flow, "a").await;
    assert_eq!(
        probe::entries(flow, "failure"),
        vec![json!({"name": "a", "reason": TIMED_OUT_REASON, "cause": "decided", "timed_out": true})]
    );

    Ok(())
}

#[laravel::test(app = policied_app)]
async fn a_step_without_that_setting_keeps_its_lease_after_the_limit_and_is_left_to_recovery(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();
    let flow = begin::<Untimed>(&scarlett, &["sleep"]).await?;

    let cut_off = deliver(&app, &scarlett, flow).await;

    assert_eq!((cut_off.state, cut_off.failures), (StepState::Running, 0));
    assert!(cut_off.lease_until.is_some());
    assert_eq!(cut_off.error, None);
    assert_eq!(status_of(flow).await, "running");

    Ok(())
}

#[laravel::test(app = policied_app)]
async fn a_run_inside_its_limit_is_not_touched_by_the_timeout_rule(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = policied();
    let flow = begin::<Timed>(&scarlett, &["ok"]).await?;

    let done = deliver(&app, &scarlett, flow).await;

    assert_eq!((done.state, done.result), (StepState::Completed, Some(json!("done"))));
    assert!(probe::entries(flow, "failure").is_empty());

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// A lost worker
// ---------------------------------------------------------------------------------------------

async fn lose_worker(scarlett: &Scarlett, flow: Uuid) -> laravel::Result<StepRecord> {
    let queued = step(flow, "a").await;
    scarlett.claim(queued.id, queued.attempt.unwrap()).await?;
    expire_lease(queued.id).await;
    assert_eq!(scarlett.resume(Some(flow)).await?, 1);

    Ok(step(flow, "a").await)
}

#[laravel::test(app = crate::common::create)]
async fn a_step_that_must_not_rerun_fails_when_its_worker_is_lost(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = guarded();

    for flow in [
        begin::<Fragile>(&scarlett, &["ok"]).await?,
        begin::<ConstFragile>(&scarlett, &["ok"]).await?,
    ] {
        let lost = lose_worker(&scarlett, flow).await?;

        assert_eq!((lost.state, lost.failures), (StepState::Failed, 1));
        assert_eq!(lost.error.as_deref(), Some("Execution lease expired."));
        assert_eq!(lost.lease_until, None);
        assert_eq!(runs(flow), 0, "the work is not started a second time");
        assert_eq!(states_of(flow).await, states([("a", "failed"), ("b", "cancelled")]));
        assert_eq!(status_of(flow).await, "failed");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn its_failure_hook_learns_that_the_worker_was_lost(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = guarded();
    let flow = begin::<FragileHooked>(&scarlett, &["ok"]).await?;

    lose_worker(&scarlett, flow).await?;
    run_failure(&scarlett, flow, "a").await;

    assert_eq!(
        probe::entries(flow, "failure"),
        vec![json!({"name": "a", "reason": "Execution lease expired.", "cause": "attempt_lost", "timed_out": false})]
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn any_other_step_is_started_again_after_a_lost_worker(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = guarded();

    for (flow, wait) in [
        (begin::<Standard>(&scarlett, &["ok"]).await?, 10),
        (begin::<Plain>(&scarlett, &["ok"]).await?, 5),
    ] {
        let before = step(flow, "a").await.attempt;
        let lost = lose_worker(&scarlett, flow).await?;

        assert_eq!(
            (lost.state, lost.failures, lost.available_at),
            (StepState::Queued, 1, in_seconds(wait))
        );
        assert_ne!(lost.attempt, before);

        app.travel(wait.seconds());
        assert_eq!(run_a(&scarlett, flow).await.state, StepState::Completed);
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_that_must_not_rerun_still_retries_its_ordinary_errors(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = guarded();
    let flow = begin::<Fragile>(&scarlett, &["transient", "ok"]).await?;

    let waiting = run_a(&scarlett, flow).await;
    assert_eq!(
        (waiting.state, waiting.failures, waiting.available_at),
        (StepState::Queued, 1, in_seconds(10))
    );

    app.travel(10.seconds());
    assert_eq!(run_a(&scarlett, flow).await.state, StepState::Completed);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_rule_applies_only_once_the_application_chooses_it(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    // The provider's default is the plain budget policy, as in PHP Scarlett.
    for scarlett in [policied(), policied_provider().retry_policy(BudgetRetryPolicy).build()] {
        for (flow, wait) in [
            (begin::<Fragile>(&scarlett, &["ok"]).await?, 10),
            (begin::<ConstFragile>(&scarlett, &["ok"]).await?, 5),
        ] {
            let lost = lose_worker(&scarlett, flow).await?;

            assert_eq!(
                (lost.state, lost.failures, lost.available_at),
                (StepState::Queued, 1, in_seconds(wait))
            );
        }
    }

    Ok(())
}
