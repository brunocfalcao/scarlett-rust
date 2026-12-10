//! Regressions for engine hardening, safety invariants, batching efficiency, and multi-database parity.

use std::borrow::Cow;
use std::fmt;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use laravel::db;
use laravel::db::sqlx::error::{DatabaseError, ErrorKind};
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{
    Context, Decision, ExecuteFailure, Failure, FailureCause, FailureStatus, Inputs, InvalidArgument, MAX_JSON_DEPTH,
    Node, Outcome, ScarlettServiceProvider, Step, StepLock, StepRecord, StepState, Subject, WhenBusy, Workflow,
    WorkflowRecord, async_trait, exclusively, policy,
};
use serde_json::json;

use crate::common::*;

struct PanickingBuild;

#[async_trait]
impl Step for PanickingBuild {
    const NAME: &'static str = "panicking-build";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        panic!("broken constructor invariant");
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::none())
    }
}

struct DuplicateFirst;

#[async_trait]
impl Step for DuplicateFirst {
    const NAME: &'static str = "shared-step-name";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::value("first"))
    }
}

struct DuplicateSecond;

#[async_trait]
impl Step for DuplicateSecond {
    const NAME: &'static str = "shared-step-name";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::value("second"))
    }
}

#[derive(Debug)]
struct FakeDbError {
    code: Option<&'static str>,
    message: &'static str,
    kind: &'static str,
}

impl fmt::Display for FakeDbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for FakeDbError {}

impl DatabaseError for FakeDbError {
    fn message(&self) -> &str {
        self.message
    }

    fn code(&self) -> Option<Cow<'_, str>> {
        self.code.map(Cow::Borrowed)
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

    fn kind(&self) -> ErrorKind {
        match self.kind {
            "unique" => ErrorKind::UniqueViolation,
            "fk" => ErrorKind::ForeignKeyViolation,
            "not_null" => ErrorKind::NotNullViolation,
            "check" => ErrorKind::CheckViolation,
            _ => ErrorKind::Other,
        }
    }
}

fn db_err(code: Option<&'static str>, message: &'static str, kind: &'static str) -> laravel::Error {
    laravel::db::sqlx::Error::Database(Box::new(FakeDbError { code, message, kind })).into()
}

#[laravel::test(app = crate::common::create)]
async fn fails_fast_when_step_build_panics_instead_of_spending_retries(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = provider().step::<PanickingBuild>().build();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<PanickingBuild>("broken").execution(options().attempts(4).backoff_seconds(vec![0])),
        ]))
        .await?;

    run_step(&scarlett, flow.id, "broken").await;

    let broken = step(flow.id, "broken").await;
    assert_eq!(broken.state, StepState::Failed);
    assert_eq!(
        broken.failures, 0,
        "a panicking build must fail terminally without retrying"
    );
    assert_eq!(broken.error.as_deref(), Some("broken constructor invariant"));
    assert_eq!(status_of(flow.id).await, "failed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_duplicate_step_registration_for_different_types_with_same_name(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();

    // Registering two distinct Rust types under the same Step::NAME fails cleanly on validation.
    let conflicting = ScarlettServiceProvider::new()
        .step::<DuplicateFirst>()
        .step::<DuplicateSecond>()
        .build();
    let start_error = conflicting
        .start(Workflow::new(vec![Node::of::<DuplicateFirst>("a")]))
        .await
        .expect_err("duplicate step names must be refused");
    assert!(start_error.is::<InvalidArgument>());
    assert!(
        start_error
            .to_string()
            .contains("Duplicate Scarlett step registration for name `shared-step-name`"),
        "{start_error}"
    );
    let admission_error = conflicting
        .with_admission(async || Ok(()))
        .await
        .expect_err("with_admission must validate duplicate step names");
    assert!(admission_error.is::<InvalidArgument>());

    // Registering the exact same Rust type twice remains idempotent.
    let idempotent = ScarlettServiceProvider::new()
        .step::<DuplicateFirst>()
        .step::<DuplicateFirst>()
        .build();
    let flow = idempotent
        .start(Workflow::new(vec![Node::of::<DuplicateFirst>("a")]))
        .await?;
    run_step(&idempotent, flow.id, "a").await;
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_a_runtime_child_plan_with_a_non_completed_state(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("parent")])).await?;
    let parent = step(flow.id, "parent").await;
    let attempt = parent.attempt.unwrap();
    scarlett.claim(parent.id, attempt).await?;

    let mut invalid_decision = Decision::children(Outcome::children(vec![ok("child")]));
    invalid_decision.state = Some(StepState::Failed);

    let error = scarlett
        .decide(parent.id, attempt, invalid_decision)
        .await
        .expect_err("a runtime child handoff must require a successful completion state");
    assert!(error.is::<InvalidArgument>());
    assert_eq!(error.to_string(), "An acceptable result requires a successful state.");
    assert!(children_of(flow.id, "parent").await.is_empty());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn releases_the_exclusive_step_lock_when_work_panics(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let flow = scarlett.start(Workflow::new(vec![ok("locked")])).await?;
    let locked = step(flow.id, "locked").await;
    let context = scarlett.context(flow.id, locked.id, locked.attempt.unwrap(), 0, None);
    let lock_name = unique("panic-lock");

    let panicked = AssertUnwindSafe(exclusively(
        &context,
        &lock_name,
        300,
        WhenBusy::Return(json!("busy")),
        || async move {
            panic!("work crashed inside exclusive lock");
            #[allow(unreachable_code)]
            Ok(json!("never"))
        },
    ))
    .catch_unwind()
    .await;

    assert!(panicked.is_err(), "panic must propagate after releasing the lock");
    assert!(
        !StepLock::held(&lock_name).await?,
        "exclusive lock must be released even when work panics"
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn failure_recovery_skips_pending_hooks_and_publication_batch_loads_owner_steps(
    app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let log = QueryLog::install();

    let aware = |key: &str| Node::of::<FailureAware>(key).input("name", key);
    let flow = scarlett
        .start(Workflow::new(vec![
            aware("parent"),
            aware("child-a").parent("parent").input("mode", "fail"),
            aware("child-b").parent("parent").input("mode", "fail"),
            aware("child-c").parent("parent").input("mode", "fail"),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "parent").await;
    // Claim all three parallel children first so failing the first does not cancel its siblings.
    let mut attempts = Vec::new();
    for key in ["child-a", "child-b", "child-c"] {
        let child = step(id, key).await;
        let attempt = child.attempt.unwrap();
        assert!(scarlett.claim(child.id, attempt).await?.is_some());
        attempts.push((child.id, attempt));
    }
    for (step_id, attempt) in attempts {
        assert!(
            scarlett
                .decide(step_id, attempt, Decision::fail().reason("boom"))
                .await?
        );
    }
    assert_eq!(failure_of(id, "parent").await.unwrap().status, FailureStatus::Pending);

    // 1. Recovery scan selects only IDs of queued/running failures, never pending or full snapshots.
    log.start();
    assert!(!scarlett.stalled(Some(id)).await?);
    let scan_queries = log.stop();
    let failure_scans: Vec<&String> = scan_queries
        .iter()
        .filter(|sql| sql.contains("from scarlett_failures"))
        .collect();
    assert_eq!(failure_scans.len(), 1, "{failure_scans:?}");
    assert!(
        failure_scans[0].starts_with("select id from scarlett_failures"),
        "{}",
        failure_scans[0]
    );
    assert!(!failure_scans[0].contains("'pending'"), "{}", failure_scans[0]);
    assert!(!failure_scans[0].contains("select *"), "{}", failure_scans[0]);

    // 2. Failure publication batch-loads all owner steps in a single query rather than N+1.
    db::query!("UPDATE scarlett_failures SET sent_at = NULL WHERE workflow_id = {id} AND status = 'queued'")
        .update()
        .await?;
    log.start();
    scarlett.flush(id).await;
    let flush_queries = log.stop();
    let owner_loads: Vec<&String> = flush_queries
        .iter()
        .filter(|sql| sql.starts_with("select * from scarlett_steps"))
        .collect();
    // One step-delivery batch load (if any) plus one batched owner load for all 3 queued failure hooks.
    assert!(
        owner_loads
            .iter()
            .any(|sql| sql.starts_with("select * from scarlett_steps where id in (")),
        "{owner_loads:?}"
    );
    assert!(
        owner_loads.len() <= 2,
        "expected batched owner lookup, not N+1: {owner_loads:?}"
    );
    assert!(fake.pushed::<ExecuteFailure>().len() >= 3);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn preserves_exact_case_and_trailing_spaces_in_step_keys_and_subject_deletion(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    // Distinct keys differing only by case or trailing spaces must coexist cleanly on every driver.
    let flow = scarlett
        .start(Workflow::new(vec![
            ok("Alpha").input("value", "upper"),
            ok("alpha").input("value", "lower"),
            ok("alpha ").input("value", "trailing"),
        ]))
        .await?;
    drain(&scarlett, flow.id).await;
    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step(flow.id, "Alpha").await.result, Some(json!("upper")));
    assert_eq!(step(flow.id, "alpha").await.result, Some(json!("lower")));
    assert_eq!(step(flow.id, "alpha ").await.result, Some(json!("trailing")));

    // Subject deletion must not touch workflows whose subject differs only by case or trailing space.
    let subject_base = unique("case-subject");
    let lower_id = format!("{subject_base}-a");
    let upper_id = format!("{subject_base}-A");
    let padded_id = format!("{subject_base}-a ");

    let w_lower = scarlett
        .start(Workflow::new(vec![ok("x")]).for_subject("acct", &lower_id))
        .await?;
    let w_upper = scarlett
        .start(Workflow::new(vec![ok("x")]).for_subject("acct", &upper_id))
        .await?;
    let w_padded = scarlett
        .start(Workflow::new(vec![ok("x")]).for_subject("acct", &padded_id))
        .await?;

    let deleted = scarlett
        .delete_subject(Subject::new("acct", &lower_id)?, vec![], async |_| Ok(true))
        .await?;
    assert!(deleted);
    assert!(WorkflowRecord::find(w_lower.id).await?.is_none());
    assert!(WorkflowRecord::find(w_upper.id).await?.is_some());
    assert!(WorkflowRecord::find(w_padded.id).await?.is_some());

    // WorkflowRecord::for_subject must preserve exact case and trailing spaces on every engine.
    let upper_matches = WorkflowRecord::for_subject("acct", &upper_id).await?;
    assert_eq!(upper_matches.len(), 1);
    assert_eq!(upper_matches[0].id, w_upper.id);

    let padded_matches = WorkflowRecord::for_subject("acct", &padded_id).await?;
    assert_eq!(padded_matches.len(), 1);
    assert_eq!(padded_matches[0].id, w_padded.id);

    // StepLock owner release must also be exact (case-sensitive) across MySQL/MariaDB.
    let lock_name = format!("case-owner-lock-{}", laravel::str::uuid().simple());
    let acquired = StepLock::acquire(&lock_name, 60, "WorkerA").await?;
    assert!(acquired.is_some());
    assert!(!StepLock::release_held_by(&lock_name, "workera").await?);
    assert!(StepLock::acquire(&lock_name, 60, "WorkerB").await?.is_none());
    assert!(StepLock::release_held_by(&lock_name, "WorkerA").await?);

    Ok(())
}

#[test]
fn classifies_mysql_and_sqlite_passing_and_permanent_database_errors() {
    // Passing errors across PostgreSQL, MySQL/MariaDB, and SQLite (including wrapped errors).
    for (code, message) in [
        (Some("40001"), "serialization failure"),
        (Some("40P01"), "deadlock detected"),
        (Some("55P03"), "could not obtain lock on row"),
        (Some("57014"), "query canceled"),
        (Some("08003"), "connection does not exist"),
        (Some("57P03"), "the database system is starting up"),
        (Some("08S01"), "communication link failure"),
        (Some("1205"), "Lock wait timeout exceeded"),
        (Some("1213"), "Deadlock found when trying to get lock"),
        (Some("1020"), "Record has changed since last read"),
        (Some("4031"), "client disconnected"),
        (Some("5"), "database is locked"),
        (Some("517"), "database is locked"),
        (Some("6"), "database table is locked"),
    ] {
        let err = db_err(code, message, "other");
        assert!(policy::is_passing_database_error(&err), "{code:?} {message}");

        let wrapped = err.context("wrapped query context");
        assert!(policy::is_passing_database_error(&wrapped), "wrapped {code:?}");
    }

    // Wrapped lost-connection I/O sqlx errors must also classify as passing.
    let wrapped_io = laravel::Error::from(laravel::db::sqlx::Error::Io(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "peer closed connection",
    )))
    .context("wrapped lost connection");
    assert!(policy::is_passing_database_error(&wrapped_io));

    // 5-char numeric SQLSTATEs whose low byte happens to be 5 or 6 (e.g. 42501, 22021, 22022)
    // must NOT be misclassified as SQLite busy/locked codes.
    for code in ["42501", "22021", "22022", "1029", "1030"] {
        let err = db_err(Some(code), "permanent error", "other");
        assert!(
            !policy::is_passing_database_error(&err),
            "code {code} must not match SQLite busy/locked bitmask"
        );
    }

    // Permanent errors across all drivers via ErrorKind and dialect SQLSTATEs.
    for (code, kind) in [
        (Some("23505"), "unique"),
        (Some("23503"), "fk"),
        (Some("23502"), "not_null"),
        (Some("23514"), "check"),
        (Some("23000"), "unique"),
        (Some("42S02"), "other"),
        (Some("42S22"), "other"),
        (Some("42000"), "other"),
        (Some("1"), "other"),
    ] {
        let err = db_err(code, "constraint or schema error", kind);
        assert!(policy::is_permanent_database_error(&err), "{code:?} {kind}");

        let wrapped = err.context("wrapped permanent error");
        assert!(policy::is_permanent_database_error(&wrapped), "wrapped {code:?}");
    }

    // Verify FailureCause::InputResolution is still distinct and non-DB errors are untouched.
    let _ = FailureCause::InputResolution;
    let plain = laravel::Error::msg("database is locked");
    assert!(!policy::is_passing_database_error(&plain));
    assert!(!policy::is_permanent_database_error(&plain));
}

#[derive(Debug, thiserror::Error)]
#[error("outer wrapper context")]
struct WrappedSqlx(#[from] laravel::db::sqlx::Error);

#[tokio::test]
async fn describe_logs_full_wrapped_sqlx_error_cause_while_redacting_stored_text() {
    let raw = laravel::db::sqlx::Error::Database(Box::new(FakeDbError {
        code: Some("23505"),
        message: "duplicate key value violates unique constraint with secret_binding_xyz",
        kind: "unique",
    }));
    let wrapped: laravel::Error = WrappedSqlx(raw).into();

    let (described, logs) = with_captured_logs(async { scarlett::describe(&wrapped) }).await;

    assert_eq!(
        described,
        "Database error [SQLSTATE 23505] (details in the application log)"
    );
    assert!(!described.contains("secret_binding_xyz"));
    assert!(
        logs.iter().any(|line| line.contains("secret_binding_xyz")),
        "expected wrapped sqlx details in application log, got: {logs:?}"
    );
}

struct PanickingBuildWithFailureHook;

#[async_trait]
impl Step for PanickingBuildWithFailureHook {
    const NAME: &'static str = "panicking-build-with-failure-hook";
    const HANDLES_FAILURE: bool = true;

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        panic!("constructor panic during build");
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::none())
    }

    async fn on_failure_without_instance(context: &Context, failure: &Failure) -> laravel::Result<()> {
        probe::log(
            context.workflow_id,
            "without-instance",
            json!(failure.preparation_error.as_deref().unwrap_or("")),
        );
        Ok(())
    }
}

#[laravel::test(app = crate::common::create)]
async fn panicking_build_falls_back_to_on_failure_without_instance(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    let scarlett = ScarlettServiceProvider::new()
        .step::<PanickingBuildWithFailureHook>()
        .build();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<PanickingBuildWithFailureHook>("boom")]))
        .await?;

    run_step(&scarlett, flow.id, "boom").await;
    assert_eq!(step(flow.id, "boom").await.state, StepState::Failed);

    assert!(failure_of(flow.id, "boom").await.is_some(), "failure hook queued");
    run_failure(&scarlett, flow.id, "boom").await;

    let finished = failure_of(flow.id, "boom").await.unwrap();
    assert_eq!(finished.status, FailureStatus::Completed);
    let logged = probe::entries(flow.id, "without-instance");
    assert!(
        logged
            .iter()
            .filter_map(|value| value.as_str())
            .any(|message| message.contains("constructor panic during build")),
        "{logged:?}"
    );

    Ok(())
}

struct OverDeepChildrenParent;

#[async_trait]
impl Step for OverDeepChildrenParent {
    const NAME: &'static str = "over-deep-children-parent";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        let mut deep = json!("leaf");
        for _ in 0..=(MAX_JSON_DEPTH + 5) {
            deep = json!([deep]);
        }

        Ok(Outcome::children(vec![ok("child")]).result(deep).into())
    }
}

#[laravel::test(app = crate::common::create)]
async fn rejects_over_deep_runtime_child_parent_result_before_persisting(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();

    let scarlett = provider().step::<OverDeepChildrenParent>().build();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<OverDeepChildrenParent>("parent")]))
        .await?;

    run_step(&scarlett, flow.id, "parent").await;

    let parent = step(flow.id, "parent").await;
    assert_eq!(parent.state, StepState::Failed);
    assert!(parent.result.is_none());
    assert!(
        parent.error.as_deref().unwrap_or("").contains("nested too deeply"),
        "{:?}",
        parent.error
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn skips_redundant_build_argument_write_on_verification_retry(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.verification.backoff_seconds = vec![0]);
    let log = QueryLog::install();

    let flow = scarlett
        .start(Workflow::new(vec![controlled("v", "verify").execution(
            options().verification_attempts(2).verification_backoff_seconds(vec![0]),
        )]))
        .await?;
    let id = flow.id;

    // First attempt: runs action, saves result, fails verify -> requeues for verification retry.
    run_step(&scarlett, id, "v").await;
    assert!(step(id, "v").await.action_completed);

    // Second attempt (verification retry): must NOT issue an arguments update on scarlett_steps.
    log.start();
    run_step(&scarlett, id, "v").await;
    let statements = log.stop();
    assert!(
        statements.iter().all(|sql| !sql.contains("set arguments =")),
        "verification retry should skip redundant build argument snapshot: {statements:?}"
    );
    assert_eq!(step(id, "v").await.state, StepState::Failed);
    let _ = StepRecord::find(step(id, "v").await.id).await?;

    Ok(())
}
