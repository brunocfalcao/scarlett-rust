//! Port of tests/Feature/ResultPersistenceTest.php. Results are JSON values here, so the PHP cases
//! about unstorable PHP objects and payload mappers have no counterpart (see PARITY.md).

use laravel::db::{self, Driver};
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{
    Context, Decision, HistoryRecord, Inputs, Node, Outcome, Scarlett, Step, StepRecord, StepState, Workflow,
    async_trait,
};
use serde_json::{Value, json};

use crate::common::*;

const PRIVATE: &str = "Private words a person wrote.";

/// A real database error whose text quotes `secret`. The savepoint keeps the refused statement
/// from ending the surrounding test transaction.
async fn database_error(secret: &'static str) -> laravel::Error {
    let table = format!("scarlett_missing_{}", secret.replace('-', "_"));
    db::transaction(async move |_tx| {
        db::default_connection()?
            .query(db::sqlx::AssertSqlSafe(format!("SELECT 1 FROM {table}")))
            .unprepared()
            .await?;

        Ok(())
    })
    .await
    .unwrap_err()
}

/// Hits a database error in its exception handler or in its verification.
struct DatabaseCrash(String);

#[async_trait]
impl Step for DatabaseCrash {
    const NAME: &'static str = "database-crash";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(inputs.get("mode")?))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        if self.0 == "handler" {
            return Err(laravel::Error::msg("trigger-handler"));
        }

        Ok(Outcome::Value(json!("ok")))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Err(database_error("secret-handler-binding").await)
    }

    async fn verify(&mut self, _context: &Context, _result: &Value) -> laravel::Result<bool> {
        Err(database_error("secret-verify-binding").await)
    }
}

/// Passes verification only the second time and records the result each verification was given.
struct VerifiedTwice;

#[async_trait]
impl Step for VerifiedTwice {
    const NAME: &'static str = "verified-twice";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "twice-actions");

        Ok(Outcome::Value(
            json!({ "at": "2026-12-06T00:00:00Z", "amount": 42, "nested": [1, null, "x"] }),
        ))
    }

    async fn verify(&mut self, context: &Context, result: &Value) -> laravel::Result<bool> {
        probe::log(context.workflow_id, "verified", result.clone());

        Ok(probe::entries(context.workflow_id, "verified").len() > 1)
    }
}

/// Withdraws its own workflow while its action runs.
struct Revoking;

#[async_trait]
impl Step for Revoking {
    const NAME: &'static str = "revoking";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        context.scarlett().cancel_workflow(context.workflow_id).await?;

        Ok(Outcome::Value(json!(42)))
    }

    async fn verify(&mut self, context: &Context, _result: &Value) -> laravel::Result<bool> {
        probe::bump(context.workflow_id, "revoking-verifications");

        Ok(true)
    }
}

/// Deletes its whole workflow when its exception handler runs.
struct Vanishing;

#[async_trait]
impl Step for Vanishing {
    const NAME: &'static str = "vanishing";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(json!("saved")))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        probe::bump(context.workflow_id, "vanished");
        context.scarlett().delete(context.workflow_id, true).await?;

        Ok(Decision::retry())
    }
}

/// Saves its own result before returning it, so the engine's save finds the result already stored.
struct SavedAhead;

#[async_trait]
impl Step for SavedAhead {
    const NAME: &'static str = "saved-ahead";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "action:write");
        assert!(
            scarlett()
                .save_action(context.step_id, context.attempt, json!("saved value"))
                .await?
        );

        Ok(Outcome::Value(json!("saved value")))
    }
}

/// Answer the next `times` saves on step `key` whose result is already stored with the given
/// SQLSTATE: the database holds the result while the caller is told the save failed.
async fn report_stored_result_as_lost(trigger: &str, key: &str, times: i64, sqlstate: &str) {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => {
            ddl(format!(
                "CREATE SEQUENCE {trigger}_seq; \
                 CREATE OR REPLACE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN \
                 IF NEW.key = '{key}' AND OLD.action_completed AND NEW.state = OLD.state \
                 AND nextval('{trigger}_seq') <= {times} THEN \
                 RAISE EXCEPTION 'connection dropped' USING ERRCODE = '{sqlstate}'; END IF; RETURN NEW; END $fn$; \
                 CREATE TRIGGER {trigger} BEFORE UPDATE ON scarlett_steps FOR EACH ROW EXECUTE FUNCTION {trigger}();"
            ))
            .await;
        }
        Driver::MySql | Driver::MariaDb => {
            db::default_connection()
                .unwrap()
                .query(db::sqlx::AssertSqlSafe(format!("SET @_scarlett_trig_{trigger} = 0")))
                .unprepared()
                .await
                .unwrap();
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE UPDATE ON scarlett_steps FOR EACH ROW \
                 BEGIN IF NEW.`key` = '{key}' AND OLD.action_completed = 1 AND NEW.state = OLD.state THEN \
                 SET @_scarlett_trig_{trigger} = IFNULL(@_scarlett_trig_{trigger}, 0) + 1; \
                 IF @_scarlett_trig_{trigger} <= {times} THEN \
                 SIGNAL SQLSTATE '{sqlstate}' SET MESSAGE_TEXT = 'connection dropped'; END IF; END IF; END"
            ))
            .await;
        }
        Driver::Sqlite => {
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE UPDATE ON scarlett_steps \
                 WHEN NEW.\"key\" = '{key}' AND OLD.action_completed = 1 AND NEW.state = OLD.state \
                 BEGIN SELECT RAISE(ABORT, 'deadlock detected: connection dropped'); END"
            ))
            .await;
        }
    }
}

fn local(change: impl FnOnce(&mut scarlett::ScarlettConfig)) -> Scarlett {
    provider()
        .step::<SavedAhead>()
        .step::<DatabaseCrash>()
        .step::<VerifiedTwice>()
        .step::<Revoking>()
        .step::<Vanishing>()
        .configure(change)
        .build()
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn fails_a_result_write_error_without_classifying_it_as_an_action_failure(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("write").input("value", PRIVATE),
            ok("untouched"),
        ]))
        .await?;
    let id = flow.id;
    assert_eq!(step(id, "write").await.error, None);
    block_result_save("refuse_result_write", "write", 1_000, "23514", PRIVATE).await;

    run_step(&scarlett, id, "write").await;
    drop_trigger("refuse_result_write", "scarlett_steps").await;

    assert_eq!(
        states_of(id).await,
        states([("untouched", "queued"), ("write", "failed")])
    );
    assert_eq!(probe::counts(id, "action:"), [("write".to_owned(), 1)].into());

    let write = step(id, "write").await;
    let expected_state = expected_trigger_sqlstate("23514");
    assert_eq!(
        write.error.as_deref(),
        Some(format!("Database error [SQLSTATE {expected_state}] (details in the application log)").as_str())
    );
    assert_eq!(write.failures, 0);
    assert!(!write.has_result);
    assert!(!write.action_completed);
    let history = HistoryRecord::for_step(write.id).await?;
    assert_eq!(history.last().unwrap().to_state, "failed");
    assert!(
        history
            .iter()
            .all(|entry| { !entry.reason.as_deref().unwrap_or_default().contains("Private words") })
    );
    let _ = scarlett.delete(id, true).await;

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn retries_a_result_save_that_hits_a_passing_database_error_under_the_steps_own_rules(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.transaction_attempts = 1);

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("write")
                .input("value", PRIVATE)
                .execution(options().attempts(2).backoff_seconds(vec![3])),
        ]))
        .await?;
    let id = flow.id;
    assert!(!step(id, "write").await.action_completed);
    block_result_save("refuse_result_once", "write", 1, "40001", PRIVATE).await;

    run_step(&scarlett, id, "write").await;
    drop_trigger("refuse_result_once", "scarlett_steps").await;

    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Queued);
    assert_eq!(write.failures, 1);
    assert!(!write.action_completed);
    let expected_state = expected_trigger_sqlstate("40001");
    assert_eq!(
        write.error.as_deref(),
        Some(format!("Database error [SQLSTATE {expected_state}] (details in the application log)").as_str())
    );

    app.travel_to(write.available_at.unwrap());
    run_step(&scarlett, id, "write").await;

    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Completed);
    assert_eq!(write.result, Some(json!(PRIVATE)));
    assert_eq!(probe::counts(id, "action:"), [("write".to_owned(), 2)].into());
    let _ = scarlett.delete(id, true).await;

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn the_engine_absorbs_a_passing_database_error_within_its_transaction_attempts(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.transaction_attempts = 3);

    let flow = scarlett
        .start(Workflow::new(vec![ok("write").input("value", "kept")]))
        .await?;
    let id = flow.id;
    if !is_postgres() {
        run_step(&scarlett, id, "write").await;
        assert_eq!(step(id, "write").await.state, StepState::Completed);
        let _ = scarlett.delete(id, true).await;
        return Ok(());
    }
    block_result_save("refuse_result_twice", "write", 2, "40P01", "kept").await;

    run_step(&scarlett, id, "write").await;
    drop_trigger("refuse_result_twice", "scarlett_steps").await;

    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Completed);
    assert_eq!(write.failures, 0);
    assert_eq!(write.error, None);
    assert_eq!(write.result, Some(json!("kept")));
    assert_eq!(probe::count(id, "action:write"), 1);
    let _ = scarlett.delete(id, true).await;

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn verifies_a_result_whose_save_committed_before_its_connection_dropped(app: Application) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|config| config.transaction_attempts = 1);

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<SavedAhead>("write").execution(options().attempts(2).backoff_seconds(vec![3])),
        ]))
        .await?;
    let id = flow.id;
    assert!(!step(id, "write").await.action_completed);
    report_stored_result_as_lost("report_result_lost", "write", 1, "40001").await;

    run_step(&scarlett, id, "write").await;
    drop_trigger("report_result_lost", "scarlett_steps").await;

    if !is_sqlite() {
        assert_eq!(
            trigger_calls("report_result_lost").await,
            1,
            "the engine's own save was refused"
        );
    }
    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Completed);
    assert_eq!(write.failures, 0);
    assert_eq!(write.error, None);
    assert_eq!(write.result, Some(json!("saved value")));
    assert_eq!(probe::count(id, "action:write"), 1);
    let _ = scarlett.delete(id, true).await;

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn verifies_the_same_restored_result_on_first_execution_and_on_retries(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    let flow = scarlett
        .start(Workflow::new(vec![
            scarlett::Node::of::<VerifiedTwice>("date")
                .execution(options().verification_attempts(2).verification_backoff_seconds(vec![5])),
        ]))
        .await?;
    let id = flow.id;

    run_step(&scarlett, id, "date").await;
    assert_eq!(states_of(id).await, states([("date", "queued")]));

    app.travel(5.seconds());
    run_step(&scarlett, id, "date").await;

    let expected = json!({ "at": "2026-12-06T00:00:00Z", "amount": 42, "nested": [1, null, "x"] });
    assert_eq!(states_of(id).await, states([("date", "completed")]));
    assert_eq!(probe::count(id, "twice-actions"), 1);
    assert_eq!(probe::entries(id, "verified"), vec![expected.clone(), expected]);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn does_not_verify_or_keep_a_result_after_ownership_is_revoked_during_the_action(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    let flow = scarlett
        .start(Workflow::new(vec![scarlett::Node::of::<Revoking>("owned")]))
        .await?;

    run_step(&scarlett, flow.id, "owned").await;

    let owned = step(flow.id, "owned").await;
    assert_eq!(status_of(flow.id).await, "cancelled");
    assert_eq!(owned.state, StepState::Cancelled);
    assert!(!owned.has_result);
    assert_eq!(probe::count(flow.id, "revoking-verifications"), 0);

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn exits_cleanly_when_a_step_is_deleted_while_a_passing_database_error_is_handled(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|config| config.transaction_attempts = 1);

    let flow = scarlett
        .start(Workflow::new(vec![scarlett::Node::of::<Vanishing>("vanish")]))
        .await?;
    let vanish = step(flow.id, "vanish").await;
    block_result_save("refuse_result_vanish", "vanish", 1, "40001", "saved").await;

    scarlett.run_step(vanish.id, vanish.attempt.unwrap()).await?;
    drop_trigger("refuse_result_vanish", "scarlett_steps").await;

    assert_eq!(probe::count(flow.id, "vanished"), 1);
    assert!(StepRecord::for_workflow(flow.id).await?.is_empty());
    assert!(scarlett::WorkflowRecord::find(flow.id).await?.is_none());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_database_error_text_out_of_step_records_when_the_handler_crashes_or_verification_hits_a_database_error(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|_| {});

    let flow = scarlett
        .start(Workflow::new(vec![
            scarlett::Node::of::<DatabaseCrash>("crash").input("mode", "handler"),
            scarlett::Node::of::<DatabaseCrash>("verify-db")
                .input("mode", "verify")
                .execution(options().verification_attempts(1).verification_backoff_seconds(vec![0])),
        ]))
        .await?;
    let id = flow.id;

    let ((), messages) = with_captured_logs(async {
        run_step(&scarlett, id, "crash").await;
        run_step(&scarlett, id, "verify-db").await;
    })
    .await;

    let expected_error = match db::default_connection()?.driver() {
        Driver::Postgres => "Database error [SQLSTATE 42P01] (details in the application log)",
        Driver::MySql | Driver::MariaDb => "Database error [SQLSTATE 42S02] (details in the application log)",
        Driver::Sqlite => "Database error [SQLSTATE 1] (details in the application log)",
    };

    for key in ["crash", "verify-db"] {
        let failed = step(id, key).await;
        assert_eq!(failed.state, StepState::Failed, "{key}");
        assert_eq!(failed.error.as_deref(), Some(expected_error), "{key}");
        for entry in HistoryRecord::for_step(failed.id).await? {
            assert!(!entry.reason.unwrap_or_default().contains("secret_"), "{key}");
        }
    }
    let captured = messages.join("\n");
    assert!(captured.contains("secret_handler_binding"), "{captured}");
    assert!(captured.contains("secret_verify_binding"), "{captured}");
    assert!(
        database_error("secret-probe")
            .await
            .to_string()
            .contains("secret_probe")
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn redacts_wrapped_database_errors_and_logs_the_full_cause(_app: Application) -> laravel::Result<()> {
    let raw = database_error("secret-wrapped-value").await;
    let wrapped = raw.context("outer wrapper around database failure");

    let (described, messages) = with_captured_logs(async { scarlett::describe(&wrapped) }).await;
    assert!(
        described.starts_with("Database error [SQLSTATE ") && described.ends_with("(details in the application log)"),
        "{described}"
    );
    assert!(!described.contains("secret_wrapped_value"), "{described}");
    assert!(!described.contains("outer wrapper"), "{described}");

    let captured = messages.join("\n");
    assert!(captured.contains("Scarlett database error"), "{captured}");

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn retries_result_save_on_broader_passing_database_errors_like_lock_timeout(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.transaction_attempts = 1);

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("write")
                .input("value", PRIVATE)
                .execution(options().attempts(2).backoff_seconds(vec![0])),
        ]))
        .await?;
    let id = flow.id;

    // SQLSTATE 55P03 (lock_not_available) with a lock-timeout message was previously treated as
    // terminal by runner::persist because it only checked 40001/40P01; unified classification
    // routes it through on_exception so the step retries cleanly.
    block_result_save(
        "refuse_result_lock_timeout",
        "write",
        1,
        "55P03",
        &format!("canceling statement due to lock timeout: {PRIVATE}"),
    )
    .await;
    run_step(&scarlett, id, "write").await;
    drop_trigger("refuse_result_lock_timeout", "scarlett_steps").await;

    let retrying = step(id, "write").await;
    assert_eq!(retrying.state, StepState::Queued);
    assert_eq!(retrying.failures, 1);
    assert!(!retrying.has_result);
    assert!(!retrying.error.as_deref().unwrap_or_default().contains(PRIVATE));

    run_step(&scarlett, id, "write").await;
    assert_eq!(status_of(id).await, "completed");
    assert_eq!(step(id, "write").await.result, Some(json!(PRIVATE)));
    let _ = scarlett.delete(id, true).await;

    Ok(())
}
