//! Port of tests/Feature/ResultPersistenceTest.php. Results are JSON values here, so the PHP cases
//! about unstorable PHP objects and payload mappers have no counterpart (see PARITY.md).

use laravel::db;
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
    db::transaction(async move |_tx| {
        db::default_connection()?
            .query(db::sqlx::AssertSqlSafe(format!("SELECT CAST('{secret}' AS integer)")))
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

#[laravel::test(app = crate::common::create)]
async fn fails_a_result_write_error_without_classifying_it_as_an_action_failure(
    app: Application,
) -> laravel::Result<()> {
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

    assert_eq!(
        states_of(id).await,
        states([("untouched", "queued"), ("write", "failed")])
    );
    assert_eq!(probe::counts(id, "action:"), [("write".to_owned(), 1)].into());

    let write = step(id, "write").await;
    assert_eq!(
        write.error.as_deref(),
        Some("Database error [SQLSTATE 23514] (details in the application log)")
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

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn retries_a_result_save_that_hits_a_passing_database_error_under_the_steps_own_rules(
    app: Application,
) -> laravel::Result<()> {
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

    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Queued);
    assert_eq!(write.failures, 1);
    assert!(!write.action_completed);
    assert_eq!(
        write.error.as_deref(),
        Some("Database error [SQLSTATE 40001] (details in the application log)")
    );

    app.travel_to(write.available_at.unwrap());
    run_step(&scarlett, id, "write").await;

    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Completed);
    assert_eq!(write.result, Some(json!(PRIVATE)));
    assert_eq!(probe::counts(id, "action:"), [("write".to_owned(), 2)].into());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_engine_absorbs_a_passing_database_error_within_its_transaction_attempts(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine(|config| config.transaction_attempts = 3);

    let flow = scarlett
        .start(Workflow::new(vec![ok("write").input("value", "kept")]))
        .await?;
    let id = flow.id;
    block_result_save("refuse_result_twice", "write", 2, "40P01", "kept").await;

    run_step(&scarlett, id, "write").await;

    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Completed);
    assert_eq!(write.failures, 0);
    assert_eq!(write.error, None);
    assert_eq!(write.result, Some(json!("kept")));
    assert_eq!(probe::count(id, "action:write"), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn verifies_a_result_whose_save_committed_before_its_connection_dropped(app: Application) -> laravel::Result<()> {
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

    assert_eq!(
        trigger_calls("report_result_lost").await,
        1,
        "the engine's own save was refused"
    );
    let write = step(id, "write").await;
    assert_eq!(write.state, StepState::Completed);
    assert_eq!(write.failures, 0);
    assert_eq!(write.error, None);
    assert_eq!(write.result, Some(json!("saved value")));
    assert_eq!(probe::count(id, "action:write"), 1);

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

#[laravel::test(app = crate::common::create)]
async fn exits_cleanly_when_a_step_is_deleted_while_a_passing_database_error_is_handled(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local(|config| config.transaction_attempts = 1);

    let flow = scarlett
        .start(Workflow::new(vec![scarlett::Node::of::<Vanishing>("vanish")]))
        .await?;
    let vanish = step(flow.id, "vanish").await;
    block_result_save("refuse_result_vanish", "vanish", 1, "40001", "saved").await;

    scarlett.run_step(vanish.id, vanish.attempt.unwrap()).await?;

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

    run_step(&scarlett, id, "crash").await;
    run_step(&scarlett, id, "verify-db").await;

    for key in ["crash", "verify-db"] {
        let failed = step(id, key).await;
        assert_eq!(failed.state, StepState::Failed, "{key}");
        assert_eq!(
            failed.error.as_deref(),
            Some("Database error [SQLSTATE 22P02] (details in the application log)"),
            "{key}"
        );
        for entry in HistoryRecord::for_step(failed.id).await? {
            assert!(!entry.reason.unwrap_or_default().contains("secret-"), "{key}");
        }
    }
    assert!(
        database_error("secret-probe")
            .await
            .to_string()
            .contains("secret-probe")
    );

    Ok(())
}
