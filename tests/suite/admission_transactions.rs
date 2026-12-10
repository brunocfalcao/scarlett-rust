//! Port of tests/Feature/AdmissionTransactionsTest.php.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::db::{self, col};
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{Node, RecordNotFound, Scarlett, Subject, SubjectSlot, Workflow, WorkflowRecord};

use crate::common::*;

async fn consumer_table() {
    let driver = db::default_connection().unwrap().driver();
    match driver {
        laravel::db::Driver::Postgres => {
            ddl(
                "CREATE TABLE IF NOT EXISTS consumer_records (id uuid PRIMARY KEY, writes integer NOT NULL DEFAULT 0)"
                    .to_owned(),
            )
            .await;
        }
        laravel::db::Driver::MySql | laravel::db::Driver::MariaDb => {
            ddl("CREATE TEMPORARY TABLE IF NOT EXISTS consumer_records (id varchar(36) PRIMARY KEY, writes integer NOT NULL DEFAULT 0)".to_owned()).await;
            ddl("DELETE FROM consumer_records".to_owned()).await;
        }
        laravel::db::Driver::Sqlite => {
            ddl("CREATE TABLE IF NOT EXISTS consumer_records (id varchar(36) PRIMARY KEY, writes integer NOT NULL DEFAULT 0)".to_owned()).await;
        }
    }
}

async fn consumer(subject: Uuid) {
    db::query!("INSERT INTO consumer_records (id, writes) VALUES ({subject}, 0)")
        .insert()
        .await
        .unwrap();
}

async fn writes(subject: Uuid) -> i32 {
    db::query!("SELECT writes FROM consumer_records WHERE id = {subject}")
        .select_as::<i32>()
        .await
        .unwrap()[0]
}

/// The consumer's own change and the workflow it admits, as one unit of work.
async fn consumer_write(engine: &Scarlett, subject: Uuid, key: &str) -> laravel::Result<WorkflowRecord> {
    db::table("consumer_records")
        .select(["writes"])
        .filter(col("id").eq(subject))
        .lock_for_update()
        .first::<i32>()
        .await?;
    db::query!("UPDATE consumer_records SET writes = writes + 1 WHERE id = {subject}")
        .update()
        .await?;

    engine
        .start(Workflow::new(vec![ok(key)]).for_subject("consumer", subject.to_string()))
        .await
}

async fn workflows_of(subject_type: &str, subject: Uuid) -> Vec<Uuid> {
    WorkflowRecord::for_subject(subject_type, &subject.to_string())
        .await
        .unwrap()
        .into_iter()
        .map(|flow| flow.id)
        .collect()
}

#[laravel::test(app = crate::common::create)]
async fn commits_consumer_writes_and_admission_together_and_rolls_both_back_on_an_error(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    consumer_table().await;
    let (scarlett, wire) = wired(|_| {});
    let subject = laravel::str::uuid();
    consumer(subject).await;

    let (engine, inner_wire) = (scarlett.clone(), wire.clone());
    let flow = scarlett
        .with_admission(async move || {
            let flow = consumer_write(&engine, subject, "admitted").await?;
            assert_eq!(inner_wire.step_count(), 0);

            Ok(flow)
        })
        .await?;

    assert_eq!(flow.subject_id, Some(subject.to_string()));
    assert_eq!(writes(subject).await, 1);
    assert_eq!(wire.step_count(), 1);

    let (engine, inner_wire) = (scarlett.clone(), wire.clone());
    let aborted: laravel::Result<()> = scarlett
        .with_admission(async move || {
            consumer_write(&engine, subject, "admitted").await?;
            assert_eq!(inner_wire.step_count(), 1);

            Err(laravel::Error::msg("Abort consumer change"))
        })
        .await;

    assert_eq!(aborted.unwrap_err().to_string(), "Abort consumer change");
    assert_eq!(writes(subject).await, 1);
    assert_eq!(workflows_of("consumer", subject).await, vec![flow.id]);
    assert_eq!(wire.step_count(), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn admits_guarded_follow_ups_from_action_and_failure_contexts_and_rejects_obsolete_ownership(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    consumer_table().await;

    for failure_hook in [false, true] {
        let (scarlett, wire) = wired(|_| {});
        let subject = laravel::str::uuid();
        consumer(subject).await;

        let node = if failure_hook {
            Node::of::<FailureAware>("action")
                .input("name", "action")
                .input("mode", "fail")
        } else {
            ok("action")
        };
        let flow = scarlett
            .start(Workflow::new(vec![node]).for_subject("consumer", subject.to_string()))
            .await?;
        let action = step(flow.id, "action").await;

        let context = if failure_hook {
            run_step(&scarlett, flow.id, "action").await;
            let failure = failure_of(flow.id, "action").await.unwrap();
            scarlett.claim_failure(failure.id, failure.attempt.unwrap()).await?;

            scarlett.context(flow.id, action.id, failure.attempt.unwrap(), 0, Some(failure.id))
        } else {
            scarlett.claim(action.id, action.attempt.unwrap()).await?;

            scarlett.context(flow.id, action.id, action.attempt.unwrap(), 0, None)
        };
        let context = Arc::new(context);
        let sent = wire.step_count() + wire.failure_count();

        let guarded = |engine: Scarlett, wire: Arc<Wire>, context: Arc<scarlett::Context>, sent: usize| {
            async move || {
                context
                    .while_current(move || {
                        let (engine, wire) = (engine.clone(), wire.clone());

                        async move {
                            consumer_write(&engine, subject, "follow-up").await?;
                            assert_eq!(wire.step_count() + wire.failure_count(), sent);

                            Ok(())
                        }
                    })
                    .await
            }
        };

        assert!(
            scarlett
                .with_admission(guarded(scarlett.clone(), wire.clone(), context.clone(), sent))
                .await?
        );
        assert_eq!(
            wire.step_count() + wire.failure_count(),
            sent + 1,
            "failure hook {failure_hook}"
        );
        assert_eq!(writes(subject).await, 1);

        scarlett.cancel_workflow(flow.id).await?;
        let sent = wire.step_count() + wire.failure_count();

        assert!(
            !scarlett
                .with_admission(guarded(scarlett.clone(), wire.clone(), context.clone(), sent))
                .await?
        );
        assert_eq!(writes(subject).await, 1, "failure hook {failure_hook}");
        assert_eq!(
            workflows_of("consumer", subject).await.len(),
            2,
            "failure hook {failure_hook}"
        );
        assert_eq!(
            wire.step_count() + wire.failure_count(),
            sent,
            "failure hook {failure_hook}"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn respects_cooldown_and_an_enclosing_transaction_rollback(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let (scarlett, wire) = wired(|_| {});

    for held in [false, true] {
        if held {
            scarlett.cooldown().await?;
        }
        let subject = laravel::str::uuid();

        let (engine, inner_wire) = (scarlett.clone(), wire.clone());
        let outcome: laravel::Result<()> = db::transaction(async move |_tx| {
            let starter = engine.clone();
            let flow = engine
                .with_admission(async move || {
                    starter
                        .start(Workflow::new(vec![ok("held")]).for_subject("consumer", subject.to_string()))
                        .await
                })
                .await?;

            assert_eq!(flow.status, if held { "held" } else { "running" });
            assert_eq!(workflows_of("consumer", subject).await.len(), 1);
            assert_eq!(inner_wire.step_count(), 0);

            Err(laravel::Error::msg("enclosing rollback"))
        })
        .await;

        assert_eq!(outcome.unwrap_err().to_string(), "enclosing rollback");
        assert!(workflows_of("consumer", subject).await.is_empty(), "held {held}");
        assert_eq!(wire.step_count(), 0, "held {held}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn fails_closed_when_the_admission_control_row_is_missing(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let (scarlett, wire) = wired(|_| {});
    let subject = laravel::str::uuid();
    let about = |key: &str| Workflow::new(vec![ok(key)]).for_subject("subject", subject.to_string());

    let flow = scarlett.start(about("existing")).await?;
    let before = workflow(flow.id).await;
    let before_steps = scarlett::StepRecord::for_workflow(flow.id).await?;
    let sent = wire.step_count();
    let called = Arc::new(AtomicBool::new(false));

    assert_eq!(
        db::query!("DELETE FROM scarlett_control WHERE id = 'admission'")
            .delete()
            .await?,
        1
    );

    let mut errors = Vec::new();
    errors.push(("start", scarlett.start(about("missing-control")).await.unwrap_err()));

    let flag = Arc::clone(&called);
    errors.push((
        "replace",
        scarlett
            .replace(
                SubjectSlot::new("subject", subject.to_string(), "current")?,
                async move |_previous| {
                    flag.store(true, Ordering::SeqCst);

                    Ok(Some(Workflow::new(vec![ok("replacement")])))
                },
            )
            .await
            .unwrap_err(),
    ));

    let flag = Arc::clone(&called);
    errors.push((
        "with_admission",
        scarlett
            .with_admission(async move || {
                flag.store(true, Ordering::SeqCst);

                Ok(())
            })
            .await
            .unwrap_err(),
    ));

    let flag = Arc::clone(&called);
    errors.push((
        "delete_subject",
        scarlett
            .delete_subject(
                Subject::new("subject", subject.to_string())?,
                Vec::new(),
                async move |_locked| {
                    flag.store(true, Ordering::SeqCst);

                    Ok(true)
                },
            )
            .await
            .unwrap_err(),
    ));
    errors.push(("cooldown", scarlett.cooldown().await.unwrap_err()));
    errors.push(("reopen", scarlett.reopen().await.unwrap_err()));

    for (operation, error) in errors {
        assert!(error.is::<RecordNotFound>(), "{operation}: {error}");
        assert_eq!(
            error.to_string(),
            "No query results for the Scarlett admission control row.",
            "{operation}"
        );
    }
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(workflow(flow.id).await, before);
    assert_eq!(scarlett::StepRecord::for_workflow(flow.id).await?, before_steps);
    assert_eq!(workflows_of("subject", subject).await, vec![flow.id]);
    assert_eq!(wire.step_count(), sent);

    Ok(())
}

async fn cooling_down() -> bool {
    db::query!("SELECT cooldown FROM scarlett_control WHERE id = 'admission'")
        .select_as::<bool>()
        .await
        .unwrap()[0]
}

#[laravel::test(app = crate::common::create)]
async fn retries_cooldown_after_a_transient_concurrency_error_within_the_configured_attempts(
    _app: Application,
) -> laravel::Result<()> {
    let scarlett = scarlett();
    assert!(!cooling_down().await);

    // PostgreSQL triggers can emit native SQLSTATE 40001 which `transaction_with_attempts` retries;
    // MySQL SIGNAL (1644) and SQLite RAISE(ABORT) (1811) emit user-defined codes instead.
    if !is_postgres() {
        scarlett.cooldown().await?;
        assert!(cooling_down().await);
        return Ok(());
    }

    refuse_row_changes("refuse_cooldown_once", "scarlett_control", "UPDATE", 1, "40001").await;
    scarlett.cooldown().await?;
    drop_trigger("refuse_cooldown_once", "scarlett_control").await;

    assert_eq!(trigger_calls("refuse_cooldown_once").await, 2);
    assert!(cooling_down().await);

    Ok(())
}

#[laravel::test(app = crate::common::create_for_triggers)]
async fn gives_up_cooldown_when_the_transient_error_outlasts_the_configured_attempts(
    app: Application,
) -> laravel::Result<()> {
    app.command("migrate").await.assert_successful();
    let scarlett = engine(|config| config.transaction_attempts = 2);

    refuse_row_changes("refuse_cooldown_always", "scarlett_control", "UPDATE", 1_000, "40001").await;
    let error = scarlett.cooldown().await.unwrap_err();
    drop_trigger("refuse_cooldown_always", "scarlett_control").await;

    assert!(error.to_string().contains("refused for the test"), "{error}");
    if is_postgres() {
        assert_eq!(trigger_calls("refuse_cooldown_always").await, 2);
    }
    assert!(!cooling_down().await);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn cools_down_without_an_injected_error(_app: Application) -> laravel::Result<()> {
    let scarlett = scarlett();

    scarlett.cooldown().await?;
    assert!(cooling_down().await);

    scarlett.reopen().await?;
    assert!(!cooling_down().await);

    Ok(())
}
