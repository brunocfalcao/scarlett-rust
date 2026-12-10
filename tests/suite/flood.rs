//! Extra coverage beyond the PHP suite: the whole state table, every decision in every phase, the
//! edges of the retry budget, redelivery, and the shape of the installed schema.

use laravel::db::{self, Driver};
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    ChildPhase, Decision, FailureCause, FailureStatus, Phase, Scarlett, StepRecord, StepState, Workflow, clock,
};
use serde_json::json;

use crate::common::*;

fn in_seconds(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap())
}

// ---------------------------------------------------------------------------------------------
// The state table
// ---------------------------------------------------------------------------------------------

#[test]
fn only_the_nineteen_listed_moves_between_states_are_allowed() {
    use StepState::{Cancelled, Completed, Failed, Pending, Queued, Running, Skipped, Stopped, WaitingForChildren};

    let allowed = [
        (Pending, Queued),
        (Pending, Skipped),
        (Pending, Cancelled),
        (Queued, Running),
        (Queued, Skipped),
        (Queued, Cancelled),
        (Running, Queued),
        (Running, WaitingForChildren),
        (Running, Completed),
        (Running, Skipped),
        (Running, Failed),
        (Running, Stopped),
        (Running, Cancelled),
        (WaitingForChildren, Queued),
        (WaitingForChildren, Completed),
        (WaitingForChildren, Skipped),
        (WaitingForChildren, Failed),
        (WaitingForChildren, Stopped),
        (WaitingForChildren, Cancelled),
    ];

    let mut seen = 0;
    for from in StepState::ALL {
        for to in StepState::ALL {
            let expected = allowed.contains(&(*from, *to));
            seen += usize::from(expected);

            assert_eq!(from.can_transition_to(*to), expected, "{from} to {to}");
        }
    }
    assert_eq!(seen, 19);
    assert_eq!(StepState::ALL.len(), 9);
}

#[test]
fn a_settled_state_is_final_and_no_state_moves_to_itself() {
    for from in StepState::ALL {
        assert!(!from.can_transition_to(*from), "{from}");

        if from.is_settled() {
            assert!(StepState::ALL.iter().all(|to| !from.can_transition_to(*to)), "{from}");
        }
    }
}

#[test]
fn every_state_has_its_phase_and_its_effect_on_the_steps_around_it() {
    let table = [
        (StepState::Pending, "pending", Phase::Pending, false, false, false),
        (StepState::Queued, "queued", Phase::Queued, false, false, false),
        (StepState::Running, "running", Phase::Running, false, false, false),
        (
            StepState::WaitingForChildren,
            "waitingforchildren",
            Phase::Children,
            false,
            false,
            false,
        ),
        (StepState::Completed, "completed", Phase::Settled, true, false, false),
        (StepState::Skipped, "skipped", Phase::Settled, true, false, true),
        (StepState::Failed, "failed", Phase::Settled, false, true, false),
        (StepState::Stopped, "stopped", Phase::Settled, false, true, false),
        (StepState::Cancelled, "cancelled", Phase::Settled, false, false, false),
    ];
    assert_eq!(table.len(), StepState::ALL.len());

    for (state, stored, phase, satisfies, activates, skips) in table {
        assert_eq!(state.as_str(), stored);
        assert_eq!(state.to_string(), stored);
        assert_eq!(StepState::parse(stored), Some(state));
        assert_eq!(state.phase(), phase, "{stored}");
        assert_eq!(state.is_settled(), phase == Phase::Settled, "{stored}");
        assert_eq!(state.satisfies_dependency(), satisfies, "{stored}");
        assert_eq!(state.activates_recovery(), activates, "{stored}");
        assert_eq!(state.skips_children(), skips, "{stored}");
    }
}

#[test]
fn the_stored_names_are_the_ones_php_scarlett_writes() {
    let names = |all: &[FailureCause]| all.iter().map(|cause| cause.as_str()).collect::<Vec<_>>();
    assert_eq!(
        names(FailureCause::ALL),
        vec![
            "decided",
            "budget_exhausted",
            "attempt_lost",
            "handler_crashed",
            "input_resolution",
            "child_failed",
            "child_result_missing",
            "result_persistence",
            "completion_rejected",
        ]
    );
    assert_eq!(
        FailureStatus::ALL
            .iter()
            .map(|status| status.as_str())
            .collect::<Vec<_>>(),
        vec!["pending", "queued", "running", "completed", "failed", "cancelled"]
    );
    assert_eq!(
        ChildPhase::ALL.iter().map(|phase| phase.as_str()).collect::<Vec<_>>(),
        vec!["waiting", "verifying"]
    );

    for cause in FailureCause::ALL {
        assert_eq!(FailureCause::parse(cause.as_str()), Some(*cause));
    }
    for status in FailureStatus::ALL {
        assert_eq!(FailureStatus::parse(status.as_str()), Some(*status));
        assert_eq!(
            status.settled(),
            matches!(
                status,
                FailureStatus::Completed | FailureStatus::Failed | FailureStatus::Cancelled
            )
        );
    }
    for unknown in ["", "Completed", "COMPLETED", "done", " completed"] {
        assert_eq!(StepState::parse(unknown), None, "{unknown:?}");
        assert_eq!(FailureCause::parse(unknown), None, "{unknown:?}");
        assert_eq!(FailureStatus::parse(unknown), None, "{unknown:?}");
        assert_eq!(ChildPhase::parse(unknown), None, "{unknown:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// Every decision, in every phase
// ---------------------------------------------------------------------------------------------

fn decisions() -> Vec<(&'static str, Decision)> {
    vec![
        ("skip", Decision::skip()),
        ("stop", Decision::stop().reason("stopped by the test")),
        ("fail", Decision::fail().reason("failed by the test")),
        ("retry", Decision::retry()),
        ("retry_after", Decision::retry_after(33)),
        ("throttle", Decision::throttle(12)),
    ]
}

async fn two_stages(scarlett: &Scarlett) -> laravel::Result<(Uuid, StepRecord)> {
    let flow = scarlett.start(Workflow::new(vec![ok("a"), ok("b").stage(1)])).await?.id;

    Ok((flow, step(flow, "a").await))
}

#[laravel::test(app = crate::common::create)]
async fn every_decision_on_a_running_step_has_its_own_outcome(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let expected = [
        ("skip", StepState::Skipped, 0, None, None, "queued"),
        (
            "stop",
            StepState::Stopped,
            0,
            None,
            Some("stopped by the test"),
            "cancelled",
        ),
        (
            "fail",
            StepState::Failed,
            0,
            None,
            Some("failed by the test"),
            "cancelled",
        ),
        ("retry", StepState::Queued, 1, in_seconds(5), None, "pending"),
        ("retry_after", StepState::Queued, 1, in_seconds(33), None, "pending"),
        ("throttle", StepState::Queued, 0, in_seconds(12), None, "pending"),
    ];

    for ((name, decision), (expected_name, state, failures, available_at, error, next)) in
        decisions().into_iter().zip(expected)
    {
        assert_eq!(name, expected_name);
        let (flow, queued) = two_stages(&scarlett).await?;
        let attempt = queued.attempt.unwrap();
        scarlett.claim(queued.id, attempt).await?;
        assert_eq!(step(flow, "a").await.state, StepState::Running);

        scarlett.decide(queued.id, attempt, decision).await?;

        let after = step(flow, "a").await;
        assert_eq!((after.state, after.failures), (state, failures), "{name}");
        assert_eq!(after.error.as_deref(), error, "{name}");
        assert_eq!(step(flow, "b").await.state.as_str(), next, "{name}: the next stage");
        if state == StepState::Queued {
            assert_eq!(after.available_at, available_at, "{name}");
            assert_ne!(after.attempt, Some(attempt), "{name}: a new attempt is issued");
            assert_eq!(after.lease_until, None, "{name}");
        } else {
            assert!(after.finished_at.is_some(), "{name}");
            assert_eq!(after.lease_until, None, "{name}");
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn no_decision_changes_a_step_that_is_not_running_under_that_attempt(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for (name, decision) in decisions() {
        // Queued and never claimed.
        let (flow, queued) = two_stages(&scarlett).await?;
        scarlett
            .decide(queued.id, queued.attempt.unwrap(), decision.clone())
            .await?;
        assert_eq!(step(flow, "a").await, queued, "{name}: queued");

        // Pending, with no attempt at all.
        let pending = step(flow, "b").await;
        assert_eq!((pending.state, pending.attempt), (StepState::Pending, None));
        scarlett.decide(pending.id, Uuid::nil(), decision.clone()).await?;
        assert_eq!(step(flow, "b").await, pending, "{name}: pending");

        // Running under another attempt.
        scarlett.claim(queued.id, queued.attempt.unwrap()).await?;
        let running = step(flow, "a").await;
        scarlett
            .decide(queued.id, laravel::str::uuid(), decision.clone())
            .await?;
        assert_eq!(step(flow, "a").await, running, "{name}: another attempt");

        // Settled.
        scarlett
            .decide(queued.id, queued.attempt.unwrap(), Decision::skip())
            .await?;
        let settled = step(flow, "a").await;
        assert_eq!(settled.state, StepState::Skipped);
        scarlett
            .decide(queued.id, queued.attempt.unwrap(), decision.clone())
            .await?;
        assert_eq!(step(flow, "a").await, settled, "{name}: settled");

        // A step that does not exist.
        scarlett
            .decide(laravel::str::uuid(), laravel::str::uuid(), decision)
            .await?;
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_decision_made_after_the_lease_ran_out_is_ignored(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for (name, decision) in decisions() {
        let (flow, queued) = two_stages(&scarlett).await?;
        let attempt = queued.attempt.unwrap();
        scarlett.claim(queued.id, attempt).await?;
        expire_lease(queued.id).await;
        let expired = step(flow, "a").await;

        scarlett.decide(queued.id, attempt, decision).await?;

        assert_eq!(step(flow, "a").await, expired, "{name}");
    }

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The edges of the retry budget
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn a_failing_step_runs_exactly_as_often_as_its_budget_allows(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for attempts in [1, 2, 3, 7] {
        let flow = scarlett
            .start(Workflow::new(vec![
                controlled("a", "throw").execution(options().attempts(attempts).backoff_seconds(vec![0])),
            ]))
            .await?
            .id;

        for run in 1..attempts {
            run_step(&scarlett, flow, "a").await;
            let waiting = step(flow, "a").await;
            assert_eq!(
                (waiting.state, waiting.failures),
                (StepState::Queued, run),
                "{attempts} attempts, run {run}"
            );
        }
        run_step(&scarlett, flow, "a").await;

        let failed = step(flow, "a").await;
        assert_eq!(
            (failed.state, failed.failures),
            (StepState::Failed, attempts),
            "{attempts} attempts"
        );
        assert_eq!(
            probe::counts(flow, "action:"),
            [("a".to_owned(), attempts)].into(),
            "{attempts} attempts"
        );

        run_step(&scarlett, flow, "a").await;
        assert_eq!(
            probe::counts(flow, "action:"),
            [("a".to_owned(), attempts)].into(),
            "a late delivery never adds a run"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_failing_verification_is_repeated_exactly_as_often_as_its_own_budget_allows(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    for attempts in [1, 2, 4] {
        let flow = scarlett
            .start(Workflow::new(vec![
                controlled("a", "verify").execution(
                    options()
                        .verification_attempts(attempts)
                        .verification_backoff_seconds(vec![0]),
                ),
            ]))
            .await?
            .id;

        for run in 1..attempts {
            run_step(&scarlett, flow, "a").await;
            let waiting = step(flow, "a").await;
            assert_eq!(
                (waiting.state, waiting.verifications, waiting.failures),
                (StepState::Queued, run, 0),
                "{attempts}, run {run}"
            );
        }
        run_step(&scarlett, flow, "a").await;

        let failed = step(flow, "a").await;
        assert_eq!(
            (failed.state, failed.verifications, failed.failures),
            (StepState::Failed, attempts, 0),
            "{attempts}"
        );
        assert_eq!(
            probe::counts(flow, "action:"),
            [("a".to_owned(), 1)].into(),
            "the action itself ran once"
        );
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_wait_between_attempts_follows_the_schedule_and_repeats_its_last_entry(
    app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();
    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("a", "throw").execution(options().attempts(5).backoff_seconds(vec![3, 9])),
        ]))
        .await?
        .id;

    for wait in [3, 9, 9, 9] {
        run_step(&scarlett, flow, "a").await;
        assert_eq!(step(flow, "a").await.available_at, in_seconds(wait));

        app.travel((wait - 1).seconds());
        run_step(&scarlett, flow, "a").await;
        app.travel(1.seconds());
    }
    run_step(&scarlett, flow, "a").await;

    assert_eq!(step(flow, "a").await.state, StepState::Failed);
    assert_eq!(
        probe::counts(flow, "action:"),
        [("a".to_owned(), 5)].into(),
        "a delivery one second early never ran the step"
    );

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Redelivery
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn delivering_the_same_attempt_again_and_again_runs_the_step_once(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let (flow, queued) = two_stages(&scarlett).await?;
    let attempt = queued.attempt.unwrap();

    for _ in 0..5 {
        scarlett.run_step(queued.id, attempt).await?;
    }

    let done = step(flow, "a").await;
    assert_eq!(done.state, StepState::Completed);
    assert_eq!(probe::counts(flow, "action:"), [("a".to_owned(), 1)].into());
    let id = queued.id;
    assert_eq!(
        db::query!("SELECT to_state FROM scarlett_history WHERE step_id = {id} ORDER BY created_at, id")
            .select_as::<String>()
            .await?
            .len(),
        db::query!("SELECT DISTINCT to_state FROM scarlett_history WHERE step_id = {id}")
            .select_as::<String>()
            .await?
            .len(),
        "each state was recorded once"
    );
    assert_eq!(states_of(flow).await, states([("a", "completed"), ("b", "queued")]));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_delivery_for_a_step_that_another_worker_is_running_does_nothing(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let (flow, queued) = two_stages(&scarlett).await?;
    let attempt = queued.attempt.unwrap();
    scarlett.claim(queued.id, attempt).await?;
    let running = step(flow, "a").await;

    scarlett.run_step(queued.id, attempt).await?;
    scarlett.run_step(queued.id, laravel::str::uuid()).await?;

    assert_eq!(step(flow, "a").await, running);
    assert!(probe::counts(flow, "action:").is_empty());

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The installed schema
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn the_migrations_install_exactly_the_scarlett_tables(_app: Application) -> laravel::Result<()> {
    let driver = db::default_connection()?.driver();
    let mut tables = match driver {
        Driver::Postgres => {
            db::query!(
                "SELECT table_name::text FROM information_schema.tables
                 WHERE table_schema = current_schema() AND table_name LIKE 'scarlett%' ORDER BY table_name"
            )
            .select_as::<String>()
            .await?
        }
        Driver::MySql | Driver::MariaDb => {
            db::query!(
                "SELECT table_name FROM information_schema.tables
                 WHERE table_schema = DATABASE() AND table_name LIKE 'scarlett%' ORDER BY table_name"
            )
            .select_as::<String>()
            .await?
        }
        Driver::Sqlite => {
            db::query!("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'scarlett%' ORDER BY name")
                .select_as::<String>()
                .await?
        }
    };
    tables.sort();

    assert_eq!(
        tables,
        vec![
            "scarlett_control",
            "scarlett_deliveries",
            "scarlett_failures",
            "scarlett_history",
            "scarlett_step_locks",
            "scarlett_steps",
            "scarlett_subject_slots",
            "scarlett_throttles",
            "scarlett_workflows",
        ]
    );

    match driver {
        Driver::Postgres => {
            let lock_columns = db::query!(
                "SELECT column_name::text, data_type::text, is_nullable::text FROM information_schema.columns
                 WHERE table_schema = current_schema() AND table_name = 'scarlett_step_locks' ORDER BY ordinal_position"
            )
            .select_as::<(String, String, String)>()
            .await?;
            assert_eq!(
                lock_columns
                    .iter()
                    .map(|(name, _, nullable)| (name.as_str(), nullable.as_str()))
                    .collect::<Vec<_>>(),
                vec![("name", "NO"), ("owner", "NO"), ("expires_at", "NO")]
            );
            assert!(lock_columns[2].1.starts_with("timestamp"), "{lock_columns:?}");
        }
        Driver::MySql | Driver::MariaDb => {
            let lock_columns = db::query!(
                "SELECT column_name, data_type, is_nullable FROM information_schema.columns
                 WHERE table_schema = DATABASE() AND table_name = 'scarlett_step_locks' ORDER BY ordinal_position"
            )
            .select_as::<(String, String, String)>()
            .await?;
            assert_eq!(
                lock_columns
                    .iter()
                    .map(|(name, _, nullable)| (name.as_str(), nullable.as_str()))
                    .collect::<Vec<_>>(),
                vec![("name", "NO"), ("owner", "NO"), ("expires_at", "NO")]
            );
            assert!(
                lock_columns[2].1.eq_ignore_ascii_case("datetime")
                    || lock_columns[2].1.eq_ignore_ascii_case("timestamp"),
                "{lock_columns:?}"
            );
        }
        Driver::Sqlite => {
            let lock_columns =
                db::query!("SELECT name, type, \"notnull\" FROM pragma_table_info('scarlett_step_locks') ORDER BY cid")
                    .select_as::<(String, String, i64)>()
                    .await?;
            assert_eq!(
                lock_columns
                    .iter()
                    .map(|(name, _, not_null)| (name.as_str(), *not_null))
                    .collect::<Vec<_>>(),
                vec![("name", 1), ("owner", 1), ("expires_at", 1)]
            );
        }
    }

    assert_eq!(
        db::query!("SELECT cooldown FROM scarlett_control WHERE id = 'admission'")
            .select_as::<bool>()
            .await?,
        vec![false]
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn no_foreign_key_deletes_rows_on_its_own(_app: Application) -> laravel::Result<()> {
    match db::default_connection()?.driver() {
        Driver::Postgres => {
            let rules = db::query!(
                "SELECT child.relname::text, constraint_row.confdeltype::text
                 FROM pg_constraint constraint_row
                 JOIN pg_class child ON child.oid = constraint_row.conrelid
                 JOIN pg_namespace namespace ON namespace.oid = child.relnamespace
                 WHERE constraint_row.contype = 'f' AND namespace.nspname = current_schema() AND child.relname LIKE 'scarlett%'
                 ORDER BY 1, 2"
            )
            .select_as::<(String, String)>()
            .await?;

            assert!(
                rules.len() >= 5,
                "the tables are tied together by foreign keys: {rules:?}"
            );
            for (table, rule) in &rules {
                assert!(
                    matches!(rule.as_str(), "r" | "a" | "n"),
                    "{table} has delete rule {rule}"
                );
            }

            let cascades = db::query!(
                "SELECT count(*) FROM pg_constraint constraint_row
                 JOIN pg_class child ON child.oid = constraint_row.conrelid
                 WHERE constraint_row.contype = 'f' AND child.relname LIKE 'scarlett%' AND (constraint_row.confdeltype = 'c' OR constraint_row.confupdtype = 'c')"
            )
            .select_one_as::<i64>()
            .await?;
            assert_eq!(cascades, Some(0));
        }
        Driver::MySql | Driver::MariaDb => {
            let rules = db::query!(
                "SELECT table_name, delete_rule FROM information_schema.referential_constraints
                 WHERE constraint_schema = DATABASE() AND table_name LIKE 'scarlett%'
                 ORDER BY 1, 2"
            )
            .select_as::<(String, String)>()
            .await?;
            assert!(rules.len() >= 5, "{rules:?}");
            for (table, rule) in &rules {
                assert_ne!(rule.to_uppercase(), "CASCADE", "{table} has delete rule {rule}");
            }
        }
        Driver::Sqlite => {
            let mut total = 0;
            for table in [
                "scarlett_steps",
                "scarlett_deliveries",
                "scarlett_history",
                "scarlett_failures",
            ] {
                let rules = db::default_connection()?
                    .query(db::sqlx::AssertSqlSafe(format!(
                        "SELECT on_delete FROM pragma_foreign_key_list('{table}')"
                    )))
                    .select_as::<String>()
                    .await?;
                total += rules.len();
                for rule in rules {
                    assert_ne!(rule.to_uppercase(), "CASCADE", "{table} has delete rule {rule}");
                }
            }
            assert!(total >= 5, "expected at least 5 foreign keys, found {total}");
        }
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_parent_row_cannot_be_deleted_while_its_children_exist(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();
    let flow = scarlett.start(Workflow::new(vec![ok("a")])).await?.id;

    let refused = db::transaction_with_attempts(1, async move |_tx| {
        db::query!("DELETE FROM scarlett_workflows WHERE id = {flow}")
            .delete()
            .await?;

        Ok(())
    })
    .await;

    assert!(
        refused.is_err(),
        "the database refuses instead of deleting the steps with it"
    );
    assert_eq!(status_of(flow).await, "running");
    assert_eq!(step(flow, "a").await.state, StepState::Queued);
    assert_eq!(json!(step_count(flow).await), json!(1));

    Ok(())
}
