//! Port of tests/Collision/AdmissionTransactionsTest.php.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{Node, Scarlett, StepState, Subject, Workflow, WorkflowRecord};

use crate::common::*;
use crate::harness::{self, Lock, operation, race};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    Step,
    Consumer,
    Failure,
}

fn action(kind: Kind) -> Node {
    match kind {
        Kind::Failure => Node::of::<FailureAware>("action")
            .input("name", "action")
            .input("mode", "fail"),
        Kind::Step | Kind::Consumer => ok("action"),
    }
}

/// The consumer's own write and the follow-up it admits. False when the consumer record is gone.
async fn write_and_admit(scarlett: Scarlett, subject: Uuid) -> laravel::Result<bool> {
    let found = db::query!("SELECT id FROM consumer_records WHERE id = {subject} FOR UPDATE")
        .select_as::<Uuid>()
        .await?;
    if found.is_empty() {
        return Ok(false);
    }

    harness::increment(subject).await?;
    scarlett
        .start(Workflow::new(vec![Node::of::<Echo>("follow-up")]).for_subject("consumer", subject.to_string()))
        .await?;

    Ok(true)
}

async fn orders_atomic_writes_and_follow_up_admission_before_deletion_without_retrying_a_deadlock(
    app: &Application,
    kind: Kind,
    deletion_first: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::engine(|config| config.transaction_attempts = 1);
    harness::create_consumer_records().await;
    let subject = harness::consumer_record().await;

    let flow = scarlett
        .start(Workflow::new(vec![action(kind)]).for_subject("consumer", subject.to_string()))
        .await?;
    let (workflow_id, step_id) = (flow.id, step(flow.id, "action").await.id);
    let (attempt, failure) = if kind == Kind::Failure {
        let failure = harness::failed_hook(&scarlett, flow.id, "action").await;
        let attempt = failure.attempt.unwrap();
        assert!(scarlett.claim_failure(failure.id, attempt).await?.is_some());

        (attempt, Some(failure.id))
    } else {
        (harness::claimed(&scarlett, flow.id, "action").await.1, None)
    };
    let unrelated = scarlett
        .start(Workflow::new(vec![ok("unrelated")]).for_subject("consumer", laravel::str::uuid().to_string()))
        .await?;

    let writer = scarlett.clone();
    let write = operation(async move {
        let engine = writer.clone();

        writer
            .with_admission(async move || {
                let guarded = {
                    let engine = engine.clone();
                    move || {
                        let engine = engine.clone();

                        async move { write_and_admit(engine, subject).await.map(|_| ()) }
                    }
                };

                match kind {
                    Kind::Consumer => write_and_admit(engine.clone(), subject).await,
                    Kind::Step => engine.while_current(step_id, attempt, guarded).await,
                    Kind::Failure => {
                        engine
                            .context(workflow_id, step_id, attempt, 0, failure)
                            .while_current(guarded)
                            .await
                    }
                }
            })
            .await
    });

    let deleter = scarlett.clone();
    let delete = operation(async move {
        deleter
            .delete_subject(
                Subject::new("consumer", subject.to_string())?,
                Vec::new(),
                async move |_locked| {
                    let found = db::query!("SELECT id FROM consumer_records WHERE id = {subject} FOR UPDATE")
                        .select_as::<Uuid>()
                        .await?;
                    assert_eq!(found.len(), 1);
                    db::query!("DELETE FROM consumer_records WHERE id = {subject}")
                        .delete()
                        .await?;

                    Ok(true)
                },
            )
            .await
    });

    let (write, delete) = if deletion_first {
        (harness::after_first_waiter(write), delete)
    } else {
        (write, harness::after_first_waiter(delete))
    };
    let results = race(Lock::Control, vec![write, delete]).await?;

    assert_eq!(results[0], !deletion_first);
    assert!(results[1]);
    assert_eq!(
        WorkflowRecord::for_subject("consumer", &subject.to_string())
            .await?
            .len(),
        0
    );
    assert_eq!(harness::writes(subject).await, None);
    assert_eq!(status_of(unrelated.id).await, "running");

    Ok(())
}

cases!(orders_atomic_writes_and_follow_up_admission_before_deletion_without_retrying_a_deadlock:
    orders_a_step_write_and_follow_up_admission_behind_a_deletion_that_came_first(Kind::Step, true),
    orders_a_step_write_and_follow_up_admission_ahead_of_a_later_deletion(Kind::Step, false),
    orders_a_consumer_write_and_follow_up_admission_behind_a_deletion_that_came_first(Kind::Consumer, true),
    orders_a_consumer_write_and_follow_up_admission_ahead_of_a_later_deletion(Kind::Consumer, false),
    orders_a_failure_hook_write_and_follow_up_admission_behind_a_deletion_that_came_first(Kind::Failure, true),
    orders_a_failure_hook_write_and_follow_up_admission_ahead_of_a_later_deletion(Kind::Failure, false),
);

async fn rejects_cancelled_ownership_inside_an_older_outer_transaction_snapshot(
    app: &Application,
    failure_hook: bool,
) -> laravel::Result<()> {
    let _database = harness::reset(app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();

    let kind = if failure_hook { Kind::Failure } else { Kind::Step };
    let flow = scarlett.start(Workflow::new(vec![action(kind)])).await?;
    let (workflow_id, step_id) = (flow.id, step(flow.id, "action").await.id);
    let (attempt, failure) = if failure_hook {
        let failure = harness::failed_hook(&scarlett, flow.id, "action").await;
        let attempt = failure.attempt.unwrap();
        assert!(scarlett.claim_failure(failure.id, attempt).await?.is_some());

        (attempt, Some(failure.id))
    } else {
        (harness::claimed(&scarlett, flow.id, "action").await.1, None)
    };

    let written = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&written);
    let context = scarlett.context(workflow_id, step_id, attempt, 0, failure);
    let canceller = scarlett.clone();

    let accepted = harness::outer_transaction(
        operation(async move {
            let expected = if failure_hook {
                StepState::Failed
            } else {
                StepState::Running
            };
            assert_eq!(step(workflow_id, "action").await.state, expected);

            Ok(())
        }),
        operation(async move {
            canceller.cancel_workflow(workflow_id).await?;

            Ok(())
        }),
        operation(async move {
            context
                .while_current(move || {
                    let flag = Arc::clone(&flag);

                    async move {
                        flag.store(true, Ordering::SeqCst);

                        Ok(())
                    }
                })
                .await
        }),
        false,
    )
    .await?;

    assert!(!accepted);
    assert!(!written.load(Ordering::SeqCst));

    Ok(())
}

cases!(rejects_cancelled_ownership_inside_an_older_outer_transaction_snapshot:
    rejects_cancelled_action_ownership_inside_an_older_outer_transaction_snapshot(false),
    rejects_cancelled_failure_ownership_inside_an_older_outer_transaction_snapshot(true),
);
