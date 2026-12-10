use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use laravel::str::Uuid;
use serde_json::Value;

use crate::Scarlett;
use crate::error::{StepPanicked, Throttled, describe, invalid, is_passing_database_error, panic_message};
use crate::inputs;
use crate::records::StepRecord;
use crate::signature::{self, Invocation};
use crate::state::{FailureCause, StepState};
use crate::step::{Context, Decision, ErasedStep, Outcome};

type Instance = Option<Box<dyn ErasedStep>>;

async fn guarded<T>(work: impl Future<Output = laravel::Result<T>>) -> laravel::Result<T> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| Err(StepPanicked(panic_message(panic)).into()))
}

/// Run one attempt of a step: claim it, act, save the result, verify, conclude. Every write checks
/// that the attempt still owns the step, so a worker that lost its lease changes nothing.
pub(crate) async fn run(scarlett: &Scarlett, step_id: Uuid, attempt: Uuid) -> laravel::Result<()> {
    let Some(mut record) = scarlett.claim(step_id, attempt).await? else {
        return Ok(());
    };

    let context = Context {
        workflow_id: record.workflow_id,
        step_id,
        attempt,
        failures: record.failures,
        failure_id: None,
        scarlett: scarlett.clone(),
    };

    let mut step: Instance = None;
    let mut error = None;
    let mut verification = false;
    let mut cause = FailureCause::Decided;
    let mut rejected_plan = FailureCause::ResultPersistence;
    let mut saved = false;
    let mut engine_write = false;

    let (mut decision, mut exception) = match guarded(act(&record, &context, &mut step)).await {
        Ok(decision) => (decision, None),
        Err(exception) => (None, Some(exception)),
    };

    match &decision {
        Some(plan) if exception.is_none() && plan.children.is_some() => {
            exception = hand_off(scarlett, step_id, attempt, plan, rejected_plan, true).await?;
            if exception.is_none() {
                return Ok(());
            }

            engine_write = true;
        }
        Some(completed) if exception.is_none() && completed.produces_result && !record.action_completed => {
            match persist(scarlett, step_id, attempt, completed, true).await? {
                Persisted::Saved(done) => saved = done,
                Persisted::Passing(passing) => exception = Some(passing),
            }

            if exception.is_some() {
                let Some(fresh) = StepRecord::find(step_id).await? else {
                    return Ok(());
                };
                record = fresh;

                // The write may have reached the database before the connection reported the error...
                if record.action_completed {
                    exception = None;
                    saved = true;
                }
            }

            if !saved && exception.is_none() {
                return Ok(());
            }

            engine_write = exception.is_some();
        }
        _ => {}
    }

    if let Some(exception) = exception {
        if !context.is_current().await? {
            return Ok(());
        }

        decision = match guarded(classify(scarlett, &exception, &mut step, &context)).await {
            Ok(decision) => Some(decision),
            Err(handler_failure) => {
                scarlett
                    .decide_as(
                        step_id,
                        attempt,
                        Decision::fail(),
                        Some(describe(&handler_failure)),
                        false,
                        FailureCause::HandlerCrashed,
                    )
                    .await?;

                return Ok(());
            }
        };

        error = Some(if engine_write {
            describe(&exception)
        } else {
            exception.to_string()
        });
        verification = record.action_completed;
        cause = if step.is_none() {
            FailureCause::InputResolution
        } else {
            FailureCause::Decided
        };
        rejected_plan = FailureCause::HandlerCrashed;
    }

    let Some(decision) = decision else {
        return Ok(());
    };

    if !decision.produces_result {
        if decision.children.is_some() {
            hand_off(scarlett, step_id, attempt, &decision, rejected_plan, false).await?;
        } else {
            scarlett
                .decide_as(step_id, attempt, decision, error, verification, cause)
                .await?;
        }

        return Ok(());
    }

    if !record.action_completed
        && !saved
        && !matches!(
            persist(scarlett, step_id, attempt, &decision, false).await?,
            Persisted::Saved(true)
        )
    {
        return Ok(());
    }

    if !context.is_current().await? {
        return Ok(());
    }

    verify(scarlett, step_id, attempt, &context, &mut step).await
}

/// Returns `None` when the attempt lost the step along the way.
async fn act(record: &StepRecord, context: &Context, step: &mut Instance) -> laravel::Result<Option<Decision>> {
    let inputs = inputs::resolve(record).await?;
    if !record.action_completed
        && !signature::record(
            &context.scarlett,
            record.id,
            context.attempt,
            Invocation::Build,
            signature::build_arguments(&inputs),
        )
        .await?
    {
        return Ok(None);
    }

    let step_type = context
        .scarlett
        .step_type(&record.class)
        .ok_or_else(|| invalid(format!("{} must be a registered Scarlett step.", record.class)))?;
    let built = step.insert((step_type.build)(&inputs, context)?);
    if !context.is_current().await? {
        return Ok(None);
    }

    if record.action_completed {
        return Ok(Some(Decision::complete(Value::Null)));
    }

    let throttle = built.throttle(context).await?;
    if !context.is_current().await? {
        return Ok(None);
    }

    let delay = match throttle {
        Some(throttle) => throttle.delay(context).await?,
        None => None,
    };
    if !context.is_current().await? {
        return Ok(None);
    }
    if let Some(delay) = delay {
        return Ok(Some(Decision::throttle(delay)));
    }

    let decision = built.before(context).await?;
    if decision.is_some() {
        return Ok(if context.is_current().await? { decision } else { None });
    }
    if !signature::record(
        &context.scarlett,
        record.id,
        context.attempt,
        Invocation::Handle,
        signature::handle_arguments(),
    )
    .await?
    {
        return Ok(None);
    }

    Ok(Some(match built.handle(context).await? {
        Outcome::Children(plan) => Decision::children(plan),
        Outcome::Value(result) => Decision::complete(result),
    }))
}

async fn classify(
    scarlett: &Scarlett,
    exception: &laravel::Error,
    step: &mut Instance,
    context: &Context,
) -> laravel::Result<Decision> {
    if let Some(throttled) = exception.downcast_ref::<Throttled>() {
        return Ok(Decision::throttle(throttled.seconds));
    }

    match step {
        Some(step) => step.on_exception(exception, context).await,
        None => {
            let decision = scarlett.input_exception_handler().decide(exception, context)?;

            if decision.produces_result || decision.children.is_some() {
                return Err(invalid(
                    "Input exception handlers cannot complete or expand an unconstructed step.",
                ));
            }

            Ok(decision)
        }
    }
}

enum Persisted {
    Saved(bool),
    Passing(laravel::Error),
}

async fn persist(
    scarlett: &Scarlett,
    step_id: Uuid,
    attempt: Uuid,
    decision: &Decision,
    return_passing: bool,
) -> laravel::Result<Persisted> {
    // A stored result always completes its step, so a decision that carries one cannot skip or fail.
    if decision.state != Some(StepState::Completed) {
        let reason = "An acceptable result requires a successful state.".to_owned();
        scarlett
            .decide_as(
                step_id,
                attempt,
                Decision::fail(),
                Some(reason),
                false,
                FailureCause::CompletionRejected,
            )
            .await?;

        return Ok(Persisted::Saved(false));
    }

    match scarlett.save_action(step_id, attempt, decision.result.clone()).await {
        Ok(saved) => Ok(Persisted::Saved(saved)),
        Err(failure) if return_passing && is_passing_database_error(&failure) => Ok(Persisted::Passing(failure)),
        Err(failure) => {
            scarlett
                .decide_as(
                    step_id,
                    attempt,
                    Decision::fail(),
                    Some(describe(&failure)),
                    false,
                    FailureCause::ResultPersistence,
                )
                .await?;

            Ok(Persisted::Saved(false))
        }
    }
}

/// Store a child plan. A plan the engine rejects fails the step; a database error that may pass on
/// another try is returned so the step's own exception handling decides.
async fn hand_off(
    scarlett: &Scarlett,
    step_id: Uuid,
    attempt: Uuid,
    decision: &Decision,
    rejected_plan: FailureCause,
    return_passing: bool,
) -> laravel::Result<Option<laravel::Error>> {
    match scarlett.decide(step_id, attempt, decision.clone()).await {
        Ok(_) => Ok(None),
        Err(failure) if return_passing && is_passing_database_error(&failure) => Ok(Some(failure)),
        Err(failure) => {
            scarlett
                .decide_as(
                    step_id,
                    attempt,
                    Decision::fail(),
                    Some(describe(&failure)),
                    false,
                    rejected_plan,
                )
                .await?;

            Ok(None)
        }
    }
}

async fn verify(
    scarlett: &Scarlett,
    step_id: Uuid,
    attempt: Uuid,
    context: &Context,
    step: &mut Instance,
) -> laravel::Result<()> {
    let verified = guarded(async {
        let Some(fresh) = StepRecord::find(step_id).await? else {
            return Ok(None);
        };
        if !context.is_current().await? {
            return Ok(None);
        }

        let result = fresh.result.unwrap_or(Value::Null);

        match step {
            Some(step) => step.verify(context, &result).await.map(Some),
            None => Ok(Some(true)),
        }
    })
    .await;

    match verified {
        Ok(None) => Ok(()),
        Ok(Some(true)) => scarlett.finish(step_id, attempt).await.map(drop),
        Ok(Some(false)) => scarlett
            .decide_as(
                step_id,
                attempt,
                Decision::retry(),
                Some("Completion verification did not pass.".to_owned()),
                true,
                FailureCause::Decided,
            )
            .await
            .map(drop),
        Err(exception) => scarlett
            .decide_as(
                step_id,
                attempt,
                Decision::retry(),
                Some(describe(&exception)),
                true,
                FailureCause::Decided,
            )
            .await
            .map(drop),
    }
}
