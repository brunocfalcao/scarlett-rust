use laravel::db;
use laravel::str::Uuid;
use serde_json::{Map, Value, json};

use crate::Scarlett;
use crate::clock;
use crate::step::{Inputs, StepType};

/// The part of a step an argument snapshot belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Invocation {
    Build,
    Handle,
}

impl Invocation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Build => "build",
            Self::Handle => "handle",
        }
    }
}

/// What a step type takes, stored with each step when it is admitted. Nothing is built to learn it.
pub(crate) fn describe(step_type: &StepType) -> Value {
    let parameters = (step_type.parameters)().map(|parameters| {
        parameters
            .iter()
            .enumerate()
            .map(|(position, parameter)| {
                (
                    parameter.name.to_owned(),
                    json!({ "position": position, "optional": !parameter.required, "context": false }),
                )
            })
            .collect::<Map<String, Value>>()
    });

    json!({
        "build": { "parameters": parameters },
        "handle": { "parameters": { "context": { "position": 0, "optional": false, "context": true } }, "return_type": "json" },
    })
}

pub(crate) fn build_arguments(inputs: &Inputs) -> Value {
    Value::Object(
        inputs
            .0
            .iter()
            .map(|(name, value)| (name.clone(), json!({ "kind": "value", "payload": value })))
            .collect(),
    )
}

pub(crate) fn handle_arguments() -> Value {
    json!({ "context": { "kind": "context" } })
}

/// Store what an attempt is about to be invoked with. A newer attempt starts a fresh snapshot, and a
/// completed action keeps the snapshot of the attempt that completed it. Returns false when the
/// attempt no longer owns the step.
pub(crate) async fn record(
    scarlett: &Scarlett,
    step_id: Uuid,
    attempt: Uuid,
    invocation: Invocation,
    parameters: Value,
) -> laravel::Result<bool> {
    scarlett
        .while_current(step_id, attempt, move || {
            let parameters = parameters.clone();

            async move {
                let stored = db::query!("SELECT action_completed, arguments FROM scarlett_steps WHERE id = {step_id}")
                    .select_one_as::<(bool, Option<Value>)>()
                    .await?;
                let Some((false, stored)) = stored else {
                    return Ok(());
                };

                let owner = attempt.to_string();
                let mut snapshot = match stored {
                    Some(Value::Object(snapshot))
                        if snapshot.get("attempt").and_then(Value::as_str) == Some(owner.as_str()) =>
                    {
                        snapshot
                    }
                    _ => Map::from_iter([("attempt".to_owned(), Value::String(owner))]),
                };
                snapshot.insert(invocation.as_str().to_owned(), parameters);

                let snapshot = Value::Object(snapshot);
                let now = clock::now();
                db::query!("UPDATE scarlett_steps SET arguments = {snapshot}, updated_at = {now} WHERE id = {step_id}")
                    .update()
                    .await?;

                Ok(())
            }
        })
        .await
}
