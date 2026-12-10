use std::collections::HashMap;

use laravel::db;
use serde_json::{Map, Value};

use crate::error::{RecordNotFound, invalid};
use crate::records::StepRecord;
use crate::step::Inputs;

/// Turn a step's stored bindings into values: literals as stored, results from the steps they name.
pub(crate) async fn resolve(step: &StepRecord) -> laravel::Result<Inputs> {
    let Some(bindings) = step.inputs.as_object() else {
        return Ok(Inputs::default());
    };

    let sources = result_sources(step, bindings).await?;
    let mut resolved = Map::new();

    for (name, binding) in bindings {
        let value = match binding.get("kind").and_then(Value::as_str) {
            Some("result") => {
                let key = binding.get("step").and_then(Value::as_str).unwrap_or_default();
                let (has_result, result) = sources.get(key).ok_or(RecordNotFound("StepRecord"))?;

                if !has_result {
                    return Err(invalid(format!("Step {key} did not produce a result.")));
                }

                result.clone()
            }
            Some("literal") => binding.get("payload").cloned().unwrap_or(Value::Null),
            _ => return Err(invalid("Unknown input binding.")),
        };

        resolved.insert(name.clone(), value);
    }

    Ok(Inputs(resolved))
}

async fn result_sources(
    step: &StepRecord,
    bindings: &Map<String, Value>,
) -> laravel::Result<HashMap<String, (bool, Value)>> {
    let mut keys: Vec<&str> = bindings
        .values()
        .filter(|binding| binding.get("kind").and_then(Value::as_str) == Some("result"))
        .filter_map(|binding| binding.get("step").and_then(Value::as_str))
        .collect();
    keys.sort_unstable();
    keys.dedup();

    if keys.is_empty() {
        return Ok(HashMap::new());
    }

    let workflow_id = step.workflow_id;
    let rows = db::query!(
        "SELECT key, has_result, result FROM scarlett_steps WHERE workflow_id = {workflow_id} AND key IN ({...keys})"
    )
    .select_as::<(String, bool, Option<Value>)>()
    .await?;

    Ok(rows
        .into_iter()
        .map(|(key, has_result, result)| (key, (has_result, result.unwrap_or(Value::Null))))
        .collect())
}
