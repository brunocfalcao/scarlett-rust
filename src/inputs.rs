use std::collections::HashMap;

use laravel::db::{self, col};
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

    let keys: Vec<String> = keys.into_iter().map(str::to_owned).collect();
    let rows: Vec<(String, bool, Option<Value>)> = db::table("scarlett_steps")
        .select(["key", "has_result", "result"])
        .filter(col("workflow_id").eq(step.workflow_id) & col("key").is_in(keys))
        .get()
        .await?;

    Ok(rows
        .into_iter()
        .map(|(key, has_result, result)| (key, (has_result, result.unwrap_or(Value::Null))))
        .collect())
}
