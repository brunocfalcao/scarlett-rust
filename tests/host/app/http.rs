//! The host's HTTP boundary; all workflow execution stays in the engine.

use laravel::prelude::*;
use laravel::str::Uuid;
use scarlett::{Scarlett, WorkflowRecord};
use serde_json::{Value, json};

use super::LabConfig;
use super::quote;

pub fn routes(route: &mut Router) {
    route.get("/", home);
    route.get("/up", up);
    route.post("/examples", store);
    route.get("/examples/{workflow}", show);
}

async fn home() -> Json<Value> {
    Json(json!({ "application": "Scarlett test host", "tests_ui": "Pending design" }))
}

async fn up() -> StatusCode {
    StatusCode::OK
}

async fn store(Json(input): Json<Value>) -> laravel::Result<(StatusCode, Json<Value>)> {
    let lab = laravel::resolve::<LabConfig>().await?;
    let subtotal = match subtotal(&lab, &input)? {
        Ok(subtotal) => subtotal,
        Err(message) => {
            let body = json!({ "message": message, "errors": { "subtotal": [message] } });

            return Ok((StatusCode::UNPROCESSABLE_ENTITY, Json(body)));
        }
    };

    let workflow = Scarlett::resolve()
        .await?
        .start(quote::definition(&lab, subtotal)?)
        .await?;

    Ok((StatusCode::ACCEPTED, Json(json!({ "id": workflow.id.to_string() }))))
}

/// The subtotal as the arithmetic can take it, or the message that refuses it.
fn subtotal(lab: &LabConfig, input: &Value) -> laravel::Result<Result<i64, &'static str>> {
    const INTEGER: &str = "The subtotal must be an integer.";

    let subtotal = match input.get("subtotal") {
        None | Some(Value::Null) => return Ok(Err("The subtotal field is required.")),
        Some(Value::String(text)) if text.trim().is_empty() => {
            return Ok(Err("The subtotal field is required."));
        }
        Some(Value::Number(number)) => number.as_i64(),
        Some(Value::String(text)) => text.trim().parse::<i64>().ok(),
        Some(_) => None,
    };
    let Some(subtotal) = subtotal else {
        return Ok(Err(INTEGER));
    };
    if subtotal < 0 {
        return Ok(Err("The subtotal must be at least 0."));
    }
    if !quote::supports_subtotal(lab, subtotal)? {
        return Ok(Err("The subtotal exceeds the supported integer calculation range."));
    }

    Ok(Ok(subtotal))
}

async fn show(Params(id): Params<Uuid>) -> laravel::Result<(StatusCode, Json<Value>)> {
    let Some(workflow) = WorkflowRecord::find(id).await? else {
        return Ok((StatusCode::NOT_FOUND, Json(json!({ "message": "Not Found" }))));
    };

    let mut steps = workflow.steps().await?;
    steps.sort_by(|left, right| left.key.cmp(&right.key));
    let steps: Vec<Value> = steps
        .into_iter()
        .map(|step| {
            json!({
                "key": step.key,
                "state": step.state.to_string(),
                "failures": step.failures,
                "error": step.error,
                "started_at": step.started_at.map(|at| at.to_string()),
                "finished_at": step.finished_at.map(|at| at.to_string()),
                "result": if step.has_result { step.result } else { None },
            })
        })
        .collect();

    Ok((
        StatusCode::OK,
        Json(json!({ "id": workflow.id.to_string(), "status": workflow.status, "steps": steps })),
    ))
}
