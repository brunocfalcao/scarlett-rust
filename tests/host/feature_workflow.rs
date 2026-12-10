//! Port of scarlett.test tests/Feature/WorkflowTest.php.

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{ExecuteStep, Node, Scarlett, Workflow, WorkflowRecord};
use serde_json::Value;

use crate::app::LabConfig;
use crate::app::fixtures::FailingExample;
use crate::app::quote;
use crate::common::{QueryLog, status_of, step};
use crate::support;

fn rates(tax: i64, shipping: i64) -> LabConfig {
    LabConfig {
        tax_basis_points: json!(tax),
        shipping_basis_points: json!(shipping),
        ..LabConfig::default()
    }
}

fn doubled_tax() -> Application {
    support::configure(rates(2000, 750)).create()
}

fn smallest_rates() -> Application {
    support::configure(rates(1, 1)).create()
}

async fn admitted(app: &Application, subtotal: Value) -> String {
    let response = app.post("/examples").json(json!({ "subtotal": subtotal })).await;
    response.assert_status(202);

    response.json()["id"].as_str().unwrap().to_owned()
}

#[laravel::test(app = crate::support::create)]
async fn computes_a_synthetic_quote_through_parallel_adjustments_and_a_late_typed_join(
    _app: Application,
) -> laravel::Result<()> {
    let flow = Scarlett::resolve()
        .await?
        .start(quote::definition(&LabConfig::default(), 2000)?)
        .await?;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        step(flow.id, "total").await.result,
        Some(json!({ "subtotal": 2000, "tax": 200, "shipping": 100, "total": 2300 }))
    );

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn retains_configured_integer_truncation_for_uneven_adjustments(_app: Application) -> laravel::Result<()> {
    let flow = Scarlett::resolve()
        .await?
        .start(quote::definition(&LabConfig::default(), 15)?)
        .await?;

    assert_eq!(
        step(flow.id, "total").await.result,
        Some(json!({ "subtotal": 15, "tax": 1, "shipping": 0, "total": 16 }))
    );

    Ok(())
}

#[laravel::test(app = doubled_tax)]
async fn uses_the_configured_rates_for_validation_and_workflow_output(app: Application) -> laravel::Result<()> {
    let id = admitted(&app, json!("100")).await;

    app.get(format!("/examples/{id}"))
        .await
        .assert_ok()
        .assert_json_path("status", "completed")
        .assert_json_path(
            "steps.3.result",
            json!({ "subtotal": 100, "tax": 20, "shipping": 7, "total": 127 }),
        );

    Ok(())
}

#[laravel::test(app = smallest_rates)]
async fn rejects_final_total_overflow_when_each_adjustment_product_still_fits(app: Application) -> laravel::Result<()> {
    let lab = rates(1, 1);

    assert_eq!(
        quote::adjust(i64::MAX, 1),
        Some(i64::MAX / quote::BASIS_POINTS_PER_UNIT)
    );
    assert!(!quote::supports_subtotal(&lab, i64::MAX)?);
    app.post("/examples")
        .json(json!({ "subtotal": i64::MAX }))
        .await
        .assert_unprocessable();

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn validates_example_input_and_exposes_the_exact_queued_workflow(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();

    app.post("/examples")
        .json(json!({ "subtotal": "invalid" }))
        .await
        .assert_unprocessable();
    let id = admitted(&app, json!(0)).await;

    app.get(format!("/examples/{id}"))
        .await
        .assert_ok()
        .assert_json_path("id", id.as_str())
        .assert_json_path("status", "running")
        .assert_json_path("steps.0.state", "queued")
        .assert_json_path("steps.3.state", "pending");

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn rejects_subtotals_outside_integer_calculation_capacity_before_admission(
    app: Application,
) -> laravel::Result<()> {
    let [tax, shipping] = quote::configured_rates(&LabConfig::default())?;
    let maximum = i64::MAX / tax.max(shipping);

    app.post("/examples")
        .json(json!({ "subtotal": maximum + 1 }))
        .await
        .assert_unprocessable();
    app.post("/examples")
        .json(json!({ "subtotal": i64::MAX }))
        .await
        .assert_unprocessable();
    let id = admitted(&app, json!(maximum)).await;
    app.get(format!("/examples/{id}"))
        .await
        .assert_json_path("status", "completed");

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn rejects_missing_and_negative_subtotals_and_unknown_workflow_identities(
    app: Application,
) -> laravel::Result<()> {
    app.post("/examples").json(json!([])).await.assert_unprocessable();
    app.post("/examples")
        .json(json!({ "subtotal": -1 }))
        .await
        .assert_unprocessable();
    app.get(format!("/examples/{}", laravel::str::uuid()))
        .await
        .assert_not_found();

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn rejects_json_boolean_subtotals_while_accepting_integer_values(app: Application) -> laravel::Result<()> {
    app.post("/examples")
        .json(json!({ "subtotal": true }))
        .await
        .assert_unprocessable();
    app.post("/examples")
        .json(json!({ "subtotal": false }))
        .await
        .assert_unprocessable();
    app.post("/examples")
        .json(json!({ "subtotal": 1 }))
        .await
        .assert_status(202);
    app.post("/examples")
        .json(json!({ "subtotal": "1" }))
        .await
        .assert_status(202);
    let trimmed = admitted(&app, json!(" 10 ")).await;
    app.get(format!("/examples/{trimmed}"))
        .await
        .assert_ok()
        .assert_json_path("status", "completed")
        .assert_json_path("steps.3.result.subtotal", 10);
    app.post("/examples")
        .json(json!({ "subtotal": 1.5 }))
        .await
        .assert_unprocessable();

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn returns_not_found_before_querying_non_uuid_workflow_identities(app: Application) -> laravel::Result<()> {
    let log = QueryLog::install();

    log.start();
    app.get("/examples/not-a-uuid").await.assert_not_found();
    let queries = log.stop();
    assert_eq!(
        queries.iter().filter(|sql| sql.contains("scarlett_workflows")).count(),
        0,
        "{queries:?}"
    );

    log.start();
    app.get(format!("/examples/{}", laravel::str::uuid()))
        .await
        .assert_not_found();
    let queries = log.stop();
    assert!(
        queries.iter().any(|sql| sql.contains("scarlett_workflows")),
        "{queries:?}"
    );

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn exposes_persisted_failure_reasons_and_lifecycle_timestamps_for_local_diagnosis(
    app: Application,
) -> laravel::Result<()> {
    let flow = Scarlett::resolve()
        .await?
        .start(Workflow::new(vec![Node::of::<FailingExample>("failure")]))
        .await?;
    let failed = step(flow.id, "failure").await;

    app.get(format!("/examples/{}", flow.id))
        .await
        .assert_ok()
        .assert_json_path("status", "failed")
        .assert_json_path("steps.0.error", "Synthetic failure.")
        .assert_json_path("steps.0.state", "failed")
        .assert_json_path("steps.0.started_at", failed.started_at.unwrap().to_string())
        .assert_json_path("steps.0.finished_at", failed.finished_at.unwrap().to_string());

    Ok(())
}

#[laravel::test(app = crate::support::create)]
async fn holds_http_admitted_workflows_during_cooldown_until_reopen_releases_them(
    app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    let scarlett = Scarlett::resolve().await?;
    scarlett.cooldown().await?;

    let id = admitted(&app, json!(500)).await;
    let workflow_id = Uuid::parse_str(&id).unwrap();
    app.get(format!("/examples/{id}"))
        .await
        .assert_ok()
        .assert_json_path("status", "held")
        .assert_json_path("steps.0.state", "pending");
    assert_eq!(WorkflowRecord::find(workflow_id).await?.unwrap().started_at, None);
    fake.assert_nothing_pushed();

    scarlett.reopen().await?;

    app.get(format!("/examples/{id}"))
        .await
        .assert_ok()
        .assert_json_path("status", "running")
        .assert_json_path("steps.0.state", "queued");
    assert!(WorkflowRecord::find(workflow_id).await?.unwrap().started_at.is_some());
    assert_eq!(fake.pushed::<ExecuteStep>().len(), 1);

    Ok(())
}

fn rejects_invalid_configured_basis_point_rates_with_a_clear_exception(tax: Value, shipping: Value) {
    let lab = LabConfig {
        tax_basis_points: tax,
        shipping_basis_points: shipping,
        ..LabConfig::default()
    };

    let refused = quote::configured_rates(&lab).unwrap_err().to_string();

    assert!(refused.contains("basis_points"), "{refused}");
    assert!(refused.ends_with("must be a non-negative integer."), "{refused}");
}

#[test]
fn rejects_a_negative_configured_tax_rate_with_a_clear_exception() {
    rejects_invalid_configured_basis_point_rates_with_a_clear_exception(json!(-1), json!(500));
}

#[test]
fn rejects_a_negative_configured_shipping_rate_with_a_clear_exception() {
    rejects_invalid_configured_basis_point_rates_with_a_clear_exception(json!(1000), json!(-1));
}

#[test]
fn rejects_a_string_configured_tax_rate_with_a_clear_exception() {
    rejects_invalid_configured_basis_point_rates_with_a_clear_exception(json!("1000"), json!(500));
}

#[test]
fn rejects_a_null_configured_shipping_rate_with_a_clear_exception() {
    rejects_invalid_configured_basis_point_rates_with_a_clear_exception(json!(1000), Value::Null);
}

#[test]
fn rejects_a_boolean_configured_tax_rate_with_a_clear_exception() {
    rejects_invalid_configured_basis_point_rates_with_a_clear_exception(json!(true), json!(500));
}

#[test]
fn rejects_a_float_configured_shipping_rate_with_a_clear_exception() {
    rejects_invalid_configured_basis_point_rates_with_a_clear_exception(json!(1000), json!(5.5));
}

#[laravel::test(app = crate::support::create)]
async fn returns_null_instead_of_a_type_error_when_a_step_has_result_is_true_but_result_is_null(
    app: Application,
) -> laravel::Result<()> {
    let flow = Scarlett::resolve()
        .await?
        .start(quote::definition(&LabConfig::default(), 100)?)
        .await?;
    let workflow_id = flow.id;
    db::query!(
        "UPDATE scarlett_steps SET has_result = true, result = NULL WHERE workflow_id = {workflow_id} AND key = 'quote'"
    )
    .update()
    .await?;

    app.get(format!("/examples/{}", flow.id))
        .await
        .assert_ok()
        .assert_json_path("steps.0.key", "quote")
        .assert_json_path("steps.0.result", Value::Null);

    Ok(())
}
