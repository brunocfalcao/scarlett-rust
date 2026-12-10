//! Port of tests/Feature/ExtensionTest.php. Results and inputs are plain JSON, so the PHP payload
//! codec cases map to round trips through storage (see PARITY.md).

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{Context, Inputs, Node, Outcome, Parameter, Scarlett, Step, StepState, Workflow, async_trait};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::common::*;

#[derive(Deserialize)]
struct Amount {
    minor_units: i64,
}

/// Takes a structured amount from an earlier step and a whole-number multiplier.
struct Typed {
    amount: Amount,
    multiplier: i64,
}

#[async_trait]
impl Step for Typed {
    const NAME: &'static str = "typed";

    fn parameters() -> Option<Vec<Parameter>> {
        Some(vec![Parameter::required("amount"), Parameter::optional("multiplier")])
    }

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            amount: inputs.get("amount")?,
            multiplier: inputs.optional("multiplier")?.unwrap_or(1),
        })
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::log(context.workflow_id, "received", json!(self.amount.minor_units));

        Ok(Outcome::Value(
            json!({ "minor_units": self.amount.minor_units * self.multiplier }),
        ))
    }
}

fn local() -> Scarlett {
    provider().step::<Typed>().build()
}

fn echo(key: &str) -> Node {
    Node::of::<Echo>(key)
}

#[laravel::test(app = crate::common::create)]
async fn round_trips_false_zero_null_empty_nested_values_dates_and_structured_values(
    _app: Application,
) -> laravel::Result<()> {
    let scarlett = Scarlett::resolve().await?;
    let values = json!([false, 0, null, [], { "x": [{ "minor_units": 123 }, "2026-01-01T01:02:03+02:00"] }]);

    let flow = scarlett
        .start(Workflow::new(vec![echo("values").input("value", values.clone())]))
        .await?;

    assert_eq!(status_of(flow.id).await, "completed");
    let stored = step(flow.id, "values").await.result.unwrap();
    assert_eq!(stored, values);
    assert_eq!(stored[4]["x"][0]["minor_units"], json!(123));
    assert_eq!(stored[4]["x"][1], json!("2026-01-01T01:02:03+02:00"));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn applies_success_to_progression_and_retention(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = local();

    let flow = scarlett
        .start(Workflow::new(vec![
            echo("approved").input("value", json!({ "minor_units": 123 })),
            Node::of::<Typed>("typed")
                .stage(1)
                .input_from("amount", "approved")
                .input("multiplier", 2),
        ]))
        .await?;
    assert_eq!(
        states_of(flow.id).await,
        states([("approved", "queued"), ("typed", "pending")])
    );
    assert!(!scarlett.archive(flow.id).await?);

    run_step(&scarlett, flow.id, "approved").await;
    assert_eq!(
        states_of(flow.id).await,
        states([("approved", "completed"), ("typed", "queued")])
    );

    run_step(&scarlett, flow.id, "typed").await;
    assert_eq!(probe::entries(flow.id, "received"), vec![json!(123)]);
    assert_eq!(step(flow.id, "typed").await.result, Some(json!({ "minor_units": 246 })));
    assert_eq!(status_of(flow.id).await, "completed");
    assert!(scarlett.archive(flow.id).await?);
    assert!(workflow(flow.id).await.archived_at.is_some());

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn fails_an_absent_predecessor_result_rather_than_inventing_a_value(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            controlled("a", "skip"),
            echo("b").stage(1).input_from("value", "a"),
        ]))
        .await?;
    run_step(&scarlett, flow.id, "a").await;
    run_step(&scarlett, flow.id, "b").await;

    assert_eq!(states_of(flow.id).await, states([("a", "skipped"), ("b", "failed")]));
    assert_eq!(
        step(flow.id, "b").await.error.as_deref(),
        Some("Step a did not produce a result.")
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_coercion_of_persisted_inputs_into_incompatible_scalar_types(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = local();

    for (name, amount, multiplier) in [
        ("text multiplier", json!({ "minor_units": 2 }), json!("3")),
        ("fractional multiplier", json!({ "minor_units": 2 }), json!(1.5)),
        ("text amount", json!("2"), json!(3)),
    ] {
        let flow = scarlett
            .start(Workflow::new(vec![
                Node::of::<Typed>("typed")
                    .input("amount", amount)
                    .input("multiplier", multiplier),
            ]))
            .await?;
        run_step(&scarlett, flow.id, "typed").await;

        let typed = step(flow.id, "typed").await;
        assert_eq!(typed.state, StepState::Failed, "{name}");
        assert_eq!(typed.failures, 0, "{name}");
        assert!(
            typed.error.as_deref().unwrap().starts_with("Invalid input "),
            "{name}: {:?}",
            typed.error
        );
        assert!(probe::entries(flow.id, "received").is_empty(), "{name}");
    }

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn preserves_floating_point_types_through_the_persisted_json_representation(
    _app: Application,
) -> laravel::Result<()> {
    let scarlett = Scarlett::resolve().await?;
    let numbers = json!([1.0, 0.0, 1]);

    let flow = scarlett
        .start(Workflow::new(vec![echo("numbers").input("value", numbers.clone())]))
        .await?;

    let stored: Value = step(flow.id, "numbers").await.result.unwrap();
    assert_eq!(stored, numbers);
    assert!(stored[0].is_f64() && stored[1].is_f64() && stored[2].is_i64());
    assert_eq!(stored.to_string(), "[1.0,0.0,1]");

    Ok(())
}
