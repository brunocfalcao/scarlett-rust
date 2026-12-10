//! One typed result, two parallel adjustments and a final sequential join.

use scarlett::{Context, Inputs, InvalidArgument, Node, Outcome, Step, Workflow, async_trait};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::LabConfig;

pub const BASIS_POINTS_PER_UNIT: i64 = 10_000;

/// A synthetic subtotal carried between steps as a stable JSON shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quote {
    pub subtotal: i64,
}

impl Quote {
    pub fn encode(self) -> Value {
        json!({ "subtotal": self.subtotal })
    }

    pub fn decode(payload: Value) -> Result<Self, InvalidArgument> {
        serde_json::from_value(payload)
            .map_err(|_| InvalidArgument("A quote payload must be an object with an integer subtotal.".to_owned()))
    }
}

pub fn configured_rates(lab: &LabConfig) -> Result<[i64; 2], InvalidArgument> {
    let rate = |key: &str, value: &Value| {
        value
            .as_i64()
            .filter(|rate| *rate >= 0 && value.is_i64())
            .ok_or_else(|| InvalidArgument(format!("Configured scarlett-lab.{key} must be a non-negative integer.")))
    };

    Ok([
        rate("tax_basis_points", &lab.tax_basis_points)?,
        rate("shipping_basis_points", &lab.shipping_basis_points)?,
    ])
}

/// The adjustment in whole units; fractions are cut off. `None` when the product leaves the range.
pub fn adjust(subtotal: i64, basis_points: i64) -> Option<i64> {
    subtotal
        .checked_mul(basis_points)
        .map(|product| product / BASIS_POINTS_PER_UNIT)
}

pub fn total(subtotal: i64, adjustments: &[i64]) -> Option<i64> {
    adjustments
        .iter()
        .try_fold(subtotal, |total, adjustment| total.checked_add(*adjustment))
}

pub fn supports_subtotal(lab: &LabConfig, subtotal: i64) -> Result<bool, InvalidArgument> {
    let mut adjustments = Vec::new();
    for rate in configured_rates(lab)? {
        match adjust(subtotal, rate) {
            Some(adjustment) => adjustments.push(adjustment),
            None => return Ok(false),
        }
    }

    Ok(total(subtotal, &adjustments).is_some())
}

pub fn definition(lab: &LabConfig, subtotal: i64) -> Result<Workflow, InvalidArgument> {
    let [tax, shipping] = configured_rates(lab)?;

    Ok(Workflow::new(vec![
        Node::of::<CreateQuote>("quote").input("subtotal", subtotal),
        Node::of::<CalculateAdjustment>("tax")
            .stage(1)
            .input_from("quote", "quote")
            .input("basisPoints", tax),
        Node::of::<CalculateAdjustment>("shipping")
            .stage(1)
            .input_from("quote", "quote")
            .input("basisPoints", shipping),
        Node::of::<FinalizeQuote>("total")
            .stage(2)
            .input_from("quote", "quote")
            .input_from("tax", "tax")
            .input_from("shipping", "shipping"),
    ]))
}

pub struct CreateQuote {
    subtotal: i64,
}

#[async_trait]
impl Step for CreateQuote {
    const NAME: &'static str = "create-quote";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            subtotal: inputs.get("subtotal")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::value(
            Quote {
                subtotal: self.subtotal,
            }
            .encode(),
        ))
    }
}

pub struct CalculateAdjustment {
    quote: Quote,
    basis_points: i64,
}

#[async_trait]
impl Step for CalculateAdjustment {
    const NAME: &'static str = "calculate-adjustment";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            quote: inputs.get("quote")?,
            basis_points: inputs.get("basisPoints")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        let adjustment = adjust(self.quote.subtotal, self.basis_points)
            .ok_or_else(|| laravel::Error::msg("The adjustment exceeds the supported integer calculation range."))?;

        Ok(Outcome::value(adjustment))
    }
}

pub struct FinalizeQuote {
    quote: Quote,
    tax: i64,
    shipping: i64,
}

#[async_trait]
impl Step for FinalizeQuote {
    const NAME: &'static str = "finalize-quote";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            quote: inputs.get("quote")?,
            tax: inputs.get("tax")?,
            shipping: inputs.get("shipping")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        let total = total(self.quote.subtotal, &[self.tax, self.shipping])
            .ok_or_else(|| laravel::Error::msg("The total exceeds the supported integer calculation range."))?;

        Ok(Outcome::value(
            json!({ "subtotal": self.quote.subtotal, "tax": self.tax, "shipping": self.shipping, "total": total }),
        ))
    }
}

/// Returns the workflow token so the load harness can verify every descendant result exactly.
pub struct StressStep {
    value: String,
}

#[async_trait]
impl Step for StressStep {
    const NAME: &'static str = "stress";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            value: inputs.get("value")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::value(self.value.clone()))
    }
}
