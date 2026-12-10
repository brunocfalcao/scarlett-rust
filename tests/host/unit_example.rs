//! Port of scarlett.test tests/Unit/ExampleTest.php. PHP maps the quote through a payload mapper;
//! here the quote is a serde type, so the same contract is its JSON shape.

use serde_json::{Value, json};

use crate::app::quote::Quote;

fn preserves_the_subtotal_through_the_synthetic_quote_payload_contract(subtotal: i64) {
    let persisted: Value = serde_json::from_str(&serde_json::to_string(&Quote { subtotal }.encode()).unwrap()).unwrap();

    assert_eq!(Quote::decode(persisted).unwrap().subtotal, subtotal);
}

#[test]
fn preserves_a_zero_subtotal_through_the_synthetic_quote_payload_contract() {
    preserves_the_subtotal_through_the_synthetic_quote_payload_contract(0);
}

#[test]
fn preserves_the_largest_subtotal_through_the_synthetic_quote_payload_contract() {
    preserves_the_subtotal_through_the_synthetic_quote_payload_contract(i64::MAX);
}

fn rejects_a_malformed_quote_payload(payload: Value) {
    let refused = Quote::decode(payload).unwrap_err();

    assert_eq!(
        refused.to_string(),
        "A quote payload must be an object with an integer subtotal."
    );
}

#[test]
fn rejects_a_null_quote_payload() {
    rejects_a_malformed_quote_payload(Value::Null);
}

#[test]
fn rejects_a_scalar_quote_payload() {
    rejects_a_malformed_quote_payload(json!(100));
}

#[test]
fn rejects_a_quote_payload_with_a_missing_subtotal() {
    rejects_a_malformed_quote_payload(json!({}));
}

#[test]
fn rejects_a_quote_payload_with_a_string_subtotal() {
    rejects_a_malformed_quote_payload(json!({ "subtotal": "100" }));
}

#[test]
fn rejects_a_quote_payload_with_a_bool_subtotal() {
    rejects_a_malformed_quote_payload(json!({ "subtotal": true }));
}

#[test]
fn rejects_a_quote_payload_with_a_float_subtotal() {
    rejects_a_malformed_quote_payload(json!({ "subtotal": 1.5 }));
}

#[test]
fn rejects_objects_of_another_shape_as_quote_payloads() {
    rejects_a_malformed_quote_payload(json!({ "subtotal": 100, "currency": "CHF" }));
    rejects_a_malformed_quote_payload(json!(["subtotal", 100]));
}
