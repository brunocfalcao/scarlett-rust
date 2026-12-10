//! Port of tests/Feature/DefinitionTest.php. Input types are checked when a step is built from its
//! JSON inputs, not by reflection at admission (see PARITY.md).

use std::collections::BTreeMap;

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{InvalidArgument, Node, StepState, Workflow};
use serde_json::{Value, json};

use crate::common::*;

fn echo(key: &str) -> Node {
    Node::of::<Echo>(key)
}

fn refusal(definition: Workflow) -> String {
    let error = definition.validate(&scarlett()).unwrap_err();
    assert!(error.is::<InvalidArgument>(), "{error}");

    error.to_string()
}

#[test]
fn rejects_duplicate_identities_before_any_work_can_be_registered() {
    assert_eq!(
        refusal(Workflow::new(vec![echo("same"), echo("same")])),
        "Duplicate step identity: same"
    );
}

#[test]
fn rejects_parent_cycles_without_instantiating_business_steps() {
    assert_eq!(
        refusal(Workflow::new(vec![echo("a").parent("b"), echo("b").parent("a")])),
        "Cycle in workflow ancestry."
    );
}

#[test]
fn accepts_sequence_and_parallel_definitions() {
    let flow = Workflow::new(vec![echo("a"), echo("b"), echo("c").stage(1)]);

    flow.validate(&scarlett()).unwrap();
    assert_eq!(
        flow.nodes.iter().map(|node| node.key.as_str()).collect::<Vec<_>>(),
        vec!["a", "b", "c"]
    );
}

#[laravel::test(app = crate::common::create)]
async fn rejects_a_missing_required_binding_before_persisting_the_workflow(_app: Application) -> laravel::Result<()> {
    let fake = queue::fake();

    let error = scarlett()
        .start(Workflow::new(vec![Node::of::<Controlled>("typed")]))
        .await
        .unwrap_err();

    assert!(error.is::<InvalidArgument>());
    assert_eq!(error.to_string(), "Missing input name for typed.");
    fake.assert_nothing_pushed();

    Ok(())
}

#[test]
fn rejects_misspelled_bindings_instead_of_silently_ignoring_them() {
    assert_eq!(
        refusal(Workflow::new(vec![echo("echo").input("valuue", 1)])),
        "Unknown input valuue for echo."
    );
}

#[test]
fn validates_the_key_storage_boundary_before_admitting_work() {
    Workflow::new(vec![echo(&"é".repeat(255))])
        .validate(&scarlett())
        .unwrap();

    assert_eq!(
        refusal(Workflow::new(vec![echo(&"é".repeat(256))])),
        "step identity exceeds the storage length limit."
    );
}

#[test]
fn rejects_oversized_bounded_workflow_strings_before_admission() {
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid").queue("q".repeat(256))])),
        "queue exceeds the storage length limit."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid").connection("c".repeat(256))])),
        "connection exceeds the storage length limit."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid")]).for_subject("t".repeat(256), "1")),
        "subject type exceeds the storage length limit."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid")]).for_subject("order", "i".repeat(256))),
        "subject identifier exceeds the storage length limit."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid").parent("p".repeat(256))])),
        "parent identity exceeds the storage length limit."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("")])),
        "Each step needs a non-empty identity."
    );
}

#[test]
fn rejects_empty_routing_names_and_unencodable_metadata_before_admission() {
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid").queue("")])),
        "queue must not be empty."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid").connection("")])),
        "connection must not be empty."
    );

    for metadata in [json!("text"), json!(7), json!(true), Value::Null] {
        assert_eq!(
            refusal(Workflow::new(vec![echo("valid")]).metadata(metadata)),
            "Workflow metadata accepts JSON values only."
        );
    }
}

#[test]
fn accepts_a_one_character_queue_and_connection_and_json_safe_metadata() {
    Workflow::new(vec![echo("valid").queue("q").connection("c")])
        .metadata(json!({ "note": "café", "count": 2 }))
        .validate(&scarlett())
        .unwrap();
    Workflow::new(vec![echo("valid")])
        .metadata(json!(["list", 1]))
        .validate(&scarlett())
        .unwrap();
}

#[test]
fn reports_the_first_invalid_part_of_a_definition_in_its_documented_order() {
    let mut half_subject = Workflow::new(vec![Node::new("valid", "not-registered")]);
    half_subject.subject_type = Some("order".to_owned());
    assert_eq!(
        refusal(half_subject),
        "A workflow subject requires both its type and its identifier."
    );

    assert_eq!(
        refusal(
            Workflow::new(vec![echo("valid")])
                .for_subject("t".repeat(256), "1")
                .metadata(json!("bad"))
        ),
        "subject type exceeds the storage length limit."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("")]).metadata(json!("bad"))),
        "Workflow metadata accepts JSON values only."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("a").parent("missing"), echo("a")])),
        "Duplicate step identity: a"
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("a").parent("missing")])),
        "Unknown ancestor: missing"
    );
    assert_eq!(
        refusal(Workflow::new(vec![Node::new("valid", "not-registered")])),
        "not-registered must be a registered Scarlett step."
    );
    assert_eq!(
        refusal(Workflow::new(vec![echo("valid")]).for_subject("order", "")),
        "Workflow subject values must not be empty."
    );
    assert_eq!(
        refusal(Workflow::new(Vec::new())),
        "A workflow needs at least one step."
    );
    assert_eq!(
        refusal(Workflow::new(vec![
            echo("owner"),
            echo("parent"),
            echo("both").parent("parent").rescues("owner")
        ])),
        "A recovery root cannot also have a parent."
    );
}

#[laravel::test(app = crate::common::create)]
async fn fails_an_incompatible_literal_input_without_running_the_action(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Controlled>("invalid").input("name", 123),
            ok("after").stage(1),
        ]))
        .await?;
    assert!(probe::entries(flow.id, "constructed").is_empty());

    run_step(&scarlett, flow.id, "invalid").await;

    let invalid = step(flow.id, "invalid").await;
    assert_eq!(invalid.state, StepState::Failed);
    assert_eq!(invalid.failures, 0);
    assert!(
        invalid.error.as_deref().unwrap().starts_with("Invalid input name:"),
        "{:?}",
        invalid.error
    );
    assert!(probe::entries(flow.id, "constructed").is_empty());
    assert!(probe::counts(flow.id, "action:").is_empty());
    assert_eq!(
        states_of(flow.id).await,
        states([("after", "cancelled"), ("invalid", "failed")])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn preserves_number_nullable_boolean_and_list_literal_types_through_execution(
    _app: Application,
) -> laravel::Result<()> {
    // No queue fake: the workflow runs through the real jobs on the sync queue.
    let scarlett = scarlett::Scarlett::resolve().await?;

    for literals in [
        json!([0, "", false, []]),
        json!([1.0, null, true, [0, 2]]),
        json!({ "nested": { "deep": [1.5, -3, "é"] } }),
    ] {
        let flow = scarlett
            .start(Workflow::new(vec![echo("types").input("value", literals.clone())]))
            .await?;

        assert_eq!(status_of(flow.id).await, "completed");
        let result = step(flow.id, "types").await.result.unwrap();
        assert_eq!(result, literals);
        assert_eq!(result.to_string(), literals.to_string());
    }

    Ok(())
}

#[test]
fn validates_long_ancestry_chains_and_still_rejects_a_cycle_reached_after_acyclic_siblings_were_verified() {
    let mut chain = vec![echo("n0")];
    for index in 1..400 {
        chain.push(echo(&format!("n{index}")).parent(format!("n{}", index - 1)));
    }
    chain.push(echo("sibling").parent("n399"));
    Workflow::new(chain).validate(&scarlett()).unwrap();

    let cycle = vec![
        echo("root"),
        echo("ok").parent("root"),
        echo("loop-a").parent("loop-b"),
        echo("loop-b").parent("loop-a"),
        echo("enters").parent("loop-a"),
    ];
    assert_eq!(refusal(Workflow::new(cycle)), "Cycle in workflow ancestry.");
}

#[laravel::test(app = crate::common::create)]
async fn stores_the_earlier_stage_sibling_prerequisites_of_fanouts_child_groups_and_rescue_groups(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let fan = ["fan0", "fan1", "fan2", "fan3", "fan4", "fan5"];
    let mut nodes: Vec<Node> = fan.iter().map(|key| echo(key)).collect();
    nodes.push(echo("join").stage(1));
    nodes.push(echo("after").stage(2));
    nodes.push(echo("child-a").parent("fan0"));
    nodes.push(echo("child-b").stage(1).parent("fan0"));
    nodes.push(echo("other-child").stage(1).parent("fan1"));
    nodes.push(echo("rescue").rescues("join"));
    nodes.push(echo("rescue-late").stage(1).rescues("join"));

    let flow = scarlett.start(Workflow::new(nodes)).await?;
    let stored: BTreeMap<String, Value> = scarlett::StepRecord::for_workflow(flow.id)
        .await?
        .into_iter()
        .map(|step| (step.key.clone(), serde_json::to_value(&step.dependencies).unwrap()))
        .collect();

    let mut expected: BTreeMap<String, Value> = fan.iter().map(|key| ((*key).to_owned(), json!([]))).collect();
    expected.insert("join".to_owned(), json!(fan));
    expected.insert(
        "after".to_owned(),
        json!(["fan0", "fan1", "fan2", "fan3", "fan4", "fan5", "join"]),
    );
    expected.insert("child-a".to_owned(), json!([]));
    expected.insert("child-b".to_owned(), json!(["child-a"]));
    expected.insert("other-child".to_owned(), json!([]));
    expected.insert("rescue".to_owned(), json!([]));
    expected.insert("rescue-late".to_owned(), json!(["rescue"]));

    assert_eq!(stored, expected);

    Ok(())
}
