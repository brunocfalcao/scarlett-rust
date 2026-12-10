//! Port of tests/Feature/ValidationAndEncodingTest.php. Values are plain JSON here: the PHP payload
//! codec, its mappers, enums and model references have no counterpart (see PARITY.md).

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{
    Context, Inputs, InvalidArgument, MAX_JSON_DEPTH, Node, Outcome, Scarlett, Step, StepState, Subject, SubjectSlot,
    Workflow, async_trait,
};
use serde_json::{Value, json};

use crate::common::*;

fn echo(key: &str) -> Node {
    Node::of::<Echo>(key)
}

fn nest(levels: usize) -> Value {
    (0..levels).fold(json!("leaf"), |value, _| json!([value]))
}

/// Returns a result nested as deeply as its input says.
struct DeepResult(usize);

#[async_trait]
impl Step for DeepResult {
    const NAME: &'static str = "deep-result";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(inputs.get("levels")?))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "deep-actions");

        Ok(Outcome::Value(nest(self.0)))
    }
}

fn local() -> Scarlett {
    provider().step::<DeepResult>().build()
}

#[test]
fn rejects_malformed_workflow_definitions() {
    let cases: Vec<(&str, Workflow, &str)> = vec![
        (
            "empty nodes",
            Workflow::new(Vec::new()),
            "A workflow needs at least one step.",
        ),
        (
            "empty key",
            Workflow::new(vec![echo("")]),
            "Each step needs a non-empty identity.",
        ),
        (
            "unregistered step",
            Workflow::new(vec![Node::new("a", "std-class")]),
            "std-class must be a registered Scarlett step.",
        ),
        (
            "parent and rescues together",
            Workflow::new(vec![echo("root"), echo("child").parent("root").rescues("root")]),
            "A recovery root cannot also have a parent.",
        ),
        (
            "unknown parent",
            Workflow::new(vec![echo("a").parent("missing")]),
            "Unknown ancestor: missing",
        ),
        (
            "unknown rescues",
            Workflow::new(vec![echo("a").rescues("missing")]),
            "Unknown ancestor: missing",
        ),
        (
            "rescues cycle",
            Workflow::new(vec![echo("a").rescues("b"), echo("b").rescues("a")]),
            "Cycle in workflow ancestry.",
        ),
        (
            "self parent",
            Workflow::new(vec![echo("a").parent("a")]),
            "Cycle in workflow ancestry.",
        ),
    ];

    for (name, definition, message) in cases {
        let error = definition.validate(&scarlett()).unwrap_err();
        assert!(error.is::<InvalidArgument>(), "{name}");
        assert_eq!(error.to_string(), message, "{name}");
    }
}

#[test]
fn rejects_empty_subject_and_subject_slot_identities() {
    for (subject_type, subject_id) in [("", "1"), ("doc", ""), ("", "")] {
        let subject = Subject::new(subject_type, subject_id).unwrap_err();
        assert!(subject.is::<InvalidArgument>());
        assert_eq!(subject.to_string(), "A subject requires non-empty UTF-8 identities.");

        let slot = SubjectSlot::new(subject_type, subject_id, "current").unwrap_err();
        assert!(slot.is::<InvalidArgument>());
        assert_eq!(slot.to_string(), "A subject slot requires non-empty UTF-8 identities.");
    }

    assert!(Subject::new("doc", "1").is_ok());
}

#[test]
fn rejects_an_empty_subject_slot_name() {
    let error = SubjectSlot::new("doc", "1", "").unwrap_err();

    assert!(error.is::<InvalidArgument>());
    assert_eq!(error.to_string(), "A subject slot requires non-empty UTF-8 identities.");
    assert!(SubjectSlot::new("doc", "1", "名前").is_ok());
}

#[laravel::test(app = crate::common::create)]
async fn stores_valid_utf8_strings_and_keys_unchanged(_app: Application) -> laravel::Result<()> {
    let scarlett = Scarlett::resolve().await?;
    let value =
        json!({ "名前": "café", "nested": [{ "label": "naïve" }], "emoji": "\u{1F980}", "empty": "", "nothing": null });

    let flow = scarlett
        .start(Workflow::new(vec![echo("text").input("value", value.clone())]).metadata(value.clone()))
        .await?;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step(flow.id, "text").await.result, Some(value.clone()));
    assert_eq!(workflow(flow.id).await.metadata, Some(value));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn stores_nesting_up_to_the_readable_depth_limit_and_refuses_one_level_beyond_it(
    app: Application,
) -> laravel::Result<()> {
    let fake = queue::fake();
    app.freeze_second();
    let scarlett = local();
    let deepest = nest(MAX_JSON_DEPTH);

    let flow = scarlett
        .start(Workflow::new(vec![echo("deep").input("value", deepest.clone())]).metadata(deepest.clone()))
        .await?;
    run_step(&scarlett, flow.id, "deep").await;

    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step(flow.id, "deep").await.result, Some(deepest.clone()));
    assert_eq!(workflow(flow.id).await.metadata, Some(deepest));

    let pushed = fake.pushed::<scarlett::ExecuteStep>().len();
    let too_deep = nest(MAX_JSON_DEPTH + 1);

    let input = scarlett
        .start(Workflow::new(vec![echo("deep").input("value", too_deep.clone())]))
        .await
        .unwrap_err();
    assert!(input.is::<InvalidArgument>());
    assert_eq!(input.to_string(), "Input value of deep is nested too deeply to store.");

    let metadata = scarlett
        .start(Workflow::new(vec![echo("deep")]).metadata(too_deep.clone()))
        .await
        .unwrap_err();
    assert!(metadata.is::<InvalidArgument>());
    assert_eq!(metadata.to_string(), "Workflow metadata is nested too deeply to store.");
    assert_eq!(fake.pushed::<scarlett::ExecuteStep>().len(), pushed);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn fails_an_unstorable_successful_action_without_invoking_it_again(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = local();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<DeepResult>("invalid").input("levels", MAX_JSON_DEPTH + 1),
            Node::of::<DeepResult>("limit").input("levels", MAX_JSON_DEPTH),
            ok("healthy"),
            controlled("throws", "throw"),
        ]))
        .await?;
    let id = flow.id;
    assert_eq!(
        states_of(id).await,
        states([
            ("healthy", "queued"),
            ("invalid", "queued"),
            ("limit", "queued"),
            ("throws", "queued")
        ])
    );

    for key in ["invalid", "limit", "healthy", "throws"] {
        run_step(&scarlett, id, key).await;
    }
    run_step(&scarlett, id, "invalid").await;

    assert_eq!(
        states_of(id).await,
        states([
            ("healthy", "completed"),
            ("invalid", "failed"),
            ("limit", "completed"),
            ("throws", "queued")
        ])
    );
    assert_eq!(probe::count(id, "deep-actions"), 2);
    assert_eq!(
        probe::counts(id, "action:"),
        [("healthy".to_owned(), 1), ("throws".to_owned(), 1)].into()
    );

    let invalid = step(id, "invalid").await;
    assert_eq!(invalid.state, StepState::Failed);
    assert_eq!(invalid.failures, 0);
    assert!(!invalid.has_result);
    assert_eq!(
        invalid.error.as_deref(),
        Some("The step result is nested too deeply to store.")
    );
    assert_eq!(step(id, "limit").await.result, Some(nest(MAX_JSON_DEPTH)));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn refuses_a_direct_save_of_a_result_that_could_not_be_read_back(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("direct")])).await?;
    let direct = step(flow.id, "direct").await;
    let attempt = direct.attempt.unwrap();
    scarlett.claim(direct.id, attempt).await?;

    let error = scarlett
        .save_action(direct.id, attempt, nest(MAX_JSON_DEPTH + 1))
        .await
        .unwrap_err();
    assert!(error.is::<InvalidArgument>());
    assert!(!step(flow.id, "direct").await.action_completed);

    assert!(scarlett.save_action(direct.id, attempt, nest(MAX_JSON_DEPTH)).await?);
    assert!(scarlett.finish(direct.id, attempt).await?);
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}
