//! Background work that is one step: the port of Friday's BackgroundWork, with no PHP Scarlett
//! counterpart. See PARITY.md.

use laravel::queue;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::work::{self, ARGUMENTS};
use scarlett::{
    Context, ExecutionOptions, Input, Inputs, Node, Outcome, Scarlett, Step, StepRecord, StepState, Work, Workflow,
    WorkflowRecord, async_trait, clock,
};
use serde_json::{Value, json};

use crate::common::*;

fn in_seconds(seconds: i64) -> Timestamp {
    Timestamp::from_microsecond(clock::now().as_microsecond() + seconds * 1_000_000).unwrap()
}

/// Returns the results of its Echo siblings, to show what a step sees of the steps beside it.
struct Gather;

#[async_trait]
impl Step for Gather {
    const NAME: &'static str = "gather";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        let results = work::sibling_results::<Echo>(context).await?;

        Ok(Outcome::Value(json!(results)))
    }
}

/// Returns the arguments it was started with.
struct Arguments(Value);

#[async_trait]
impl Step for Arguments {
    const NAME: &'static str = "arguments";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(inputs.raw(ARGUMENTS).cloned().unwrap_or(Value::Null)))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(self.0.clone()))
    }
}

/// Returns its `value` input and accepts any other input beside it.
struct Loose(Value);

#[async_trait]
impl Step for Loose {
    const NAME: &'static str = "loose";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(inputs.raw("value").cloned().unwrap_or(Value::Null)))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(self.0.clone()))
    }
}

fn engine_with_work() -> Scarlett {
    provider().step::<Gather>().step::<Arguments>().step::<Loose>().build()
}

async fn only_step(flow: &WorkflowRecord) -> StepRecord {
    let mut steps = flow.steps().await.unwrap();
    assert_eq!(steps.len(), 1, "single-step work is one step");

    steps.remove(0)
}

// ---------------------------------------------------------------------------------------------
// Starting one step
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn starts_one_step_as_a_workflow_of_its_own(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine_with_work();

    let flow = Work::of::<Arguments>("import").start(&scarlett).await?;
    let step = only_step(&flow).await;

    assert_eq!(flow.status, "running");
    assert_eq!((flow.subject_type.clone(), flow.subject_id.clone()), (None, None));
    assert_eq!(flow.metadata, Some(json!({})));
    assert_eq!((flow.title.clone(), flow.description.clone()), (None, None));
    assert_eq!(
        (step.key.as_str(), step.class.as_str(), step.state),
        ("import", "arguments", StepState::Queued)
    );
    assert_eq!(
        (step.queue.as_str(), step.connection.clone(), step.priority),
        ("scarlett", None, 0)
    );
    assert_eq!(
        (step.parent_key.clone(), step.not_before, step.title.clone()),
        (None, None, None)
    );
    assert_eq!(step.inputs, json!({}));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn hands_the_arguments_to_the_step_as_one_object(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();
    let arguments = json!({"file": "report.pdf", "pages": [1, 2], "options": {"ocr": true}});

    let flow = Work::of::<Arguments>("import")
        .arguments(arguments.clone())
        .start(&scarlett)
        .await?;
    let queued = only_step(&flow).await;
    assert_eq!(
        queued.inputs,
        json!({"arguments": {"kind": "literal", "payload": arguments}})
    );
    assert_eq!(work::arguments(&queued), arguments);

    run_step(&scarlett, flow.id, "import").await;

    let done = step(flow.id, "import").await;
    assert_eq!(
        (done.state, work::result(&done)),
        (StepState::Completed, Some(arguments))
    );
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn records_what_the_work_is_about(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();
    let subject = unique("conversation");

    let flow = Work::of::<Arguments>("reply")
        .for_subject("conversation", subject.as_str())
        .start(&scarlett)
        .await?;

    assert_eq!(
        (flow.subject_type.as_deref(), flow.subject_id.as_deref()),
        (Some("conversation"), Some(subject.as_str()))
    );
    let found: Vec<_> = WorkflowRecord::for_subject("conversation", &subject)
        .await?
        .into_iter()
        .map(|found| found.id)
        .collect();
    assert_eq!(found, vec![flow.id]);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn copies_the_named_owners_from_the_arguments_into_the_metadata_and_skips_empty_ones(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let flow = Work::of::<Arguments>("reply")
        .arguments(json!({
            "user_id": 7,
            "conversation_id": "c-1",
            "team": "",
            "tags": [],
            "note": null,
            "flag": false,
            "count": 0,
            "members": [3, 4],
            "secret": "not an owner",
        }))
        .owners(&[
            "user_id",
            "conversation_id",
            "team",
            "tags",
            "note",
            "flag",
            "count",
            "members",
            "absent",
        ])
        .start(&scarlett)
        .await?;

    assert_eq!(
        flow.metadata,
        Some(json!({"user_id": 7, "conversation_id": "c-1", "flag": false, "count": 0, "members": [3, 4]})),
        "empty text, empty lists, nulls and missing keys are left out; zero and false are values"
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn explicit_metadata_is_kept_and_wins_over_a_copied_owner(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let flow = Work::of::<Arguments>("reply")
        .metadata("user_id", 99)
        .metadata("source", "import")
        .arguments(json!({"user_id": 7, "group_id": 12}))
        .owners(&["user_id", "group_id"])
        .start(&scarlett)
        .await?;

    assert_eq!(
        flow.metadata,
        Some(json!({"user_id": 99, "group_id": 12, "source": "import"}))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn no_owner_is_copied_unless_asked_or_when_the_arguments_are_not_an_object(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let unasked = Work::of::<Arguments>("reply")
        .arguments(json!({"user_id": 7}))
        .start(&scarlett)
        .await?;
    assert_eq!(unasked.metadata, Some(json!({})));

    let listed = Work::of::<Arguments>("reply")
        .arguments(json!([7, 8]))
        .owners(&["user_id"])
        .start(&scarlett)
        .await?;
    assert_eq!(listed.metadata, Some(json!({})));
    assert_eq!(
        work::arguments(&only_step(&listed).await),
        json!({}),
        "arguments that are not an object read as none"
    );

    let none = Work::of::<Arguments>("reply")
        .owners(&["user_id"])
        .start(&scarlett)
        .await?;
    assert_eq!(none.metadata, Some(json!({})));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn carries_queue_connection_priority_and_execution_settings_to_the_step(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let flow = Work::of::<Arguments>("import")
        .queue("imports")
        .connection("database")
        .priority(7)
        .execution(
            ExecutionOptions::new()
                .attempts(9)
                .worker_timeout(3600)
                .lease_seconds(3660)
                .backoff_seconds(vec![1, 2]),
        )
        .start(&scarlett)
        .await?;
    let step = only_step(&flow).await;
    let options = step.execution_options(scarlett.config());

    assert_eq!(
        (step.queue.as_str(), step.connection.as_deref(), step.priority),
        ("imports", Some("database"), 7)
    );
    assert_eq!((options.worker_timeout, options.lease_seconds), (3600, 3660));
    assert_eq!((options.retry.attempts, options.retry.backoff_seconds), (9, vec![1, 2]));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn work_that_is_not_due_yet_stays_dormant_until_its_time(app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    app.freeze_second();
    let scarlett = engine_with_work();
    let due = in_seconds(120);

    let flow = Work::of::<Arguments>("reminder")
        .arguments(json!({"n": 1}))
        .not_before(due)
        .start(&scarlett)
        .await?;
    assert_eq!(only_step(&flow).await.not_before, Some(due));

    run_step(&scarlett, flow.id, "reminder").await;
    assert_eq!(
        step(flow.id, "reminder").await.state,
        StepState::Queued,
        "an early delivery does nothing"
    );

    app.travel(119.seconds());
    run_step(&scarlett, flow.id, "reminder").await;
    assert_eq!(step(flow.id, "reminder").await.state, StepState::Queued);

    app.travel(1.seconds());
    run_step(&scarlett, flow.id, "reminder").await;
    assert_eq!(step(flow.id, "reminder").await.state, StepState::Completed);
    assert_eq!(status_of(flow.id).await, "completed");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn the_title_names_the_workflow_in_full_and_the_step_up_to_255_characters(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();
    let long = format!("{}{}", "é".repeat(254), "tail that does not fit");

    let flow = Work::of::<Arguments>("import")
        .title(long.as_str())
        .description("Nightly import of the product list.")
        .start(&scarlett)
        .await?;
    let step = only_step(&flow).await;

    assert_eq!(flow.title.as_deref(), Some(long.as_str()));
    assert_eq!(flow.description.as_deref(), Some("Nightly import of the product list."));
    assert_eq!(
        step.title,
        Some(format!("{}t", "é".repeat(254))),
        "cut by characters, not bytes"
    );
    assert_eq!(step.description, None);

    let short = Work::of::<Arguments>("import").title("Import").start(&scarlett).await?;
    assert_eq!(
        (short.title.as_deref(), only_step(&short).await.title.as_deref()),
        (Some("Import"), Some("Import"))
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn extra_inputs_sit_beside_the_arguments(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let flow = Work::of::<Loose>("echo")
        .input("value", json!({"n": 5}))
        .arguments(json!({"user_id": 1}))
        .start(&scarlett)
        .await?;
    run_step(&scarlett, flow.id, "echo").await;

    let done = step(flow.id, "echo").await;
    assert_eq!(work::result(&done), Some(json!({"n": 5})));
    assert_eq!(work::arguments(&done), json!({"user_id": 1}));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn start_work_on_the_engine_is_the_same_as_starting_the_work_itself(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();
    let work = Work::of::<Arguments>("import")
        .arguments(json!({"user_id": 4}))
        .owners(&["user_id"])
        .queue("imports")
        .title("Import");

    let flow = scarlett.start_work(work.clone()).await?;
    let step = only_step(&flow).await;

    assert_eq!(flow.metadata, Some(json!({"user_id": 4})));
    assert_eq!(
        (step.queue.as_str(), step.title.as_deref()),
        ("imports", Some("Import"))
    );
    assert_eq!(work.workflow().nodes.len(), 1);

    Ok(())
}

#[test]
fn the_built_workflow_is_one_node_with_everything_the_work_was_given() {
    let node = Node::of::<Arguments>("import").queue("imports").priority(3);

    let built = Work::from_node(node.clone())
        .arguments(json!({"user_id": 4}))
        .owners(&["user_id"])
        .metadata("source", "api")
        .for_subject("user", "4")
        .title("Import")
        .description("One file.")
        .workflow();

    let expected = Workflow::new(vec![node.input(ARGUMENTS, json!({"user_id": 4})).title("Import")])
        .metadata(json!({"user_id": 4, "source": "api"}))
        .for_subject("user", "4")
        .title("Import")
        .description("One file.");
    assert_eq!(built, expected);
}

#[test]
fn a_work_node_is_a_plain_node_with_an_arguments_input() {
    let node = work::node::<Arguments>("import", json!({"user_id": 4}));

    assert_eq!(
        node,
        Node::of::<Arguments>("import").input("arguments", json!({"user_id": 4}))
    );
    assert_eq!(node.inputs.get(ARGUMENTS), Some(&Input::Literal(json!({"user_id": 4}))));
}

// ---------------------------------------------------------------------------------------------
// Several steps with the same owners
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn a_workflow_of_work_nodes_takes_its_owners_from_the_first_node(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let definition = work::workflow(
        vec![
            work::node::<Arguments>("first", json!({"user_id": 4, "group_id": ""})),
            work::node::<Arguments>("second", json!({"user_id": 5, "group_id": 9})).stage(1),
        ],
        &["user_id", "group_id"],
    );
    let flow = scarlett.start(definition).await?;

    assert_eq!(flow.metadata, Some(json!({"user_id": 4})));
    assert_eq!(
        states_of(flow.id).await,
        states([("first", "queued"), ("second", "pending")])
    );

    let empty = work::workflow(vec![ok("plain")], &["user_id"]);
    assert_eq!(empty.metadata, json!({}));

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Reading a step's surroundings
// ---------------------------------------------------------------------------------------------

#[laravel::test(app = crate::common::create)]
async fn reads_a_steps_arguments_result_and_parent(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let flow = scarlett
        .start(Workflow::new(vec![
            ok("parent"),
            work::node::<Arguments>("child", json!({"n": 1})).parent("parent"),
            Node::of::<Echo>("nothing").stage(1),
            Node::of::<Arguments>("wired")
                .input_from("arguments", "nothing")
                .stage(2),
        ]))
        .await?;

    let child = step(flow.id, "child").await;
    assert_eq!(work::arguments(&child), json!({"n": 1}));
    assert_eq!(work::result(&child), None, "no result before the step ran");
    assert_eq!(
        work::parent_of(&child).await?.map(|parent| parent.key),
        Some("parent".to_owned())
    );

    let parent = step(flow.id, "parent").await;
    assert_eq!(
        work::arguments(&parent),
        json!({}),
        "a step started without arguments has none"
    );
    assert_eq!(work::parent_of(&parent).await?, None);
    assert_eq!(
        work::arguments(&step(flow.id, "wired").await),
        json!({}),
        "arguments wired from a result are not stored values"
    );

    run_step(&scarlett, flow.id, "parent").await;
    run_step(&scarlett, flow.id, "child").await;
    run_step(&scarlett, flow.id, "nothing").await;

    assert_eq!(work::result(&step(flow.id, "child").await), Some(json!({"n": 1})));
    assert_eq!(
        work::result(&step(flow.id, "nothing").await),
        Some(Value::Null),
        "a null result is still a result"
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_sees_the_results_of_its_completed_siblings_of_one_type(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let definition = |extra: Value| {
        Workflow::new(vec![
            ok("parent"),
            Node::of::<Echo>("one")
                .input("value", json!({"n": 1, "extra": extra}))
                .parent("parent"),
            Node::of::<Echo>("two").input("value", json!({"n": 2})).parent("parent"),
            ok("other-type").parent("parent"),
            Node::of::<Gather>("gather").parent("parent").stage(1),
            Node::of::<Echo>("later")
                .input("value", "not finished")
                .parent("parent")
                .stage(2),
            ok("elsewhere"),
            Node::of::<Echo>("cousin")
                .input("value", "another parent")
                .parent("elsewhere"),
            Node::of::<Echo>("root").input("value", "no parent"),
        ])
    };
    let flow = scarlett.start(definition(json!("this workflow"))).await?;
    let other = scarlett.start(definition(json!("another workflow"))).await?;

    for id in [flow.id, other.id] {
        for key in ["parent", "elsewhere", "root", "one", "two", "other-type", "cousin"] {
            run_step(&scarlett, id, key).await;
        }
    }
    run_step(&scarlett, flow.id, "gather").await;

    let gathered = step(flow.id, "gather").await;
    assert_eq!(gathered.state, StepState::Completed);
    let mut results = gathered.result.clone().unwrap().as_array().cloned().unwrap();
    results.sort_by_key(|result| result["n"].as_i64());
    assert_eq!(
        results,
        vec![json!({"n": 1, "extra": "this workflow"}), json!({"n": 2})]
    );

    let mut oldest_first = [step(flow.id, "one").await, step(flow.id, "two").await];
    oldest_first.sort_by_key(|step| (step.created_at, step.id));
    let expected: Vec<Value> = oldest_first.iter().map(|step| step.result.clone().unwrap()).collect();
    assert_eq!(gathered.result, Some(json!(expected)), "oldest first");

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_without_a_parent_sees_only_the_other_steps_without_a_parent(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("root").input("value", "root result"),
            ok("parent"),
            Node::of::<Echo>("child")
                .input("value", "child result")
                .parent("parent"),
            Node::of::<Gather>("gather").stage(1),
        ]))
        .await?;

    for key in ["root", "parent", "child", "gather"] {
        run_step(&scarlett, flow.id, key).await;
    }

    assert_eq!(step(flow.id, "gather").await.result, Some(json!(["root result"])));

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn a_step_with_no_finished_sibling_sees_an_empty_list(_app: Application) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = engine_with_work();

    let flow = scarlett
        .start(Workflow::new(vec![Node::of::<Gather>("gather"), ok("beside")]))
        .await?;
    run_step(&scarlett, flow.id, "gather").await;

    assert_eq!(step(flow.id, "gather").await.result, Some(json!([])));

    Ok(())
}
