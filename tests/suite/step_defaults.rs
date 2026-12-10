//! Port of tests/Feature/StepDefaultsTest.php.

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{Context, ExecutionOptions, Inputs, Node, Outcome, Parameter, Step, Workflow, async_trait};
use serde_json::{Value, json};

use crate::common::*;

/// A step type that declares its own execution defaults.
struct DefaultOptions(String);

#[async_trait]
impl Step for DefaultOptions {
    const NAME: &'static str = "default-options";

    fn execution_options() -> ExecutionOptions {
        ExecutionOptions::new()
            .worker_timeout(40)
            .lease_seconds(60)
            .attempts(2)
            .backoff_seconds(vec![7])
            .verification_attempts(4)
            .verification_backoff_seconds(vec![11])
    }

    fn parameters() -> Option<Vec<Parameter>> {
        Some(vec![Parameter::required("name")])
    }

    fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        let name: String = inputs.get("name")?;
        probe::log(context.workflow_id, "constructed", json!([name, null]));

        Ok(Self(name))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, &format!("action:{}", self.0));

        Ok(Outcome::Value(Value::Null))
    }
}

#[laravel::test(app = crate::common::create)]
async fn snapshots_class_defaults_without_constructing_future_steps_and_lets_node_options_replace_them(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = provider().step::<DefaultOptions>().build();

    let flow = scarlett
        .start(Workflow::new(vec![
            Node::of::<DefaultOptions>("class").input("name", "class"),
            Node::of::<DefaultOptions>("node")
                .stage(1)
                .input("name", "node")
                .execution(ExecutionOptions::new().attempts(5)),
        ]))
        .await?;
    assert!(probe::entries(flow.id, "constructed").is_empty());

    let class = step(flow.id, "class").await;
    let node = step(flow.id, "node").await;

    assert_eq!(
        class.execution,
        Some(json!({
            "lease_seconds": 60,
            "retry": { "attempts": 2, "backoff_seconds": [7] },
            "verification": { "attempts": 4, "backoff_seconds": [11] },
            "worker_timeout": 40,
        }))
    );

    let config = scarlett.config().clone();
    let node_options = node.execution_options(&config);
    assert_eq!(node_options.retry.attempts, 5);
    assert_eq!(node_options.worker_timeout, config.worker_timeout);
    assert_eq!(node_options.lease_seconds, config.lease_seconds);
    assert_eq!(node_options.retry.backoff_seconds, config.retry.backoff_seconds);
    assert_eq!(node_options.verification, config.verification);

    let mut changed = config.clone();
    changed.worker_timeout = 10;
    assert_eq!(
        step(flow.id, "class").await.execution_options(&changed).worker_timeout,
        40
    );
    assert_eq!(
        step(flow.id, "node").await.execution_options(&changed).worker_timeout,
        config.worker_timeout
    );

    run_step(&scarlett, flow.id, "class").await;
    assert_eq!(probe::entries(flow.id, "constructed"), vec![json!(["class", null])]);

    run_step(&scarlett, flow.id, "node").await;
    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(
        probe::counts(flow.id, "action:"),
        [("class".to_owned(), 1), ("node".to_owned(), 1)].into()
    );

    Ok(())
}
