//! Port of tests/Feature/ProgressionTest.php: the basic scheduling contract.

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{Node, Scarlett, Workflow};
use serde_json::json;

use crate::common::*;

#[laravel::test(app = crate::common::create)]
async fn queues_only_the_first_parallel_stage_without_constructing_later_work(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let workflow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("first"),
            Node::of::<Echo>("peer"),
            Node::of::<Echo>("later").stage(1),
        ]))
        .await?;

    assert_eq!(
        states_of(workflow.id).await,
        states([("first", "queued"), ("later", "pending"), ("peer", "queued")])
    );

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_a_sequence_from_committed_results_without_a_polling_tick(_app: Application) -> laravel::Result<()> {
    let scarlett = Scarlett::resolve().await?;

    // The false result is deliberate: readiness and result presence cannot use truthiness.
    let workflow = scarlett
        .start(Workflow::new(vec![
            Node::of::<Echo>("first").input("value", false),
            Node::of::<Echo>("later").stage(1).input_from("value", "first"),
        ]))
        .await?;

    assert_eq!(
        states_of(workflow.id).await,
        states([("first", "completed"), ("later", "completed")])
    );
    assert_eq!(status_of(workflow.id).await, "completed");

    let later = step(workflow.id, "later").await;
    assert!(later.has_result);
    assert_eq!(later.result, Some(json!(false)));

    Ok(())
}
