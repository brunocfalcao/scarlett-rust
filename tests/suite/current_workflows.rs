//! Port of tests/Feature/CurrentWorkflowsTest.php.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use laravel::db;
use laravel::queue;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use scarlett::{InvalidArgument, Scarlett, SubjectSlot, Workflow, WorkflowRecord};

use crate::common::*;

async fn assign(
    scarlett: &Scarlett,
    subject_type: &str,
    subject_id: &str,
    slot: &str,
    key: &'static str,
) -> WorkflowRecord {
    scarlett
        .replace(
            SubjectSlot::new(subject_type, subject_id, slot).unwrap(),
            async move |_previous| Ok(Some(Workflow::new(vec![ok(key)]))),
        )
        .await
        .unwrap()
        .unwrap()
}

/// Counts every query the application sends while the returned switch is on.
fn count_queries() -> (Arc<AtomicUsize>, Arc<AtomicBool>) {
    let (count, active) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(true)));
    let (seen, on) = (Arc::clone(&count), Arc::clone(&active));
    db::listen(move |_query| {
        if on.load(Ordering::SeqCst) {
            seen.fetch_add(1, Ordering::SeqCst);
        }
    });

    (count, active)
}

fn ids(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[laravel::test(app = crate::common::create)]
async fn reads_a_page_of_current_assignments_in_one_query_without_leaking_other_slots_or_subjects(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let old = assign(&scarlett, "document", "0", "current", "old").await;
    let replacement = assign(&scarlett, "document", "0", "current", "replacement").await;
    let padded = assign(&scarlett, "document", "01", "current", "padded").await;
    assign(&scarlett, "document", "0", "mail", "mail").await;
    assign(&scarlett, "other", "0", "current", "other").await;
    assign(&scarlett, "document", "unrequested", "current", "unrequested").await;

    assert_eq!(
        scarlett.current(&SubjectSlot::new("document", "0", "current")?).await?,
        Some(replacement.id)
    );
    assert_eq!(status_of(old.id).await, "cancelled");

    let (queries, counting) = count_queries();
    let page = scarlett
        .current_for_subjects("document", &ids(&["0", "01", "0", "missing"]), "current")
        .await?;
    counting.store(false, Ordering::SeqCst);

    let expected: HashMap<String, Uuid> = [("0".to_owned(), replacement.id), ("01".to_owned(), padded.id)].into();
    assert_eq!(page, expected);
    assert_eq!(queries.load(Ordering::SeqCst), 1);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn keeps_held_completed_and_archived_assignments_and_omits_missing_or_deleted_workflows(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let completed = assign(&scarlett, "document", "done", "current", "done").await;
    run_step(&scarlett, completed.id, "done").await;

    let archived = assign(&scarlett, "document", "archived", "current", "archived").await;
    run_step(&scarlett, archived.id, "archived").await;
    assert!(scarlett.archive(archived.id).await?);

    let deleted = assign(&scarlett, "document", "deleted", "current", "deleted").await;
    run_step(&scarlett, deleted.id, "deleted").await;
    assert!(scarlett.delete(deleted.id, false).await?);

    scarlett.cooldown().await?;
    let held = assign(&scarlett, "document", "held", "current", "held").await;
    assert_eq!(held.status, "held");

    let page = scarlett
        .current_for_subjects(
            "document",
            &ids(&["held", "done", "archived", "deleted", "missing"]),
            "current",
        )
        .await?;

    let expected: HashMap<String, Uuid> = [
        ("held".to_owned(), held.id),
        ("done".to_owned(), completed.id),
        ("archived".to_owned(), archived.id),
    ]
    .into();
    assert_eq!(page, expected);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn returns_an_empty_mapping_without_a_database_query_for_an_empty_page(_app: Application) -> laravel::Result<()> {
    let scarlett = scarlett();

    let (queries, counting) = count_queries();
    let page = scarlett.current_for_subjects("document", &[], "current").await?;
    counting.store(false, Ordering::SeqCst);

    assert!(page.is_empty());
    assert_eq!(queries.load(Ordering::SeqCst), 0);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn rejects_invalid_subject_identities_before_querying(_app: Application) -> laravel::Result<()> {
    let scarlett = scarlett();

    let (queries, counting) = count_queries();
    let empty_id = scarlett
        .current_for_subjects("document", &ids(&["valid", ""]), "current")
        .await
        .unwrap_err();
    let empty_type = scarlett
        .current_for_subjects("", &ids(&["valid"]), "current")
        .await
        .unwrap_err();
    let empty_slot = scarlett
        .current_for_subjects("document", &ids(&["valid"]), "")
        .await
        .unwrap_err();
    counting.store(false, Ordering::SeqCst);

    for error in [empty_id, empty_type, empty_slot] {
        assert!(error.is::<InvalidArgument>(), "{error}");
        assert_eq!(error.to_string(), "A subject slot requires non-empty UTF-8 identities.");
    }
    assert_eq!(queries.load(Ordering::SeqCst), 0);

    Ok(())
}
