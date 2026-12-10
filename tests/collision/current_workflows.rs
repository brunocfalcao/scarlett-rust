//! Port of tests/Collision/CurrentWorkflowsTest.php.

use std::collections::HashMap;

use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{SubjectSlot, Workflow};

use crate::common::*;
use crate::harness;

#[laravel::test(app = crate::harness::create)]
async fn reads_exact_subject_and_slot_identities_in_one_query_despite_database_collation_equivalence(
    app: Application,
) -> laravel::Result<()> {
    let _database = harness::reset(&app).await;
    let _queue = queue::fake();
    let scarlett = harness::scarlett();
    let log = QueryLog::install();

    let identities = [
        ("Document", "0", "current"),
        ("document", "0", "current"),
        ("Document", "0 ", "current"),
        ("Document", "0", "CURRENT"),
        ("Document", "café", "current"),
        ("Document", "cafe", "current"),
    ];
    let mut flows = Vec::new();
    for (subject_type, subject_id, name) in identities {
        let slot = SubjectSlot::new(subject_type, subject_id, name)?;
        flows.push(
            scarlett
                .replace(slot, async |_previous| Ok(Some(Workflow::new(vec![ok("work")]))))
                .await?
                .unwrap()
                .id,
        );
    }

    let subjects = ["0", "0 ", "café", "cafe", "missing"].map(str::to_owned);
    log.start();
    let current = scarlett.current_for_subjects("Document", &subjects, "current").await?;
    let statements = log.stop();

    assert_eq!(
        current,
        HashMap::from([
            ("0".to_owned(), flows[0]),
            ("0 ".to_owned(), flows[2]),
            ("café".to_owned(), flows[4]),
            ("cafe".to_owned(), flows[5]),
        ])
    );
    assert_eq!(statements.len(), 1, "{statements:?}");

    let zero = ["0".to_owned()];
    assert_eq!(
        scarlett.current_for_subjects("document", &zero, "current").await?,
        HashMap::from([("0".to_owned(), flows[1])])
    );
    assert_eq!(
        scarlett.current_for_subjects("Document", &zero, "CURRENT").await?,
        HashMap::from([("0".to_owned(), flows[3])])
    );

    Ok(())
}
