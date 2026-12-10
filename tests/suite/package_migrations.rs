//! Port of tests/Feature/PackageMigrationsTest.php. The Rust crate ships one forward-only migration,
//! so the PHP upgrade and rollback steps map to checks on the installed schema (see PARITY.md).

use laravel::db::{self, Driver};
use laravel::queue;
use laravel::testing::prelude::*;
use scarlett::{SubjectSlot, Workflow};
use std::collections::BTreeMap;

use crate::common::*;

async fn applied_migrations() -> Vec<String> {
    db::query!("SELECT migration FROM migrations ORDER BY migration")
        .select_as::<String>()
        .await
        .unwrap()
}

#[laravel::test(app = crate::common::create)]
async fn loads_the_package_migration_through_the_provider_and_makes_repeated_migrate_a_no_op(
    app: Application,
) -> laravel::Result<()> {
    let columns = match db::default_connection()?.driver() {
        Driver::Postgres => {
            db::query!(
                "SELECT column_name FROM information_schema.columns
                 WHERE table_schema = current_schema() AND table_name = 'scarlett_steps'
                   AND column_name IN ('execution', 'not_before', 'started_at', 'finished_at') ORDER BY column_name"
            )
            .select_as::<String>()
            .await?
        }
        Driver::MySql | Driver::MariaDb => {
            db::query!(
                "SELECT column_name FROM information_schema.columns
                 WHERE table_schema = DATABASE() AND table_name = 'scarlett_steps'
                   AND column_name IN ('execution', 'not_before', 'started_at', 'finished_at') ORDER BY column_name"
            )
            .select_as::<String>()
            .await?
        }
        Driver::Sqlite => {
            db::query!(
                "SELECT name FROM pragma_table_info('scarlett_steps')
                 WHERE name IN ('execution', 'not_before', 'started_at', 'finished_at') ORDER BY name"
            )
            .select_as::<String>()
            .await?
        }
    };
    assert_eq!(columns, vec!["execution", "finished_at", "not_before", "started_at"]);

    let migrations = applied_migrations().await;
    assert_eq!(
        migrations
            .iter()
            .filter(|name| name.contains("create_scarlett_tables"))
            .count(),
        1,
        "{migrations:?}"
    );

    app.command("migrate").await.assert_successful();
    assert_eq!(applied_migrations().await, migrations);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn runs_a_step_stored_without_an_execution_snapshot_on_the_configured_defaults(
    _app: Application,
) -> laravel::Result<()> {
    let _queue = queue::fake();
    let scarlett = scarlett();

    let flow = scarlett.start(Workflow::new(vec![ok("existing")])).await?;
    let existing = step(flow.id, "existing").await;
    let (id, attempt) = (existing.id, existing.attempt);
    assert_eq!(existing.state, scarlett::StepState::Queued);

    db::query!("UPDATE scarlett_steps SET execution = NULL WHERE id = {id}")
        .update()
        .await?;

    let stored = step(flow.id, "existing").await;
    assert_eq!(stored.execution, None);
    assert_eq!(stored.attempt, attempt);
    let options = stored.execution_options(scarlett.config());
    assert_eq!(options.retry.attempts, scarlett.config().retry.attempts);
    assert_eq!(options.lease_seconds, scarlett.config().lease_seconds);
    assert_eq!(options.worker_timeout, scarlett.config().worker_timeout);

    run_step(&scarlett, flow.id, "existing").await;
    assert_eq!(status_of(flow.id).await, "completed");
    assert_eq!(step(flow.id, "existing").await.attempt, attempt);

    Ok(())
}

#[laravel::test(app = crate::common::create)]
async fn adds_query_indexes_on_fresh_installs_and_finds_slots_of_very_long_subject_identifiers(
    _app: Application,
) -> laravel::Result<()> {
    let expected = BTreeMap::from([
        (
            "scarlett_workflows_created_lookup",
            "ON public.scarlett_workflows USING btree (created_at, id)",
        ),
        (
            "scarlett_workflows_retention_lookup",
            "ON public.scarlett_workflows USING btree (archived_at, finished_at, id)",
        ),
        (
            "scarlett_steps_parent_lookup",
            "ON public.scarlett_steps USING btree (workflow_id, parent_key)",
        ),
        (
            "scarlett_steps_rescue_lookup",
            "ON public.scarlett_steps USING btree (workflow_id, rescues_key)",
        ),
        (
            "scarlett_deliveries_step_sent_lookup",
            "ON public.scarlett_deliveries USING btree (step_id, sent_at)",
        ),
        (
            "scarlett_history_step_created_lookup",
            "ON public.scarlett_history USING btree (step_id, created_at, id)",
        ),
        (
            "scarlett_failures_workflow_status_lookup",
            "ON public.scarlett_failures USING btree (workflow_id, status)",
        ),
        // A hash index takes identifiers of any length; the full predicate still checks both identities.
        (
            "scarlett_slots_subject_lookup",
            "ON public.scarlett_subject_slots USING hash (subject_id)",
        ),
    ]);

    match db::default_connection()?.driver() {
        Driver::Postgres => {
            let installed: BTreeMap<String, String> = db::query!(
                "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename LIKE 'scarlett_%'"
            )
            .select_as::<(String, String)>()
            .await?
            .into_iter()
            .collect();

            for (name, definition) in &expected {
                assert_eq!(
                    installed.get(*name).map(String::as_str),
                    Some(format!("CREATE INDEX {name} {definition}").as_str()),
                    "{name}"
                );
            }
        }
        Driver::MySql | Driver::MariaDb => {
            let installed: Vec<String> = db::query!(
                "SELECT DISTINCT index_name FROM information_schema.statistics
                 WHERE table_schema = DATABASE() AND table_name LIKE 'scarlett_%'"
            )
            .select_as::<String>()
            .await?;

            for name in expected.keys() {
                assert!(installed.iter().any(|found| found == name), "missing index {name}");
            }
        }
        Driver::Sqlite => {
            let installed: Vec<String> =
                db::query!("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name LIKE 'scarlett_%'")
                    .select_as::<String>()
                    .await?;

            for name in expected.keys() {
                assert!(installed.iter().any(|found| found == name), "missing index {name}");
            }
        }
    }

    let _queue = queue::fake();
    let scarlett = scarlett();
    let flow = scarlett.start(Workflow::new(vec![ok("existing")])).await?;
    let prefix = "0123456789abcdef".repeat(320);
    let mut current = Vec::new();

    // Slot rows hold identifiers of any length, so they are stored directly, as an application
    // with long external identifiers would have them.
    for suffix in ["first", "second"] {
        let subject_id = format!("{prefix}{suffix}");
        let slot = SubjectSlot::new("example", subject_id.clone(), "current")?;
        let (id, workflow_id) = (slot.id(), flow.id);
        db::query!(
            "INSERT INTO scarlett_subject_slots (id, subject_type, subject_id, name, workflow_id)
             VALUES ({id}, 'example', {subject_id}, 'current', {workflow_id})"
        )
        .insert()
        .await?;
        current.push((slot, subject_id, flow.id));
    }

    for (slot, subject_id, workflow_id) in current {
        assert_eq!(scarlett.current(&slot).await?, Some(workflow_id));

        let found = db::query!(
            "SELECT subject_id FROM scarlett_subject_slots WHERE subject_type = 'example' AND subject_id = {subject_id} LIMIT 2"
        )
        .select_as::<String>()
        .await?;
        assert_eq!(found, vec![subject_id.clone()]);
        assert_eq!(
            scarlett
                .current_for_subjects("example", std::slice::from_ref(&subject_id), "current")
                .await?
                .get(&subject_id),
            Some(&workflow_id)
        );
    }

    Ok(())
}
