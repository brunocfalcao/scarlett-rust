use laravel::db;
use laravel::str::Uuid;

use crate::Scarlett;
use crate::clock;
use crate::delivery;
use crate::engine;
use crate::error::RecordNotFound;
use crate::records::WorkflowRecord;

/// Hold the admission row shared: workflows may be admitted side by side, but not while a cooldown,
/// a reopen or a subject deletion holds it exclusively. Returns whether admission is cooling down.
pub(crate) async fn lock_shared() -> laravel::Result<bool> {
    control("SELECT cooldown FROM scarlett_control WHERE id = 'admission' FOR SHARE").await
}

pub(crate) async fn lock_exclusive() -> laravel::Result<bool> {
    control("SELECT cooldown FROM scarlett_control WHERE id = 'admission' FOR UPDATE").await
}

async fn control(sql: &'static str) -> laravel::Result<bool> {
    db::default_connection()?
        .query(sql)
        .select_as::<bool>()
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| RecordNotFound("the Scarlett admission control row").into())
}

/// New workflows are stored as held and start nothing until [`reopen`].
pub(crate) async fn cooldown(scarlett: &Scarlett) -> laravel::Result<()> {
    db::transaction_with_attempts(scarlett.config().attempts(), async |_tx| {
        lock_exclusive().await?;

        db::query!("UPDATE scarlett_control SET cooldown = true WHERE id = 'admission'")
            .update()
            .await?;

        Ok(())
    })
    .await
}

pub(crate) async fn reopen(scarlett: &Scarlett) -> laravel::Result<()> {
    let scarlett = scarlett.clone();

    db::transaction_with_attempts(scarlett.config().attempts(), async move |_tx| {
        lock_exclusive().await?;

        db::query!("UPDATE scarlett_control SET cooldown = false WHERE id = 'admission'").update().await?;

        let held: Vec<WorkflowRecord> =
            db::query!("SELECT * FROM scarlett_workflows WHERE status = 'held' ORDER BY id FOR UPDATE").select_as().await?;
        let mut workflow_ids: Vec<Uuid> = Vec::with_capacity(held.len());

        for mut workflow in held {
            let now = clock::now();
            let id = workflow.id;

            db::query!("UPDATE scarlett_workflows SET status = 'running', started_at = {now}, updated_at = {now} WHERE id = {id}")
                .update()
                .await?;

            workflow.status = "running".to_owned();
            workflow.started_at = Some(now);

            engine::advance(&scarlett, &mut workflow).await?;
            workflow_ids.push(id);
        }

        if !workflow_ids.is_empty() {
            delivery::after_commit(&scarlett, workflow_ids).await?;
        }

        Ok(())
    })
    .await
}
