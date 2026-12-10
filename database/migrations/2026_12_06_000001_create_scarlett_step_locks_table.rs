use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("scarlett_step_locks", |table| {
            table.string("name").primary();
            table.string("owner");
            table.timestamp("expires_at");
        })
        .await
}
