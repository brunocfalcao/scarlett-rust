use laravel::db::{AnyTransaction, Driver};

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    let mysql_family = matches!(tx.driver(), Driver::MySql | Driver::MariaDb);

    tx.schema()
        .create("scarlett_step_locks", |table| {
            {
                let col = table.string("name").primary();
                if mysql_family {
                    col.charset("utf8mb4").collation("utf8mb4_0900_bin");
                }
            }
            {
                let col = table.string("owner");
                if mysql_family {
                    col.charset("utf8mb4").collation("utf8mb4_0900_bin");
                }
            }
            table.timestamp("expires_at");
        })
        .await
}
