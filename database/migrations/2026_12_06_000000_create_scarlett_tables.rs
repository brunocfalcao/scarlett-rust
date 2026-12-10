use laravel::db::{self, AnyTransaction, Driver};

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    let driver = tx.driver();
    let mysql_family = matches!(driver, Driver::MySql | Driver::MariaDb);

    tx.schema()
        .create("scarlett_control", |table| {
            table.string("id").primary();
            table.boolean("cooldown").default(false);
        })
        .await?;

    let admission = "admission";
    let cooldown = false;
    db::query!(
        tx,
        "INSERT INTO scarlett_control (id, cooldown) VALUES ({admission}, {cooldown})"
    )
    .insert()
    .await?;

    tx.schema()
        .create("scarlett_workflows", |table| {
            table.uuid("id").primary();
            table.string("status").index();
            table.timestamp("started_at").nullable();
            table.timestamp("finished_at").nullable();
            table.timestamp("archived_at").nullable().index();
            table.timestamps();
            table.string("subject_type").nullable();
            table.string("subject_id").nullable();
            table.json("metadata").nullable();
            table.text("title").nullable();
            table.text("description").nullable();
            table.text("canonical").nullable();

            table.index(["subject_type", "subject_id"]);
            table.index(["created_at", "id"]).name("scarlett_workflows_created_lookup");
            table
                .index(["archived_at", "finished_at", "id"])
                .name("scarlett_workflows_retention_lookup");
        })
        .await?;

    tx.schema()
        .create("scarlett_steps", |table| {
            table.uuid("id").primary();
            table
                .foreign_uuid("workflow_id")
                .references("scarlett_workflows")
                .restrict_on_delete();
            {
                let col = table.string("key");
                if mysql_family {
                    col.charset("utf8mb4").collation("utf8mb4_0900_bin");
                }
            }
            table.string("class");
            table.string("state").index();
            {
                let col = table.string("parent_key").nullable();
                if mysql_family {
                    col.charset("utf8mb4").collation("utf8mb4_0900_bin");
                }
            }
            {
                let col = table.string("rescues_key").nullable();
                if mysql_family {
                    col.charset("utf8mb4").collation("utf8mb4_0900_bin");
                }
            }
            table.json("dependencies");
            table.json("inputs");
            table.json("result").nullable();
            table.boolean("has_result").default(false);
            table.string("completion_state").nullable();
            table.integer("priority").default(0);
            table.string("queue");
            table.string("connection").nullable();
            table.uuid("attempt").nullable();
            table.integer("failures").default(0);
            table.integer("verifications").default(0);
            table.boolean("action_completed").default(false);
            table.timestamp("available_at").nullable();
            table.timestamp("lease_until").nullable().index();
            table.text("error").nullable();
            table.timestamps();
            table.json("execution").nullable();
            table.timestamp("not_before").nullable().index();
            table.timestamp("started_at").nullable().index();
            table.timestamp("finished_at").nullable();
            table.string("child_phase").nullable();
            table.string("child_result_key").nullable();
            table.json("throttle_reservations").nullable();
            table.text("title").nullable();
            table.text("description").nullable();
            table.text("canonical").nullable();
            table.json("signature").nullable();
            table.json("arguments").nullable();

            table.unique(["workflow_id", "key"]);
            table.index(["workflow_id", "parent_key"]).name("scarlett_steps_parent_lookup");
            table.index(["workflow_id", "rescues_key"]).name("scarlett_steps_rescue_lookup");
        })
        .await?;

    tx.schema()
        .create("scarlett_deliveries", |table| {
            table.uuid("id").primary();
            table.foreign_uuid("step_id").references("scarlett_steps").restrict_on_delete();
            table.uuid("attempt").unique();
            table.timestamp("available_at");
            table.timestamp("sent_at").nullable();
            table.timestamp("publishing_until").nullable();
            table.timestamps();

            table.index(["step_id", "sent_at"]).name("scarlett_deliveries_step_sent_lookup");
        })
        .await?;

    tx.schema()
        .create("scarlett_history", |table| {
            table.big_increments("id");
            table.foreign_uuid("step_id").references("scarlett_steps").restrict_on_delete();
            table.uuid("attempt").nullable();
            table.string("from_state");
            table.string("to_state");
            table.text("reason").nullable();
            table.timestamp("created_at");

            table
                .index(["step_id", "created_at", "id"])
                .name("scarlett_history_step_created_lookup");
        })
        .await?;

    tx.schema()
        .create("scarlett_subject_slots", |table| {
            table.string("id").length(64).primary();
            table.text("subject_type");
            table.text("subject_id");
            table.text("name");
            table.uuid("workflow_id").nullable();

            match driver {
                Driver::Postgres => {
                    table.index("subject_id").name("scarlett_slots_subject_lookup").algorithm("hash");
                }
                Driver::Sqlite => {
                    table
                        .index(["subject_id", "subject_type"])
                        .name("scarlett_slots_subject_lookup");
                }
                Driver::MySql | Driver::MariaDb => {}
            }
        })
        .await?;

    if mysql_family {
        db::query!(
            tx,
            "CREATE INDEX scarlett_slots_subject_lookup ON scarlett_subject_slots (`subject_id`(191), `subject_type`(191))"
        )
        .statement()
        .await?;
    }

    tx.schema()
        .create("scarlett_failures", |table| {
            table.uuid("id").primary();
            table
                .foreign_uuid("workflow_id")
                .references("scarlett_workflows")
                .restrict_on_delete();
            table
                .foreign_uuid("step_id")
                .unique()
                .references("scarlett_steps")
                .restrict_on_delete();
            table.string("cause");
            table.text("reason").nullable();
            table.json("snapshot");
            table.string("status").index();
            table.uuid("attempt").nullable().unique();
            table.integer("failures").default(0);
            table.timestamp("available_at").nullable();
            table.timestamp("lease_until").nullable();
            table.timestamp("sent_at").nullable();
            table.timestamp("publishing_until").nullable();
            table.timestamp("finished_at").nullable();
            table.text("error").nullable();
            table.timestamps();

            table
                .index(["workflow_id", "status"])
                .name("scarlett_failures_workflow_status_lookup");
        })
        .await?;

    tx.schema()
        .create("scarlett_throttles", |table| {
            table.string("id").length(64).primary();
            table.json("grants");
            table.big_integer("max_requests");
            table.big_integer("per_seconds");
            table.big_integer("expires_at").index();
        })
        .await
}
