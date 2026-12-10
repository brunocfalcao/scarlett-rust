use laravel::db::{self, col};
use laravel::str::Uuid;
use laravel::time::Timestamp;
use serde_json::Value;

use crate::clock;
use crate::config::{ExecutionOptions, ExecutionSnapshot, ScarlettConfig};
use crate::state::{ChildPhase, FailureCause, FailureStatus, StepState};

#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct WorkflowRecord {
    pub id: Uuid,
    pub status: String,
    pub started_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub archived_at: Option<Timestamp>,
    pub subject_type: Option<String>,
    pub subject_id: Option<String>,
    pub metadata: Option<Value>,
    pub title: Option<String>,
    pub description: Option<String>,
    pub canonical: Option<String>,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
}

impl WorkflowRecord {
    pub async fn find(id: Uuid) -> laravel::Result<Option<Self>> {
        db::query!("SELECT * FROM scarlett_workflows WHERE id = {id}")
            .select_one_as()
            .await
    }

    pub(crate) async fn lock(id: Uuid) -> laravel::Result<Option<Self>> {
        db::table("scarlett_workflows")
            .filter(col("id").eq(id))
            .lock_for_update()
            .first()
            .await
    }

    /// The workflows of one subject, oldest first.
    pub async fn for_subject(subject_type: &str, subject_id: &str) -> laravel::Result<Vec<Self>> {
        let rows: Vec<Self> = db::query!(
            "SELECT * FROM scarlett_workflows WHERE subject_type = {subject_type} AND subject_id = {subject_id}
             ORDER BY created_at, id"
        )
        .select_as()
        .await?;

        Ok(rows
            .into_iter()
            .filter(|workflow| {
                workflow.subject_type.as_deref() == Some(subject_type)
                    && workflow.subject_id.as_deref() == Some(subject_id)
            })
            .collect())
    }

    pub async fn steps(&self) -> laravel::Result<Vec<StepRecord>> {
        StepRecord::for_workflow(self.id).await
    }

    pub async fn failures(&self) -> laravel::Result<Vec<FailureRecord>> {
        FailureRecord::for_workflow(self.id).await
    }
}

#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct StepRecord {
    pub id: Uuid,
    pub workflow_id: Uuid,
    pub key: String,
    pub class: String,
    pub state: StepState,
    pub parent_key: Option<String>,
    pub rescues_key: Option<String>,
    pub dependencies: Value,
    pub inputs: Value,
    pub result: Option<Value>,
    pub has_result: bool,
    pub completion_state: Option<String>,
    pub priority: i64,
    pub queue: String,
    pub connection: Option<String>,
    pub attempt: Option<Uuid>,
    pub failures: i64,
    pub verifications: i64,
    pub action_completed: bool,
    pub available_at: Option<Timestamp>,
    pub lease_until: Option<Timestamp>,
    pub error: Option<String>,
    pub execution: Option<Value>,
    pub not_before: Option<Timestamp>,
    pub started_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub child_phase: Option<ChildPhase>,
    pub child_result_key: Option<String>,
    pub throttle_reservations: Option<Value>,
    pub title: Option<String>,
    pub description: Option<String>,
    pub canonical: Option<String>,
    pub signature: Option<Value>,
    pub arguments: Option<Value>,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
}

impl StepRecord {
    pub async fn find(id: Uuid) -> laravel::Result<Option<Self>> {
        db::query!("SELECT * FROM scarlett_steps WHERE id = {id}")
            .select_one_as()
            .await
    }

    /// The steps of a workflow in the order they were defined.
    pub async fn for_workflow(workflow_id: Uuid) -> laravel::Result<Vec<Self>> {
        db::table("scarlett_steps")
            .filter(col("workflow_id").eq(workflow_id))
            .order_by("created_at")
            .order_by("key")
            .get()
            .await
    }

    pub async fn by_key(workflow_id: Uuid, key: &str) -> laravel::Result<Option<Self>> {
        db::table("scarlett_steps")
            .filter(col("workflow_id").eq(workflow_id) & col("key").eq(key))
            .first()
            .await
    }

    pub(crate) async fn lock(workflow_id: Uuid, id: Uuid) -> laravel::Result<Option<Self>> {
        db::table("scarlett_steps")
            .filter(col("id").eq(id) & col("workflow_id").eq(workflow_id))
            .lock_for_update()
            .first()
            .await
    }

    pub(crate) async fn lock_for_workflow(workflow_id: Uuid) -> laravel::Result<Vec<Self>> {
        db::table("scarlett_steps")
            .filter(col("workflow_id").eq(workflow_id))
            .order_by(col("priority").desc())
            .order_by("created_at")
            .order_by("key")
            .lock_for_update()
            .get()
            .await
    }

    pub(crate) async fn has_children(&self) -> laravel::Result<bool> {
        let found: Option<Uuid> = db::table("scarlett_steps")
            .select(["id"])
            .filter(col("workflow_id").eq(self.workflow_id) & col("parent_key").eq(self.key.as_str()))
            .lock_for_update()
            .first()
            .await?;

        Ok(found.is_some())
    }

    pub fn next_failure_count(&self, verification: bool) -> i64 {
        (if verification {
            self.verifications
        } else {
            self.failures
        }) + 1
    }

    pub fn execution_options(&self, config: &ScarlettConfig) -> ExecutionSnapshot {
        self.execution
            .clone()
            .and_then(|execution| serde_json::from_value(execution).ok())
            .or_else(|| ExecutionOptions::default().snapshot(config).ok())
            .unwrap_or(ExecutionSnapshot {
                worker_timeout: config.worker_timeout,
                lease_seconds: config.lease_seconds,
                retry: config.retry.clone(),
                verification: config.verification.clone(),
            })
    }

    pub fn dependency_keys(&self) -> Vec<String> {
        self.dependencies
            .as_array()
            .map(|keys| keys.iter().filter_map(Value::as_str).map(str::to_owned).collect())
            .unwrap_or_default()
    }

    pub(crate) fn lease_is_live(&self) -> bool {
        self.lease_until.is_some_and(clock::is_future)
    }

    /// Write every column the engine changes. The row is locked by the caller's transaction.
    pub(crate) async fn save(&mut self) -> laravel::Result<()> {
        let now = clock::now();
        let state = self.state.as_str();
        let child_phase = self.child_phase.map(ChildPhase::as_str);
        let step = &*self;

        db::query!(
            "UPDATE scarlett_steps SET
                state = {state}, attempt = {step.attempt}, failures = {step.failures},
                verifications = {step.verifications}, action_completed = {step.action_completed},
                available_at = {step.available_at}, lease_until = {step.lease_until}, error = {step.error},
                result = {step.result}, has_result = {step.has_result}, completion_state = {step.completion_state},
                child_phase = {child_phase}, child_result_key = {step.child_result_key},
                started_at = {step.started_at}, finished_at = {step.finished_at},
                throttle_reservations = {step.throttle_reservations}, updated_at = {now}
             WHERE id = {step.id}"
        )
        .update()
        .await?;

        self.updated_at = Some(now);

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct FailureRecord {
    pub id: Uuid,
    pub workflow_id: Uuid,
    pub step_id: Uuid,
    pub cause: FailureCause,
    pub reason: Option<String>,
    pub snapshot: Value,
    pub status: FailureStatus,
    pub attempt: Option<Uuid>,
    pub failures: i64,
    pub available_at: Option<Timestamp>,
    pub lease_until: Option<Timestamp>,
    pub sent_at: Option<Timestamp>,
    pub publishing_until: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
    pub error: Option<String>,
}

impl FailureRecord {
    pub async fn find(id: Uuid) -> laravel::Result<Option<Self>> {
        db::query!("SELECT * FROM scarlett_failures WHERE id = {id}")
            .select_one_as()
            .await
    }

    pub async fn for_step(step_id: Uuid) -> laravel::Result<Option<Self>> {
        db::query!("SELECT * FROM scarlett_failures WHERE step_id = {step_id}")
            .select_one_as()
            .await
    }

    pub async fn for_workflow(workflow_id: Uuid) -> laravel::Result<Vec<Self>> {
        db::query!("SELECT * FROM scarlett_failures WHERE workflow_id = {workflow_id} ORDER BY created_at, id")
            .select_as()
            .await
    }

    pub(crate) async fn lock(workflow_id: Uuid, id: Uuid) -> laravel::Result<Option<Self>> {
        db::table("scarlett_failures")
            .filter(col("id").eq(id) & col("workflow_id").eq(workflow_id))
            .lock_for_update()
            .first()
            .await
    }

    pub(crate) async fn lock_for_workflow(workflow_id: Uuid) -> laravel::Result<Vec<Self>> {
        db::table("scarlett_failures")
            .filter(col("workflow_id").eq(workflow_id))
            .order_by("created_at")
            .order_by("id")
            .lock_for_update()
            .get()
            .await
    }

    pub(crate) fn lease_is_live(&self) -> bool {
        self.lease_until.is_some_and(clock::is_future)
    }

    pub(crate) async fn save(&self) -> laravel::Result<()> {
        let now = clock::now();
        let status = self.status.as_str();
        let failure = self;

        db::query!(
            "UPDATE scarlett_failures SET
                status = {status}, attempt = {failure.attempt}, failures = {failure.failures},
                available_at = {failure.available_at}, lease_until = {failure.lease_until},
                sent_at = {failure.sent_at}, publishing_until = {failure.publishing_until},
                finished_at = {failure.finished_at}, error = {failure.error}, updated_at = {now}
             WHERE id = {failure.id}"
        )
        .update()
        .await?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct HistoryRecord {
    pub id: i64,
    pub step_id: Uuid,
    pub attempt: Option<Uuid>,
    pub from_state: String,
    pub to_state: String,
    pub reason: Option<String>,
    pub created_at: Timestamp,
}

impl HistoryRecord {
    pub async fn for_step(step_id: Uuid) -> laravel::Result<Vec<Self>> {
        db::query!("SELECT * FROM scarlett_history WHERE step_id = {step_id} ORDER BY id")
            .select_as()
            .await
    }
}

#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct DeliveryRecord {
    pub id: Uuid,
    pub step_id: Uuid,
    pub attempt: Uuid,
    pub available_at: Timestamp,
    pub sent_at: Option<Timestamp>,
    pub publishing_until: Option<Timestamp>,
}

impl DeliveryRecord {
    pub async fn for_step(step_id: Uuid) -> laravel::Result<Vec<Self>> {
        db::query!("SELECT * FROM scarlett_deliveries WHERE step_id = {step_id} ORDER BY created_at, id")
            .select_as()
            .await
    }
}

#[cfg(test)]
impl StepRecord {
    /// A step row that exists only in memory, for tests of pure graph logic.
    pub(crate) fn blank(key: &str, parent_key: Option<&str>) -> Self {
        Self {
            id: Uuid::nil(),
            workflow_id: Uuid::nil(),
            key: key.to_owned(),
            class: "blank".to_owned(),
            state: StepState::Pending,
            parent_key: parent_key.map(str::to_owned),
            rescues_key: None,
            dependencies: Value::Array(Vec::new()),
            inputs: Value::Object(serde_json::Map::new()),
            result: None,
            has_result: false,
            completion_state: None,
            priority: 0,
            queue: "scarlett".to_owned(),
            connection: None,
            attempt: None,
            failures: 0,
            verifications: 0,
            action_completed: false,
            available_at: None,
            lease_until: None,
            error: None,
            execution: None,
            not_before: None,
            started_at: None,
            finished_at: None,
            child_phase: None,
            child_result_key: None,
            throttle_reservations: None,
            title: None,
            description: None,
            canonical: None,
            signature: None,
            arguments: None,
            created_at: None,
            updated_at: None,
        }
    }
}
