//! Scarlett: a durable workflow engine for Laravel for Rust.
//!
//! Workflows are staged graphs of steps stored in PostgreSQL, MySQL/MariaDB, or SQLite and moved
//! forward by plain queue jobs. See the README and `docs/` for a tour and PARITY.md for how each
//! part maps to PHP Scarlett.

mod admission;
pub mod clock;
pub mod commands;
mod config;
mod definition;
mod delivery;
mod engine;
mod error;
mod failures;
mod history;
mod inputs;
mod jobs;
pub mod keeper;
pub mod lock;
pub mod policies;
pub mod policy;
mod records;
mod runner;
mod signature;
mod slots;
mod state;
mod step;
mod throttle;
pub mod work;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel::str::Uuid;
use laravel::time::{Timestamp, ToSpan};
use serde_json::Value;

pub use async_trait::async_trait;

pub use crate::config::{ExecutionOptions, ExecutionSnapshot, RetrySettings, ScarlettConfig, ThrottlePolicy};
pub use crate::definition::{Input, MAX_KEY_LENGTH, Node, Subject, SubjectSlot, Workflow};
pub use crate::delivery::{Dispatch, QueueTransport, Transport};
pub use crate::error::MAX_JSON_DEPTH;
pub use crate::error::{
    InvalidArgument, LogicError, RecordNotFound, StepPanicked, Throttled, TransitionNotAllowed, describe,
};
pub use crate::history::DEFAULT_BATCH_SIZE;
pub use crate::jobs::{ExecuteFailure, ExecuteStep};
pub use crate::lock::{StepLock, WhenBusy, exclusively};
pub use crate::policies::{
    BudgetRetryPolicy, ExceptionHandler, InputExceptionHandler, NeverRerunLostWork, RetryPolicy,
};
pub use crate::policy::{RetryLater, StepPolicy};
pub use crate::records::{DeliveryRecord, FailureRecord, HistoryRecord, StepRecord, WorkflowRecord};
pub use crate::signature::Invocation;
pub use crate::slots::LockedWorkflow;
pub use crate::state::{ChildPhase, FailureCause, FailureStatus, Phase, StepState};
pub use crate::step::{ChildPlan, Context, Decision, Failure, Inputs, Outcome, Parameter, Step, StepType, Throttle};
pub use crate::throttle::RateLimit;
pub use crate::work::Work;

use crate::engine::{Applied, StepOp};
use crate::step::GuardedWrite;

laravel::db::migrations!(fn migrations = "database/migrations");

type DaemonTick = Arc<dyn Fn(u64) -> BoxFuture<'static, ()> + Send + Sync>;

struct Inner {
    config: ScarlettConfig,
    steps: HashMap<&'static str, StepType>,
    duplicate_steps: Vec<&'static str>,
    retry_policy: Arc<dyn RetryPolicy>,
    input_exception_handler: Arc<dyn ExceptionHandler>,
    transport: Arc<dyn Transport>,
    daemon_tick: Option<DaemonTick>,
}

/// Registers Scarlett with an application: its migrations, commands, jobs and the engine service.
///
/// ```text
/// Application::configure().with_providers(|providers| {
///     providers.add(ScarlettServiceProvider::new().step::<SendInvoice>().step::<NotifyOwner>());
/// })
/// ```
#[derive(Clone)]
pub struct ScarlettServiceProvider {
    config: ScarlettConfig,
    steps: HashMap<&'static str, StepType>,
    duplicate_steps: Vec<&'static str>,
    retry_policy: Arc<dyn RetryPolicy>,
    input_exception_handler: Arc<dyn ExceptionHandler>,
    transport: Arc<dyn Transport>,
    daemon_tick: Option<DaemonTick>,
    retention_days: Option<i64>,
}

impl Default for ScarlettServiceProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl ScarlettServiceProvider {
    pub fn new() -> Self {
        Self {
            config: ScarlettConfig::default(),
            steps: HashMap::new(),
            duplicate_steps: Vec::new(),
            retry_policy: Arc::new(BudgetRetryPolicy),
            input_exception_handler: Arc::new(InputExceptionHandler::new()),
            transport: Arc::new(QueueTransport),
            daemon_tick: None,
            retention_days: None,
        }
    }

    /// Schedule the housekeeping: settled workflows are archived every hour once they are `days`
    /// old, and purged every night at 02:05 once they have been archived for `days`.
    pub fn schedule_retention(mut self, days: i64) -> Self {
        self.retention_days = Some(days.max(1));
        self
    }

    pub fn config(mut self, config: ScarlettConfig) -> Self {
        self.config = config;
        self
    }

    pub fn configure(mut self, change: impl FnOnce(&mut ScarlettConfig)) -> Self {
        change(&mut self.config);
        self
    }

    /// Make a step type known to the engine under its `NAME`. Registering two different Rust types
    /// under the same `NAME` is rejected when the engine validates its configuration.
    pub fn step<S: Step>(mut self) -> Self {
        let step_type = StepType::of::<S>();
        if let Some(existing) = self.steps.get(S::NAME)
            && existing.type_id != step_type.type_id
            && !self.duplicate_steps.contains(&S::NAME)
        {
            self.duplicate_steps.push(S::NAME);
        }
        self.steps.insert(S::NAME, step_type);
        self
    }

    pub fn retry_policy(mut self, policy: impl RetryPolicy) -> Self {
        self.retry_policy = Arc::new(policy);
        self
    }

    pub fn input_exception_handler(mut self, handler: impl ExceptionHandler) -> Self {
        self.input_exception_handler = Arc::new(handler);
        self
    }

    pub fn transport(mut self, transport: impl Transport) -> Self {
        self.transport = Arc::new(transport);
        self
    }

    /// Called by `scarlett:daemon` on every heartbeat, for example to record a readiness timestamp.
    pub fn on_daemon_tick<F, Fut>(mut self, tick: F) -> Self
    where
        F: Fn(u64) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.daemon_tick = Some(Arc::new(move |number| Box::pin(tick(number))));
        self
    }

    pub fn build(&self) -> Scarlett {
        Scarlett {
            inner: Arc::new(Inner {
                config: self.config.clone(),
                steps: self.steps.clone(),
                duplicate_steps: self.duplicate_steps.clone(),
                retry_policy: Arc::clone(&self.retry_policy),
                input_exception_handler: Arc::clone(&self.input_exception_handler),
                transport: Arc::clone(&self.transport),
                daemon_tick: self.daemon_tick.clone(),
            }),
        }
    }
}

impl ServiceProvider for ScarlettServiceProvider {
    fn register(&self, app: &mut Registrar) {
        app.migrations().add(migrations());
        app.instance(self.build());
        app.discover(env!("CARGO_CRATE_NAME"));

        if let Some(days) = self.retention_days {
            app.schedule()
                .command(format!("scarlett:archive --days={days}"))
                .hourly()
                .without_overlapping_for(60.minutes());
            app.schedule()
                .command(format!("scarlett:purge --days={days}"))
                .daily_at("02:05")
                .without_overlapping_for(60.minutes());
        }
    }
}

/// How `scarlett:daemon` paces itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonOptions {
    pub sleep: Duration,
    pub recover_every: i64,
    pub ticks: u64,
}

impl Default for DaemonOptions {
    fn default() -> Self {
        Self {
            sleep: Duration::from_secs(1),
            recover_every: 15,
            ticks: 0,
        }
    }
}

/// The engine. Cheap to clone; resolve it from the container with [`Scarlett::resolve`] or
/// `Inject<Scarlett>`.
#[derive(Clone)]
pub struct Scarlett {
    inner: Arc<Inner>,
}

impl Scarlett {
    /// The engine of the current application.
    pub async fn resolve() -> laravel::Result<Self> {
        Ok((*laravel::resolve::<Self>().await?).clone())
    }

    pub fn config(&self) -> &ScarlettConfig {
        &self.inner.config
    }

    pub(crate) fn validate(&self) -> laravel::Result<()> {
        if let Some(name) = self.inner.duplicate_steps.first() {
            return Err(error::invalid(format!(
                "Duplicate Scarlett step registration for name `{name}`."
            )));
        }

        self.inner.config.validate()
    }

    pub fn step_type(&self, name: &str) -> Option<&StepType> {
        self.inner.steps.get(name)
    }

    pub fn retry_policy(&self) -> &dyn RetryPolicy {
        self.inner.retry_policy.as_ref()
    }

    pub(crate) fn input_exception_handler(&self) -> &dyn ExceptionHandler {
        self.inner.input_exception_handler.as_ref()
    }

    pub(crate) fn transport(&self) -> &dyn Transport {
        self.inner.transport.as_ref()
    }

    /// Admit a workflow: validate it, store its steps and dependency graph, and release its first
    /// stage in the same transaction.
    pub async fn start(&self, definition: Workflow) -> laravel::Result<WorkflowRecord> {
        engine::start(self, definition).await
    }

    /// Start one step as a workflow of its own.
    pub async fn start_work(&self, work: Work) -> laravel::Result<WorkflowRecord> {
        self.start(work.workflow()).await
    }

    /// Run `operation` in a transaction that holds admission open, so a cooldown cannot begin
    /// between the caller's own writes and the workflows it starts.
    pub async fn with_admission<T, F>(&self, operation: F) -> laravel::Result<T>
    where
        F: AsyncFnOnce() -> laravel::Result<T> + Clone,
    {
        self.validate()?;

        laravel::db::transaction_with_attempts(self.config().attempts(), async move |_tx| {
            admission::lock_shared().await?;

            operation().await
        })
        .await
    }

    pub async fn replace<F>(&self, slot: SubjectSlot, prepare: F) -> laravel::Result<Option<WorkflowRecord>>
    where
        F: AsyncFnOnce(Option<WorkflowRecord>) -> laravel::Result<Option<Workflow>> + Clone,
    {
        slots::replace(self, slot, prepare).await
    }

    pub async fn current(&self, slot: &SubjectSlot) -> laravel::Result<Option<Uuid>> {
        slots::current(slot).await
    }

    pub async fn current_for_subjects(
        &self,
        subject_type: &str,
        subject_ids: &[String],
        slot_name: &str,
    ) -> laravel::Result<HashMap<String, Uuid>> {
        slots::current_for_subjects(subject_type, subject_ids, slot_name).await
    }

    pub async fn delete_subject<F>(&self, subject: Subject, guards: Vec<Subject>, prepare: F) -> laravel::Result<bool>
    where
        F: AsyncFnOnce(Vec<LockedWorkflow>) -> laravel::Result<bool> + Clone,
    {
        slots::delete_subject(self, subject, guards, prepare).await
    }

    /// Take a queued, due attempt and start its lease. `None` when the token is stale.
    pub async fn claim(&self, step_id: Uuid, attempt: Uuid) -> laravel::Result<Option<StepRecord>> {
        match engine::mutate(self, step_id, StepOp::Claim { attempt }).await? {
            Applied::Claimed(step) => Ok(Some(*step)),
            _ => Ok(None),
        }
    }

    pub async fn is_current(&self, step_id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
        Ok(StepRecord::find(step_id)
            .await?
            .is_some_and(|step| engine::owned_by(&step, attempt)))
    }

    pub async fn heartbeat(&self, step_id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
        Ok(engine::mutate(self, step_id, StepOp::Heartbeat { attempt })
            .await?
            .happened())
    }

    pub async fn save_action(&self, step_id: Uuid, attempt: Uuid, result: Value) -> laravel::Result<bool> {
        error::storable(&result, "The step result")?;

        Ok(engine::mutate(self, step_id, StepOp::SaveAction { attempt, result })
            .await?
            .happened())
    }

    /// Store what the attempt is about to be invoked with. Returns false, and changes nothing, when
    /// the attempt no longer owns the step.
    pub async fn save_arguments(
        &self,
        step_id: Uuid,
        attempt: Uuid,
        invocation: Invocation,
        parameters: Value,
    ) -> laravel::Result<bool> {
        error::storable(&parameters, "The argument snapshot")?;

        signature::record(self, step_id, attempt, invocation, parameters).await
    }

    pub async fn finish(&self, step_id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
        Ok(engine::mutate(self, step_id, StepOp::Finish { attempt })
            .await?
            .happened())
    }

    pub async fn decide(&self, step_id: Uuid, attempt: Uuid, decision: Decision) -> laravel::Result<bool> {
        self.decide_as(step_id, attempt, decision, None, false, FailureCause::Decided)
            .await
    }

    pub async fn decide_as(
        &self,
        step_id: Uuid,
        attempt: Uuid,
        decision: Decision,
        error: Option<String>,
        verification: bool,
        cause: FailureCause,
    ) -> laravel::Result<bool> {
        let op = StepOp::Decide {
            attempt,
            decision: Box::new(decision),
            error,
            verification,
            cause,
        };

        Ok(engine::mutate(self, step_id, op).await?.happened())
    }

    /// Cancel a step that has not started, or also a running one with `including_running`.
    pub async fn cancel(&self, step_id: Uuid, including_running: bool) -> laravel::Result<bool> {
        Ok(engine::mutate(self, step_id, StepOp::Cancel { including_running })
            .await?
            .happened())
    }

    /// Cancel every unsettled step of a workflow and the failure hooks it still owes.
    pub async fn cancel_workflow(&self, workflow_id: Uuid) -> laravel::Result<bool> {
        engine::cancel_workflow(self, workflow_id).await
    }

    pub async fn while_current<F, Fut>(&self, step_id: Uuid, attempt: Uuid, write: F) -> laravel::Result<bool>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static,
    {
        self.while_current_boxed(step_id, attempt, Arc::new(move || Box::pin(write())))
            .await
    }

    pub(crate) async fn while_current_boxed(
        &self,
        step_id: Uuid,
        attempt: Uuid,
        write: GuardedWrite,
    ) -> laravel::Result<bool> {
        Ok(engine::mutate(self, step_id, StepOp::WhileCurrent { attempt, write })
            .await?
            .happened())
    }

    pub(crate) async fn reserve(&self, step_id: Uuid, attempt: Uuid, limit: RateLimit) -> laravel::Result<Option<u64>> {
        match engine::mutate(self, step_id, StepOp::Reserve { attempt, limit }).await? {
            Applied::Reserved(delay) => Ok(delay),
            _ => Err(error::logic(
                "Only a current running attempt can reserve throttle capacity.",
            )),
        }
    }

    /// Take back one step: retry it when its lease expired, or resend its delivery when it is queued,
    /// due, and its message was lost.
    pub async fn recover(&self, step_id: Uuid) -> laravel::Result<bool> {
        Ok(engine::mutate(self, step_id, StepOp::Recover).await?.happened())
    }

    pub async fn stalled(&self, workflow_id: Option<Uuid>) -> laravel::Result<bool> {
        engine::stalled(self, workflow_id).await
    }

    /// One recovery pass over running workflows. Returns how many executions were recovered.
    pub async fn resume(&self, workflow_id: Option<Uuid>) -> laravel::Result<u64> {
        engine::resume(self, workflow_id).await
    }

    pub async fn cooldown(&self) -> laravel::Result<()> {
        admission::cooldown(self).await
    }

    pub async fn reopen(&self) -> laravel::Result<()> {
        admission::reopen(self).await
    }

    /// Run one attempt of a step, as the queue job does.
    pub async fn run_step(&self, step_id: Uuid, attempt: Uuid) -> laravel::Result<()> {
        Box::pin(runner::run(self, step_id, attempt)).await
    }

    /// Run one attempt of a failure hook, as the queue job does.
    pub async fn run_failure(&self, failure_id: Uuid, attempt: Uuid) -> laravel::Result<()> {
        Box::pin(failures::run(self, failure_id, attempt)).await
    }

    /// Take a queued, due failure hook attempt and start its lease.
    pub async fn claim_failure(&self, failure_id: Uuid, attempt: Uuid) -> laravel::Result<Option<FailureRecord>> {
        failures::claim(self, failure_id, attempt).await
    }

    /// Settle a failure hook attempt that still owns its lease. False when the attempt is stale.
    pub async fn complete_failure(&self, failure_id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
        failures::complete(self, failure_id, attempt).await
    }

    /// Take back one failure hook: retry it when its lease expired, or resend it when its message
    /// was lost.
    pub async fn recover_failure(&self, failure_id: Uuid) -> laravel::Result<bool> {
        failures::recover(self, failure_id).await
    }

    /// The context a step attempt, or with `failure_id` a failure hook attempt, works under.
    pub fn context(
        &self,
        workflow_id: Uuid,
        step_id: Uuid,
        attempt: Uuid,
        failures: i64,
        failure_id: Option<Uuid>,
    ) -> Context {
        Context {
            workflow_id,
            step_id,
            attempt,
            failures,
            failure_id,
            scarlett: self.clone(),
        }
    }

    /// Publish a workflow's unsent deliveries now.
    pub async fn flush(&self, workflow_id: Uuid) {
        delivery::flush(self, workflow_id).await;
    }

    pub(crate) async fn failure_is_current(&self, failure_id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
        failures::is_current(failure_id, attempt).await
    }

    pub(crate) async fn failure_heartbeat(&self, failure_id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
        failures::heartbeat(self, failure_id, attempt).await
    }

    pub(crate) async fn failure_can_retry(&self, failure_id: Uuid, attempt: Uuid) -> laravel::Result<bool> {
        failures::can_retry(self, failure_id, attempt).await
    }

    pub(crate) async fn failure_while_current(
        &self,
        failure_id: Uuid,
        attempt: Uuid,
        write: GuardedWrite,
    ) -> laravel::Result<bool> {
        failures::while_current(self, failure_id, attempt, write).await
    }

    pub async fn archive(&self, workflow_id: Uuid) -> laravel::Result<bool> {
        history::archive(self, workflow_id).await
    }

    pub async fn archive_before(&self, before: Timestamp, batch_size: i64) -> laravel::Result<u64> {
        history::archive_before(self, before, batch_size).await
    }

    pub async fn purge(&self, before: Timestamp, batch_size: i64) -> laravel::Result<u64> {
        history::purge(self, before, batch_size).await
    }

    pub async fn delete(&self, workflow_id: Uuid, including_running: bool) -> laravel::Result<bool> {
        history::delete(self, workflow_id, including_running).await
    }

    pub async fn prune_throttles(&self, batch_size: i64) -> laravel::Result<u64> {
        throttle::prune_expired(batch_size).await
    }

    /// The loop behind `scarlett:daemon`: a recovery pass every `recover_every` seconds and a
    /// heartbeat on every tick. A failed pass is logged and the loop goes on. Returns the tick count.
    pub async fn daemon(&self, options: &DaemonOptions, stopped: impl Fn() -> bool) -> laravel::Result<u64> {
        let mut last_recovery: Option<Timestamp> = None;
        let mut last_warning: Option<Timestamp> = None;
        let mut tick = 0;

        loop {
            tick += 1;

            let now = clock::now();
            if last_recovery.is_none_or(|last| now >= clock::after(last, options.recover_every)) {
                last_recovery = Some(now);

                if let Err(error) = self.resume(None).await {
                    tracing::error!(error = %error, "Scarlett recovery pass failed");
                }
            }

            if let Err(error) = keeper::record_heartbeat(self).await
                && last_warning.is_none_or(|last| now >= clock::after(last, 60))
            {
                last_warning = Some(now);
                tracing::warn!(error = %error, "Scarlett could not record the keeper heartbeat");
            }

            if let Some(heartbeat) = &self.inner.daemon_tick {
                heartbeat(tick).await;
            }

            if (options.ticks != 0 && tick >= options.ticks) || stopped() {
                break;
            }

            tokio::time::sleep(options.sleep).await;

            if stopped() {
                break;
            }
        }

        Ok(tick)
    }
}
