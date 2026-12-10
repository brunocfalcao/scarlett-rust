use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use laravel::str::Uuid;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::Scarlett;
use crate::config::ExecutionOptions;
use crate::definition::Node;
use crate::error::invalid;
use crate::policy::{self, RetryLater, StepPolicy};
use crate::records::{FailureRecord, StepRecord};
use crate::state::{FailureCause, StepState};
use crate::throttle::RateLimit;

/// A unit of work in a workflow.
///
/// A step type is registered with the provider under [`Step::NAME`], which is what the database keeps,
/// so renaming the Rust type does not strand stored workflows.
#[async_trait]
pub trait Step: Send + Sized + 'static {
    /// The stable name stored with each step row.
    const NAME: &'static str;

    /// Whether a failure hook is queued when this step ends as failed or stopped.
    const HANDLES_FAILURE: bool = false;

    /// Whether a run whose worker was lost may start again. Read only by
    /// [`crate::policies::NeverRerunLostWork`]; the default budget policy starts every step again.
    const RERUNS_AFTER_LOST_WORKER: bool = true;

    /// When set, a run that exceeds its worker timeout fails at once with this reason instead of
    /// waiting for its lease to expire.
    const FAILS_ON_TIMEOUT: Option<&'static str> = None;

    /// Opt-in settings: a retry budget, a backoff, a time limit and a rule for each kind of error.
    /// They drive the defaults of `execution_options` and `on_exception`.
    const POLICY: Option<StepPolicy> = None;

    fn execution_options() -> ExecutionOptions {
        Self::POLICY.map_or_else(ExecutionOptions::default, |policy| policy.execution_options())
    }

    /// The inputs this step accepts. When given, a workflow is refused at admission if a required
    /// input is missing or an unknown one is passed.
    fn parameters() -> Option<Vec<Parameter>> {
        None
    }

    /// Build the step from its resolved inputs.
    fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self>;

    async fn throttle(&mut self, _context: &Context) -> laravel::Result<Option<Box<dyn Throttle>>> {
        Ok(None)
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok(None)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome>;

    async fn verify(&mut self, _context: &Context, _result: &Value) -> laravel::Result<bool> {
        Ok(true)
    }

    /// Under a [`StepPolicy`]: whether this error is worth another attempt.
    fn retries(&self, _error: &laravel::Error) -> bool {
        false
    }

    /// Under a [`StepPolicy`]: the wait before the attempt `retries` asked for, instead of the
    /// step's backoff.
    fn retry_delay(&self, _error: &laravel::Error, _context: &Context) -> Option<u64> {
        None
    }

    /// Under a [`StepPolicy`]: whether the step completes in spite of this error. Asked only once
    /// no retry is left to try.
    fn ignores(&mut self, _error: &laravel::Error) -> bool {
        false
    }

    /// Under a [`StepPolicy`]: the reason saved on the failed step and handed to its failure hook.
    fn failure_reason(&self, error: &laravel::Error) -> String {
        policy::reason_of(error)
    }

    /// Without a policy every error is retried until the budget runs out. With one, the error is
    /// sorted: a wait the step asked for, a passing or a permanent database error, an error the
    /// step retries or ignores, and failure for the rest.
    async fn on_exception(&mut self, error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        if let Some(later) = error.downcast_ref::<RetryLater>() {
            return Ok(Decision::retry_after(later.seconds));
        }
        let Some(policy) = Self::POLICY else {
            return Ok(Decision::retry());
        };
        if policy.fail_on_any_exception {
            return Ok(Decision::fail().reason(self.failure_reason(error)));
        }

        let may_retry = policy.failure_stops_workflow || context.can_retry().await?;
        if may_retry && policy::is_passing_database_error(error) {
            return Ok(Decision::retry_after(policy::passing_database_delay(context.failures)));
        }
        if policy.failure_stops_workflow && policy::is_permanent_database_error(error) {
            return Ok(Decision::fail().reason(self.failure_reason(error)));
        }
        if may_retry && self.retries(error) {
            return Ok(self
                .retry_delay(error, context)
                .map_or_else(Decision::retry, Decision::retry_after));
        }
        if self.ignores(error) {
            return Ok(Decision::complete(Value::Null));
        }

        Ok(Decision::fail().reason(self.failure_reason(error)))
    }

    async fn on_failure(&mut self, context: &Context, failure: &Failure) -> laravel::Result<()> {
        Self::on_failure_without_instance(context, failure).await
    }

    /// The failure hook when the step cannot be built, for example because an input is gone.
    async fn on_failure_without_instance(_context: &Context, _failure: &Failure) -> laravel::Result<()> {
        Err(laravel::Error::msg(
            "Cannot restore the step for failure handling. Implement on_failure_without_instance using persisted identifiers.",
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Parameter {
    pub name: &'static str,
    pub required: bool,
}

impl Parameter {
    pub const fn required(name: &'static str) -> Self {
        Self { name, required: true }
    }

    pub const fn optional(name: &'static str) -> Self {
        Self { name, required: false }
    }
}

/// The resolved inputs of a step, by name.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Inputs(pub Map<String, Value>);

impl Inputs {
    pub fn raw(&self, name: &str) -> Option<&Value> {
        self.0.get(name)
    }

    pub fn get<T: DeserializeOwned>(&self, name: &str) -> laravel::Result<T> {
        let value = self
            .0
            .get(name)
            .ok_or_else(|| invalid(format!("Missing input {name}.")))?;

        serde_json::from_value(value.clone()).map_err(|error| invalid(format!("Invalid input {name}: {error}")))
    }

    pub fn optional<T: DeserializeOwned>(&self, name: &str) -> laravel::Result<Option<T>> {
        match self.0.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(_) => self.get(name).map(Some),
        }
    }

    /// Every input as one deserialized struct.
    pub fn parse<T: DeserializeOwned>(&self) -> laravel::Result<T> {
        serde_json::from_value(Value::Object(self.0.clone()))
            .map_err(|error| invalid(format!("Invalid inputs: {error}")))
    }
}

/// What `handle` produced: a result, or a plan of children to run before the step concludes.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Value(Value),
    Children(ChildPlan),
}

impl Outcome {
    pub fn none() -> Self {
        Self::Value(Value::Null)
    }

    pub fn value(value: impl Into<Value>) -> Self {
        Self::Value(value.into())
    }

    pub fn children(nodes: impl Into<Vec<Node>>) -> ChildPlan {
        ChildPlan {
            nodes: nodes.into(),
            result: Value::Null,
            result_from: None,
        }
    }
}

impl From<Value> for Outcome {
    fn from(value: Value) -> Self {
        Self::Value(value)
    }
}

impl From<ChildPlan> for Outcome {
    fn from(plan: ChildPlan) -> Self {
        Self::Children(plan)
    }
}

/// Children admitted while the parent runs. The parent takes `result`, or the result of the direct
/// child named by `result_from`.
#[derive(Debug, Clone, PartialEq)]
pub struct ChildPlan {
    pub nodes: Vec<Node>,
    pub result: Value,
    pub result_from: Option<String>,
}

impl ChildPlan {
    pub fn result(mut self, result: impl Into<Value>) -> Self {
        self.result = result.into();
        self
    }

    pub fn result_from(mut self, key: impl Into<String>) -> Self {
        self.result_from = Some(key.into());
        self
    }
}

/// What happens to an attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct Decision {
    pub state: Option<StepState>,
    pub result: Value,
    pub delay: Option<i64>,
    pub throttled: bool,
    pub produces_result: bool,
    pub reason: Option<String>,
    pub children: Option<ChildPlan>,
}

impl Decision {
    fn new(state: Option<StepState>) -> Self {
        Self {
            state,
            result: Value::Null,
            delay: None,
            throttled: false,
            produces_result: false,
            reason: None,
            children: None,
        }
    }

    pub fn complete(result: impl Into<Value>) -> Self {
        Self {
            result: result.into(),
            produces_result: true,
            ..Self::new(Some(StepState::Completed))
        }
    }

    pub fn children(plan: ChildPlan) -> Self {
        Self {
            result: plan.result.clone(),
            children: Some(plan),
            ..Self::new(Some(StepState::Completed))
        }
    }

    pub fn skip() -> Self {
        Self::new(Some(StepState::Skipped))
    }

    pub fn stop() -> Self {
        Self::new(Some(StepState::Stopped))
    }

    pub fn fail() -> Self {
        Self::new(Some(StepState::Failed))
    }

    pub fn retry() -> Self {
        Self::new(None)
    }

    pub fn retry_after(seconds: u64) -> Self {
        Self {
            delay: Some(clamp(seconds)),
            ..Self::new(None)
        }
    }

    /// Run again after `seconds` without spending an attempt.
    pub fn throttle(seconds: u64) -> Self {
        Self {
            delay: Some(clamp(seconds)),
            throttled: true,
            ..Self::new(None)
        }
    }

    pub fn reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }
}

fn clamp(seconds: u64) -> i64 {
    i64::try_from(seconds).unwrap_or(i64::MAX)
}

/// What a running step, or a running failure hook, knows about its own attempt.
#[derive(Clone)]
pub struct Context {
    pub workflow_id: Uuid,
    pub step_id: Uuid,
    pub attempt: Uuid,
    pub failures: i64,
    pub failure_id: Option<Uuid>,
    pub(crate) scarlett: Scarlett,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Context")
            .field("workflow_id", &self.workflow_id)
            .field("step_id", &self.step_id)
            .field("attempt", &self.attempt)
            .field("failures", &self.failures)
            .field("failure_id", &self.failure_id)
            .finish()
    }
}

impl Context {
    pub fn scarlett(&self) -> &Scarlett {
        &self.scarlett
    }

    /// Whether this attempt still owns its work: same token, still running, lease not expired.
    pub async fn is_current(&self) -> laravel::Result<bool> {
        match self.failure_id {
            Some(failure_id) => self.scarlett.failure_is_current(failure_id, self.attempt).await,
            None => self.scarlett.is_current(self.step_id, self.attempt).await,
        }
    }

    /// Extend the lease. Returns false when the attempt no longer owns its work.
    pub async fn heartbeat(&self) -> laravel::Result<bool> {
        match self.failure_id {
            Some(failure_id) => self.scarlett.failure_heartbeat(failure_id, self.attempt).await,
            None => self.scarlett.heartbeat(self.step_id, self.attempt).await,
        }
    }

    /// Whether a retry decided now would run again, or exhaust the budget.
    pub async fn can_retry(&self) -> laravel::Result<bool> {
        if let Some(failure_id) = self.failure_id {
            return self.scarlett.failure_can_retry(failure_id, self.attempt).await;
        }

        let Some(step) = StepRecord::find(self.step_id).await? else {
            return Ok(false);
        };
        if !self.is_current().await? {
            return Ok(false);
        }

        let verification = step.action_completed;

        Ok(self.scarlett.retry_policy().permits(
            step.next_failure_count(verification),
            verification,
            Some(&step),
            &self.scarlett,
        ))
    }

    /// Run `write` in the transaction that holds this attempt's row lock, only if the attempt still
    /// owns its work. Returns whether it ran.
    pub async fn while_current<F, Fut>(&self, write: F) -> laravel::Result<bool>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static,
    {
        let write: GuardedWrite = Arc::new(move || Box::pin(write()));

        match self.failure_id {
            Some(failure_id) => {
                self.scarlett
                    .failure_while_current(failure_id, self.attempt, write)
                    .await
            }
            None => {
                self.scarlett
                    .while_current_boxed(self.step_id, self.attempt, write)
                    .await
            }
        }
    }

    /// The named rate limit from the configured throttles, shared by every step that passes `key`.
    pub fn rate_limit(&self, name: impl Into<String>, key: impl Into<String>) -> laravel::Result<RateLimit> {
        RateLimit::new(&self.scarlett, name, key)
    }
}

pub(crate) type GuardedWrite = Arc<dyn Fn() -> BoxFuture<'static, laravel::Result<()>> + Send + Sync>;

/// Holds a step back before it acts. `delay` returns the seconds to wait, or `None` to proceed.
#[async_trait]
pub trait Throttle: Send + Sync {
    async fn delay(&self, context: &Context) -> laravel::Result<Option<u64>>;
}

/// What a failure hook is told about the step that failed.
#[derive(Debug, Clone, PartialEq)]
pub struct Failure {
    pub id: Uuid,
    pub cause: FailureCause,
    pub reason: Option<String>,
    pub step_key: String,
    pub step_class: String,
    pub bindings: Value,
    pub subject_type: Option<String>,
    pub subject_id: Option<String>,
    pub metadata: Value,
    pub preparation_error: Option<String>,
}

impl Failure {
    pub(crate) fn from_record(record: &FailureRecord, preparation_error: Option<String>) -> Self {
        let snapshot = &record.snapshot;
        let text = |name: &str| snapshot.get(name).and_then(Value::as_str).map(str::to_owned);

        Self {
            id: record.id,
            cause: record.cause,
            reason: record.reason.clone(),
            step_key: text("key").unwrap_or_default(),
            step_class: text("class").unwrap_or_default(),
            bindings: snapshot.get("inputs").cloned().unwrap_or(Value::Null),
            subject_type: text("subject_type"),
            subject_id: text("subject_id"),
            metadata: snapshot.get("metadata").cloned().unwrap_or(Value::Null),
            preparation_error,
        }
    }

    /// An input of the failed step that was stored as a literal, for hooks that cannot rebuild it.
    pub fn literal_input(&self, name: &str) -> laravel::Result<Value> {
        match self.bindings.get(name) {
            Some(binding) if binding.get("kind").and_then(Value::as_str) == Some("literal") => {
                Ok(binding.get("payload").cloned().unwrap_or(Value::Null))
            }
            _ => Err(invalid(format!("Failure input {name} is not a stored literal."))),
        }
    }
}

#[async_trait]
pub(crate) trait ErasedStep: Send {
    async fn throttle(&mut self, context: &Context) -> laravel::Result<Option<Box<dyn Throttle>>>;
    async fn before(&mut self, context: &Context) -> laravel::Result<Option<Decision>>;
    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome>;
    async fn verify(&mut self, context: &Context, result: &Value) -> laravel::Result<bool>;
    async fn on_exception(&mut self, error: &laravel::Error, context: &Context) -> laravel::Result<Decision>;
    async fn on_failure(&mut self, context: &Context, failure: &Failure) -> laravel::Result<()>;
}

#[async_trait]
impl<S: Step> ErasedStep for S {
    async fn throttle(&mut self, context: &Context) -> laravel::Result<Option<Box<dyn Throttle>>> {
        Step::throttle(self, context).await
    }

    async fn before(&mut self, context: &Context) -> laravel::Result<Option<Decision>> {
        Step::before(self, context).await
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        Step::handle(self, context).await
    }

    async fn verify(&mut self, context: &Context, result: &Value) -> laravel::Result<bool> {
        Step::verify(self, context, result).await
    }

    async fn on_exception(&mut self, error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        Step::on_exception(self, error, context).await
    }

    async fn on_failure(&mut self, context: &Context, failure: &Failure) -> laravel::Result<()> {
        Step::on_failure(self, context, failure).await
    }
}

/// A registered step type, with the type erased.
#[derive(Clone, Copy)]
pub struct StepType {
    pub name: &'static str,
    pub handles_failure: bool,
    pub reruns_after_lost_worker: bool,
    pub fails_on_timeout: Option<&'static str>,
    pub(crate) type_id: std::any::TypeId,
    pub(crate) options: fn() -> ExecutionOptions,
    pub(crate) parameters: fn() -> Option<Vec<Parameter>>,
    pub(crate) build: fn(&Inputs, &Context) -> laravel::Result<Box<dyn ErasedStep>>,
    pub(crate) without_instance: for<'a> fn(&'a Context, &'a Failure) -> BoxFuture<'a, laravel::Result<()>>,
}

impl StepType {
    pub fn of<S: Step>() -> Self {
        Self {
            name: S::NAME,
            handles_failure: S::HANDLES_FAILURE,
            reruns_after_lost_worker: S::RERUNS_AFTER_LOST_WORKER
                && S::POLICY.is_none_or(|policy| policy.rerun_after_lost_worker),
            fails_on_timeout: match (S::FAILS_ON_TIMEOUT, S::POLICY) {
                (Some(reason), _) => Some(reason),
                (None, Some(policy)) if policy.fail_on_timeout => Some(policy::TIMED_OUT_REASON),
                _ => None,
            },
            type_id: std::any::TypeId::of::<S>(),
            options: S::execution_options,
            parameters: S::parameters,
            build: |inputs, context| Ok(Box::new(S::build(inputs, context)?)),
            without_instance: |context, failure| S::on_failure_without_instance(context, failure),
        }
    }
}
