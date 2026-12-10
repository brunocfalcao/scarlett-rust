use crate::Scarlett;
use crate::config::RetrySettings;
use crate::error::{InvalidArgument, RecordNotFound, StepPanicked};
use crate::records::StepRecord;
use crate::state::Phase;
use crate::step::{Context, Decision};

/// The error recorded on a step whose worker stopped renewing its lease.
pub const LOST_WORKER_ERROR: &str = "Execution lease expired.";

/// Decides whether a failed attempt runs again, and after how long.
pub trait RetryPolicy: Send + Sync + 'static {
    /// `failures` counts the attempt that just failed.
    fn permits(&self, failures: i64, verification: bool, step: Option<&StepRecord>, scarlett: &Scarlett) -> bool {
        failures < settings(step, verification, scarlett).attempts
    }

    fn delay(&self, failures: i64, verification: bool, step: Option<&StepRecord>, scarlett: &Scarlett) -> i64 {
        let schedule = settings(step, verification, scarlett).backoff_seconds;
        let index = usize::try_from((failures - 1).max(0))
            .unwrap_or(0)
            .min(schedule.len().saturating_sub(1));

        schedule.get(index).copied().unwrap_or(0).max(0)
    }
}

fn settings(step: Option<&StepRecord>, verification: bool, scarlett: &Scarlett) -> RetrySettings {
    let config = scarlett.config();

    match (step, verification) {
        (Some(step), true) => step.execution_options(config).verification,
        (Some(step), false) => step.execution_options(config).retry,
        (None, true) => config.verification.clone(),
        (None, false) => config.retry.clone(),
    }
}

/// The retry budget of the step's execution options, and nothing else. The provider's default, as
/// in PHP Scarlett.
#[derive(Debug, Clone, Copy, Default)]
pub struct BudgetRetryPolicy;

impl RetryPolicy for BudgetRetryPolicy {}

/// The retry budget, except that a step type with `RERUNS_AFTER_LOST_WORKER = false` is not started
/// again after its worker was lost: it fails, so its failure hook can tell the person. An
/// application opts in with `ScarlettServiceProvider::retry_policy(NeverRerunLostWork)`.
#[derive(Debug, Clone, Copy, Default)]
pub struct NeverRerunLostWork;

impl RetryPolicy for NeverRerunLostWork {
    fn permits(&self, failures: i64, verification: bool, step: Option<&StepRecord>, scarlett: &Scarlett) -> bool {
        if let Some(step) = step
            && !verification
            && lost_worker_must_not_rerun(step, scarlett)
        {
            return false;
        }

        BudgetRetryPolicy.permits(failures, verification, step, scarlett)
    }
}

fn lost_worker_must_not_rerun(step: &StepRecord, scarlett: &Scarlett) -> bool {
    if step.error.as_deref() != Some(LOST_WORKER_ERROR) || step.state.phase() != Phase::Running {
        return false;
    }

    scarlett
        .step_type(&step.class)
        .is_some_and(|step_type| !step_type.reruns_after_lost_worker)
}

/// Decides what happens when a step cannot be built: its inputs failed to resolve.
pub trait ExceptionHandler: Send + Sync + 'static {
    fn decide(&self, error: &laravel::Error, context: &Context) -> laravel::Result<Decision>;
}

type Matcher = Box<dyn Fn(&laravel::Error) -> bool + Send + Sync>;

/// Retries input failures, and fails at once on the error types marked terminal.
pub struct InputExceptionHandler {
    terminal: Vec<Matcher>,
}

impl Default for InputExceptionHandler {
    fn default() -> Self {
        Self::new()
    }
}

impl InputExceptionHandler {
    /// Terminal by default: an input that can never resolve, such as a source step that is missing
    /// or produced no result, a step type that is not registered, or a panic while building the step.
    pub fn new() -> Self {
        Self::retrying()
            .terminal::<InvalidArgument>()
            .terminal::<RecordNotFound>()
            .terminal::<StepPanicked>()
    }

    /// Retries every input failure until the step's budget runs out.
    pub fn retrying() -> Self {
        Self { terminal: Vec::new() }
    }

    pub fn terminal<E: std::error::Error + Send + Sync + 'static>(mut self) -> Self {
        self.terminal.push(Box::new(|error| error.is::<E>()));
        self
    }
}

impl ExceptionHandler for InputExceptionHandler {
    fn decide(&self, error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        if self.terminal.iter().any(|matches| matches(error)) {
            return Ok(Decision::fail());
        }

        Ok(Decision::retry())
    }
}
