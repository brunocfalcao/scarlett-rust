use std::sync::Arc;

use laravel::db::DatabaseError;

/// A rule of the engine was broken by the caller: a malformed workflow, an invalid option, a rejected
/// child plan. Its message is the contract, as it is in PHP Scarlett's `InvalidArgumentException`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct InvalidArgument(pub String);

/// The engine reached a state it cannot continue from, such as a lost attempt inside a reservation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct LogicError(pub String);

/// A state change that the transition table does not list.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Transition from `{from}` to `{to}` is not allowed.")]
pub struct TransitionNotAllowed {
    pub from: String,
    pub to: String,
}

/// A step or hook panicked while running. Treated as terminal during step construction so a broken
/// `build` fails fast instead of spending retries.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct StepPanicked(pub String);

/// A step asks to run again later without spending an attempt.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct Throttled {
    pub seconds: u64,
    pub message: String,
    pub code: Option<i64>,
    #[source]
    source: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

impl PartialEq for Throttled {
    fn eq(&self, other: &Self) -> bool {
        self.seconds == other.seconds && self.message == other.message && self.code == other.code
    }
}

impl Eq for Throttled {}

impl Throttled {
    pub fn new(seconds: u64) -> Self {
        Self {
            seconds,
            message: "Work temporarily throttled.".to_owned(),
            code: None,
            source: None,
        }
    }

    pub fn with_message(mut self, message: impl Into<String>) -> Self {
        self.message = message.into();
        self
    }

    pub fn with_code(mut self, code: i64) -> Self {
        self.code = Some(code);
        self
    }

    pub fn with_source<E>(mut self, source: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        self.source = Some(Arc::new(source));
        self
    }
}

/// A record the engine needs is gone, such as the step a result binding points at.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("No query results for {0}.")]
pub struct RecordNotFound(pub &'static str);

pub(crate) fn invalid(message: impl Into<String>) -> laravel::Error {
    InvalidArgument(message.into()).into()
}

/// The deepest nesting of lists and objects a stored JSON value may have. Reading a row back
/// refuses deeper values, so they are refused before they are written.
pub const MAX_JSON_DEPTH: usize = 100;

/// Refuse a value whose nesting could not be read back from storage.
pub(crate) fn storable(value: &serde_json::Value, what: &str) -> laravel::Result<()> {
    fn exceeds(value: &serde_json::Value, remaining: usize) -> bool {
        match value {
            serde_json::Value::Array(items) => remaining == 0 || items.iter().any(|item| exceeds(item, remaining - 1)),
            serde_json::Value::Object(entries) => {
                remaining == 0 || entries.values().any(|item| exceeds(item, remaining - 1))
            }
            _ => false,
        }
    }

    if exceeds(value, MAX_JSON_DEPTH) {
        return Err(invalid(format!("{what} is nested too deeply to store.")));
    }

    Ok(())
}

pub(crate) fn logic(message: impl Into<String>) -> laravel::Error {
    LogicError(message.into()).into()
}

/// Locate a `DatabaseError` anywhere in the error chain, including wrapped errors.
pub(crate) fn find_database_error(error: &laravel::Error) -> Option<&DatabaseError> {
    error.chain().find_map(|cause| cause.downcast_ref::<DatabaseError>())
}

pub(crate) fn sqlstate(error: &laravel::Error) -> Option<String> {
    match find_database_error(error) {
        Some(DatabaseError::Database(database)) => database.code.clone(),
        _ => None,
    }
}

/// The text stored on a step for an error. Database errors keep only their SQLSTATE, because their
/// messages can carry row data; the full error goes to the application log.
pub fn describe(error: &laravel::Error) -> String {
    if find_database_error(error).is_none() {
        return error.to_string();
    }

    tracing::error!(error = format_args!("{error:#}"), "Scarlett database error");

    match sqlstate(error) {
        Some(state) if !state.is_empty() && state != "0" => {
            format!("Database error [SQLSTATE {state}] (details in the application log)")
        }
        _ => "Database error (details in the application log)".to_owned(),
    }
}

/// Deadlocks, serialization failures, lock timeouts and lost connections: the write may succeed when
/// tried again.
pub(crate) fn is_passing_database_error(error: &laravel::Error) -> bool {
    crate::policy::is_passing_database_error(error)
}

pub(crate) fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "The step panicked.".to_owned()
    }
}
