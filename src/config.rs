use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::invalid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetrySettings {
    pub attempts: i64,
    pub backoff_seconds: Vec<i64>,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self {
            attempts: 3,
            backoff_seconds: vec![5, 30, 120],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThrottlePolicy {
    pub max_requests: i64,
    pub per_seconds: i64,
}

impl ThrottlePolicy {
    pub(crate) fn is_valid(&self, now_ms: i64) -> bool {
        self.max_requests >= 1 && self.per_seconds >= 1 && self.per_seconds <= (i64::MAX - now_ms) / 1000
    }
}

/// The engine's settings. The defaults are PHP Scarlett's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScarlettConfig {
    pub queue: String,
    pub connection: Option<String>,
    pub lease_seconds: i64,
    pub worker_timeout: i64,
    pub delivery_retry_seconds: i64,
    pub transaction_attempts: i64,
    pub minimum_throttle_seconds: i64,
    pub retry: RetrySettings,
    pub verification: RetrySettings,
    pub throttles: BTreeMap<String, ThrottlePolicy>,
    /// Where `scarlett:daemon` records its heartbeat.
    pub keeper_heartbeat_key: String,
    /// The oldest heartbeat that still counts as a running keeper. At least five seconds.
    pub keeper_max_age_seconds: i64,
    /// The cache store that keeps the heartbeat; the default store when unset. A readiness check in
    /// another process needs a store both processes share, such as `redis` or `database`.
    pub keeper_cache_store: Option<String>,
}

impl Default for ScarlettConfig {
    fn default() -> Self {
        Self {
            queue: "scarlett".to_owned(),
            connection: None,
            lease_seconds: 300,
            worker_timeout: 240,
            delivery_retry_seconds: 30,
            transaction_attempts: 5,
            minimum_throttle_seconds: 1,
            retry: RetrySettings::default(),
            verification: RetrySettings::default(),
            throttles: BTreeMap::new(),
            keeper_heartbeat_key: crate::keeper::DEFAULT_HEARTBEAT_KEY.to_owned(),
            keeper_max_age_seconds: crate::keeper::DEFAULT_MAX_AGE_SECONDS,
            keeper_cache_store: None,
        }
    }
}

impl ScarlettConfig {
    pub fn validate(&self) -> laravel::Result<()> {
        for (name, value) in [
            ("lease_seconds", self.lease_seconds),
            ("worker_timeout", self.worker_timeout),
            ("delivery_retry_seconds", self.delivery_retry_seconds),
            ("transaction_attempts", self.transaction_attempts),
            ("minimum_throttle_seconds", self.minimum_throttle_seconds),
            ("keeper_max_age_seconds", self.keeper_max_age_seconds),
        ] {
            if value < 1 {
                return Err(invalid(format!("scarlett.{name} must be a positive integer.")));
            }
        }

        if self.queue.is_empty() || self.queue.chars().count() > 255 {
            return Err(invalid(
                "scarlett.queue must be a non-empty valid UTF-8 string of at most 255 characters.",
            ));
        }

        if let Some(connection) = &self.connection
            && (connection.is_empty() || connection.chars().count() > 255)
        {
            return Err(invalid(
                "scarlett.connection must be null or a non-empty valid UTF-8 string of at most 255 characters.",
            ));
        }

        if self.keeper_heartbeat_key.is_empty() || self.keeper_cache_store.as_deref() == Some("") {
            return Err(invalid(
                "scarlett.keeper_heartbeat_key and scarlett.keeper_cache_store must not be empty.",
            ));
        }

        ExecutionOptions::default().snapshot(self)?;

        let now_ms = crate::clock::now().as_millisecond();
        for (name, policy) in &self.throttles {
            if name.is_empty() || !policy.is_valid(now_ms) {
                return Err(invalid(
                    "scarlett.throttles entries require a non-empty name and positive integer max_requests and per_seconds.",
                ));
            }
        }

        Ok(())
    }

    pub(crate) fn attempts(&self) -> u32 {
        u32::try_from(self.transaction_attempts).unwrap_or(1).max(1)
    }
}

/// Per-step overrides of the execution settings. Unset fields take the configured defaults when the
/// workflow is admitted, and the result is stored with the step.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionOptions {
    pub worker_timeout: Option<i64>,
    pub lease_seconds: Option<i64>,
    pub attempts: Option<i64>,
    pub backoff_seconds: Option<Vec<i64>>,
    pub verification_attempts: Option<i64>,
    pub verification_backoff_seconds: Option<Vec<i64>>,
}

impl ExecutionOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn worker_timeout(mut self, seconds: i64) -> Self {
        self.worker_timeout = Some(seconds);
        self
    }

    pub fn lease_seconds(mut self, seconds: i64) -> Self {
        self.lease_seconds = Some(seconds);
        self
    }

    pub fn attempts(mut self, attempts: i64) -> Self {
        self.attempts = Some(attempts);
        self
    }

    pub fn backoff_seconds(mut self, seconds: impl Into<Vec<i64>>) -> Self {
        self.backoff_seconds = Some(seconds.into());
        self
    }

    pub fn verification_attempts(mut self, attempts: i64) -> Self {
        self.verification_attempts = Some(attempts);
        self
    }

    pub fn verification_backoff_seconds(mut self, seconds: impl Into<Vec<i64>>) -> Self {
        self.verification_backoff_seconds = Some(seconds.into());
        self
    }

    pub fn snapshot(&self, config: &ScarlettConfig) -> laravel::Result<ExecutionSnapshot> {
        let snapshot = ExecutionSnapshot {
            worker_timeout: self.worker_timeout.unwrap_or(config.worker_timeout),
            lease_seconds: self.lease_seconds.unwrap_or(config.lease_seconds),
            retry: RetrySettings {
                attempts: self.attempts.unwrap_or(config.retry.attempts),
                backoff_seconds: self
                    .backoff_seconds
                    .clone()
                    .unwrap_or_else(|| config.retry.backoff_seconds.clone()),
            },
            verification: RetrySettings {
                attempts: self.verification_attempts.unwrap_or(config.verification.attempts),
                backoff_seconds: self
                    .verification_backoff_seconds
                    .clone()
                    .unwrap_or_else(|| config.verification.backoff_seconds.clone()),
            },
        };

        snapshot.validate()?;

        Ok(snapshot)
    }
}

/// The execution settings a step runs with, as stored in its `execution` column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSnapshot {
    pub worker_timeout: i64,
    pub lease_seconds: i64,
    pub retry: RetrySettings,
    pub verification: RetrySettings,
}

impl ExecutionSnapshot {
    pub fn validate(&self) -> laravel::Result<()> {
        for (name, value) in [
            ("worker_timeout", self.worker_timeout),
            ("lease_seconds", self.lease_seconds),
        ] {
            if value < 1 {
                return Err(invalid(format!("{name} must be a positive integer.")));
            }
        }

        if self.worker_timeout >= self.lease_seconds {
            return Err(invalid("The worker timeout must be shorter than the execution lease."));
        }

        for (name, policy) in [("retry", &self.retry), ("verification", &self.verification)] {
            if policy.attempts < 1 || policy.backoff_seconds.is_empty() {
                return Err(invalid(format!("Invalid Scarlett {name} policy.")));
            }

            if policy.backoff_seconds.iter().any(|seconds| *seconds < 0) {
                return Err(invalid("Backoff values must be non-negative integers."));
            }
        }

        Ok(())
    }
}
