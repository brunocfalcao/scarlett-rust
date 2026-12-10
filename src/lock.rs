//! Named locks a step holds while it works on something only one run may touch.
//!
//! The framework's cache locks cannot be taken under a chosen owner, and a step that lost its
//! worker must be able to take its own lock back when it runs again. So these locks live in
//! Scarlett's own table, where taking, taking back and taking over an expired lock is one statement.

use std::future::Future;

use laravel::db;

use crate::clock;
use crate::definition::MAX_KEY_LENGTH;
use crate::error::invalid;
use crate::policy;
use crate::step::Context;

/// A lock held by one owner until it is released or its time runs out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepLock {
    name: String,
    owner: String,
}

impl StepLock {
    /// Take the lock for `seconds` (at least one). Succeeds when the lock is free, when it has
    /// expired, or when `owner` already holds it, which also renews it.
    pub async fn acquire(name: &str, seconds: i64, owner: &str) -> laravel::Result<Option<Self>> {
        for (label, value) in [("name", name), ("owner", owner)] {
            if value.is_empty() || value.chars().count() > MAX_KEY_LENGTH {
                return Err(invalid(format!(
                    "A step lock {label} must be a non-empty string of at most {MAX_KEY_LENGTH} characters."
                )));
            }
        }

        let now = clock::now();
        let expires_at = clock::after(now, seconds.max(1));
        let taken = db::query!(
            "INSERT INTO scarlett_step_locks (name, owner, expires_at) VALUES ({name}, {owner}, {expires_at})
             ON CONFLICT (name) DO UPDATE SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at
             WHERE scarlett_step_locks.owner = EXCLUDED.owner OR scarlett_step_locks.expires_at <= {now}"
        )
        .update()
        .await?;

        Ok((taken > 0).then(|| Self {
            name: name.to_owned(),
            owner: owner.to_owned(),
        }))
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// Give the lock up. Returns false when this owner no longer held it.
    pub async fn release(&self) -> laravel::Result<bool> {
        Self::release_held_by(&self.name, &self.owner).await
    }

    /// Release the lock only if `owner` holds it.
    pub async fn release_held_by(name: &str, owner: &str) -> laravel::Result<bool> {
        let released = db::query!("DELETE FROM scarlett_step_locks WHERE name = {name} AND owner = {owner}")
            .delete()
            .await?;

        Ok(released > 0)
    }

    /// Whether anyone holds the lock right now.
    pub async fn held(name: &str) -> laravel::Result<bool> {
        let now = clock::now();
        let holders = db::query!("SELECT count(*) FROM scarlett_step_locks WHERE name = {name} AND expires_at > {now}")
            .select_one_as::<i64>()
            .await?;

        Ok(holders.unwrap_or(0) > 0)
    }

    /// Release the lock whoever holds it.
    pub async fn forget(name: &str) -> laravel::Result<()> {
        db::query!("DELETE FROM scarlett_step_locks WHERE name = {name}")
            .delete()
            .await?;

        Ok(())
    }
}

/// What a step does when another run holds the lock it needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WhenBusy<T> {
    /// Carry on with this value instead of doing the work.
    Return(T),
    /// Run again after this many seconds, without spending an attempt.
    ContinueAfter(u64),
    /// Run again after this many seconds, spending an attempt, so the wait ends with the budget.
    RetryAfter(u64),
}

/// Run `work` while this step holds the lock `name`, and release it afterwards whether the work
/// succeeded or not. The step itself owns the lock, so the same step takes it back after a lost
/// worker instead of waiting for it to expire.
pub async fn exclusively<T, F, Fut>(
    context: &Context,
    name: &str,
    expire_after: i64,
    when_busy: WhenBusy<T>,
    work: F,
) -> laravel::Result<T>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = laravel::Result<T>>,
{
    let Some(lock) = StepLock::acquire(name, expire_after, &context.step_id.to_string()).await? else {
        return match when_busy {
            WhenBusy::Return(value) => Ok(value),
            WhenBusy::ContinueAfter(seconds) => Err(policy::continue_later(seconds)),
            WhenBusy::RetryAfter(seconds) => Err(policy::retry_later(
                seconds,
                format!("Waiting for another run holding {name}."),
            )),
        };
    };

    let outcome = work().await;
    let released = lock.release().await;

    let value = outcome?;
    released?;

    Ok(value)
}
