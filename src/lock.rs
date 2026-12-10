//! Named locks a step holds while it works on something only one run may touch.
//!
//! The framework's cache locks cannot be taken under a chosen owner, and a step that lost its
//! worker must be able to take its own lock back when it runs again. So these locks live in
//! Scarlett's own table, where taking, taking back and taking over an expired lock is one statement.

use std::future::Future;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use laravel::db::{self, Driver, col, values};
use laravel::time::Timestamp;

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
        let taken = match db::default_connection()?.driver() {
            Driver::Postgres | Driver::Sqlite => {
                db::query!(
                    "INSERT INTO scarlett_step_locks (name, owner, expires_at) VALUES ({name}, {owner}, {expires_at})
                     ON CONFLICT (name) DO UPDATE SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at
                     WHERE scarlett_step_locks.owner = EXCLUDED.owner OR scarlett_step_locks.expires_at <= {now}"
                )
                .update()
                .await?
                    > 0
            }
            Driver::MySql | Driver::MariaDb => acquire_locked(name, owner, now, expires_at).await?,
        };

        Ok(taken.then(|| Self {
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

    let outcome = AssertUnwindSafe(work()).catch_unwind().await;
    let released = lock.release().await;

    match outcome {
        Ok(result) => {
            let value = result?;
            released?;

            Ok(value)
        }
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn acquire_locked(name: &str, owner: &str, now: Timestamp, expires_at: Timestamp) -> laravel::Result<bool> {
    let name = name.to_owned();
    let owner = owner.to_owned();

    db::transaction_with_attempts(5, async move |_tx| {
        for _ in 0..3 {
            // Lock an existing row directly with `FOR UPDATE` before falling back to `insert_or_ignore`
            // so MySQL/MariaDB InnoDB never encounters S-to-X lock-upgrade deadlocks on contended locks.
            let existing: Option<(String, Timestamp)> = db::table("scarlett_step_locks")
                .select(["owner", "expires_at"])
                .filter(col("name").eq(name.as_str()))
                .lock_for_update()
                .first()
                .await?;

            if let Some((held_by, held_until)) = existing {
                if held_by == owner || held_until <= now {
                    db::query!(
                        "UPDATE scarlett_step_locks SET owner = {owner}, expires_at = {expires_at} WHERE name = {name}"
                    )
                    .update()
                    .await?;

                    return Ok(true);
                }

                return Ok(false);
            }

            let inserted = db::table("scarlett_step_locks")
                .insert_or_ignore(values! {
                    name: name.as_str(),
                    owner: owner.as_str(),
                    expires_at: expires_at,
                })
                .await?;
            if inserted > 0 {
                return Ok(true);
            }
        }

        Ok(false)
    })
    .await
}
