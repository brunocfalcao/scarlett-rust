use async_trait::async_trait;
use laravel::db::{self, col, values};
use laravel::str::Uuid;
use serde_json::{Value, json};

use crate::Scarlett;
use crate::clock;
use crate::definition::hashed;
use crate::error::{invalid, logic};
use crate::records::StepRecord;
use crate::step::{Context, Throttle};

const MILLISECONDS_PER_SECOND: i64 = 1000;

pub const DEFAULT_PRUNE_BATCH_SIZE: i64 = 100;

/// A named rolling-window limit: at most `max_requests` step actions per `per_seconds`, shared by
/// every step that names the same `key`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimit {
    pub name: String,
    pub key: String,
    pub max_requests: i64,
    pub per_seconds: i64,
}

impl RateLimit {
    pub fn new(scarlett: &Scarlett, name: impl Into<String>, key: impl Into<String>) -> laravel::Result<Self> {
        let (name, key) = (name.into(), key.into());
        let now_ms = clock::now().as_millisecond();

        match scarlett.config().throttles.get(&name) {
            Some(policy) if !name.is_empty() && !key.is_empty() && policy.is_valid(now_ms) => Ok(Self {
                name,
                key,
                max_requests: policy.max_requests,
                per_seconds: policy.per_seconds,
            }),
            _ => Err(invalid(
                "A named throttle requires a non-empty sharing key, positive integer max_requests and representable positive per_seconds.",
            )),
        }
    }

    pub fn id(&self) -> String {
        hashed(&json!([self.name, self.key]))
    }
}

#[async_trait]
impl Throttle for RateLimit {
    async fn delay(&self, context: &Context) -> laravel::Result<Option<u64>> {
        if context.failure_id.is_some() {
            return Err(invalid(
                "RateLimit controls step actions, not terminal failure handlers.",
            ));
        }

        context
            .scarlett
            .reserve(context.step_id, context.attempt, self.clone())
            .await
    }
}

/// Take one slot of the limit for this attempt, or return the seconds until one frees up. An attempt
/// holds at most one slot per limit, so running the step's throttle again costs nothing.
pub(crate) async fn reserve(step: &mut StepRecord, attempt: Uuid, limit: &RateLimit) -> laravel::Result<Option<u64>> {
    if step.action_completed {
        return Err(logic("An already persisted action cannot reserve another admission."));
    }

    let id = limit.id();
    let attempt = attempt.to_string();
    let mut limits: Vec<String> = step
        .throttle_reservations
        .as_ref()
        .filter(|receipt| receipt.get("attempt").and_then(Value::as_str) == Some(attempt.as_str()))
        .and_then(|receipt| receipt.get("limits").and_then(Value::as_array))
        .map(|limits| limits.iter().filter_map(Value::as_str).map(str::to_owned).collect())
        .unwrap_or_default();

    if limits.contains(&id) {
        return Ok(None);
    }

    let bucket: (Value, i64, i64, i64) = match db::table("scarlett_throttles")
        .select(["grants", "expires_at", "max_requests", "per_seconds"])
        .filter(col("id").eq(id.as_str()))
        .lock_for_update()
        .first()
        .await?
    {
        Some(bucket) => bucket,
        None => {
            let empty = json!([]);
            db::table("scarlett_throttles")
                .insert_or_ignore(values! {
                    id: id.as_str(),
                    grants: empty,
                    expires_at: 0_i64,
                    max_requests: limit.max_requests,
                    per_seconds: limit.per_seconds,
                })
                .await?;

            db::table("scarlett_throttles")
                .select(["grants", "expires_at", "max_requests", "per_seconds"])
                .filter(col("id").eq(id.as_str()))
                .lock_for_update()
                .first()
                .await?
                .ok_or_else(|| logic("The throttle bucket disappeared while it was being reserved."))?
        }
    };
    let (stored, expires_at, max_requests, per_seconds) = bucket;

    if !step.lease_is_live() {
        return Err(logic("The attempt lost ownership while waiting for its throttle."));
    }

    let now = clock::now().as_millisecond();
    if expires_at > now && (max_requests != limit.max_requests || per_seconds != limit.per_seconds) {
        return Err(logic(
            "An active throttle has different limits. Drain its window before changing the named policy.",
        ));
    }

    let window = limit
        .per_seconds
        .checked_mul(MILLISECONDS_PER_SECOND)
        .filter(|window| now <= i64::MAX - window)
        .ok_or_else(|| invalid("A named throttle requires a representable positive per_seconds."))?;

    let mut grants: Vec<i64> = stored
        .as_array()
        .and_then(|grants| grants.iter().map(Value::as_i64).collect())
        .ok_or_else(|| logic("Invalid persisted throttle reservations."))?;

    if expires_at <= now {
        grants.clear();
    } else {
        grants.retain(|grant| *grant > now - window);
    }
    grants.sort_unstable();

    if i64::try_from(grants.len()).unwrap_or(i64::MAX) >= limit.max_requests {
        let wait = grants[0] + window - now;
        let seconds = (wait + MILLISECONDS_PER_SECOND - 1)
            .div_euclid(MILLISECONDS_PER_SECOND)
            .max(0);

        return Ok(Some(u64::try_from(seconds).unwrap_or(0)));
    }

    grants.push(now);
    let expires_at = now + window;
    let grants = json!(grants);

    db::query!(
        "UPDATE scarlett_throttles
         SET grants = {grants}, expires_at = {expires_at}, max_requests = {limit.max_requests}, per_seconds = {limit.per_seconds}
         WHERE id = {id}"
    )
    .update()
    .await?;

    limits.push(id);
    step.throttle_reservations = Some(json!({ "attempt": attempt, "limits": limits }));
    step.save().await?;

    Ok(None)
}

/// Remove throttle identities whose window ended. Active quotas are untouched.
pub(crate) async fn prune_expired(batch_size: i64) -> laravel::Result<u64> {
    if batch_size < 1 {
        return Err(invalid("Throttle pruning batch size must be positive."));
    }

    let cutoff = clock::now().as_millisecond();
    let mut removed = 0;
    let mut last = String::new();

    loop {
        let candidates = db::query!(
            "SELECT id FROM scarlett_throttles WHERE expires_at <= {cutoff} AND id > {last} ORDER BY id LIMIT {batch_size}"
        )
        .select_as::<String>()
        .await?;

        let Some(next) = candidates.last().cloned() else {
            break;
        };

        removed +=
            db::query!("DELETE FROM scarlett_throttles WHERE id IN ({...candidates}) AND expires_at <= {cutoff}")
                .delete()
                .await?;
        last = next;
    }

    Ok(removed)
}
