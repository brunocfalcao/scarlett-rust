//! The heartbeat of the keeper (`scarlett:daemon`), so a readiness check can tell whether lost
//! work is still being recovered.

use laravel::cache;
use laravel::time::ToSpan;

use crate::Scarlett;
use crate::clock;

pub const DEFAULT_HEARTBEAT_KEY: &str = "scarlett:keeper:last-tick";
pub const DEFAULT_MAX_AGE_SECONDS: i64 = 15;
const MINIMUM_MAX_AGE_SECONDS: i64 = 5;

/// The oldest heartbeat that still counts as alive, never less than five seconds.
pub fn max_age_seconds(scarlett: &Scarlett) -> i64 {
    scarlett.config().keeper_max_age_seconds.max(MINIMUM_MAX_AGE_SECONDS)
}

/// Record that the keeper is running. The entry expires after twice the allowed age, so a keeper
/// that stopped leaves nothing behind.
pub async fn record_heartbeat(scarlett: &Scarlett) -> laravel::Result<()> {
    let config = scarlett.config();
    let (now, lifetime) = (clock::now().as_second(), (max_age_seconds(scarlett) * 2).seconds());

    match &config.keeper_cache_store {
        Some(store) => {
            cache::store(store)?
                .put(&config.keeper_heartbeat_key, now, lifetime)
                .await
        }
        None => cache::put(&config.keeper_heartbeat_key, now, lifetime).await,
    }
}

/// When the keeper last recorded a heartbeat, as seconds since the epoch.
pub async fn last_heartbeat(scarlett: &Scarlett) -> laravel::Result<Option<i64>> {
    let config = scarlett.config();

    match &config.keeper_cache_store {
        Some(store) => cache::store(store)?.get::<i64>(&config.keeper_heartbeat_key).await,
        None => cache::get::<i64>(&config.keeper_heartbeat_key).await,
    }
}

/// Whether the keeper recorded a heartbeat recently enough.
pub async fn is_alive(scarlett: &Scarlett) -> laravel::Result<bool> {
    let Some(last) = last_heartbeat(scarlett).await? else {
        return Ok(false);
    };

    Ok(clock::now().as_second() - last <= max_age_seconds(scarlett))
}
