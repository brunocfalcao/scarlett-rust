use laravel::time::Timestamp;

/// The current time at the precision the database keeps, so a value compares equal after a round trip.
pub fn now() -> Timestamp {
    truncate(laravel::now().timestamp())
}

pub(crate) fn truncate(timestamp: Timestamp) -> Timestamp {
    Timestamp::from_microsecond(timestamp.as_microsecond()).unwrap_or(timestamp)
}

pub fn after(timestamp: Timestamp, seconds: i64) -> Timestamp {
    let microseconds = timestamp
        .as_microsecond()
        .saturating_add(seconds.saturating_mul(1_000_000));

    Timestamp::from_microsecond(microseconds).unwrap_or(if seconds >= 0 { Timestamp::MAX } else { Timestamp::MIN })
}

pub(crate) fn after_micros(timestamp: Timestamp, microseconds: i64) -> Timestamp {
    Timestamp::from_microsecond(timestamp.as_microsecond().saturating_add(microseconds)).unwrap_or(timestamp)
}

pub(crate) fn is_future(timestamp: Timestamp) -> bool {
    timestamp > now()
}
