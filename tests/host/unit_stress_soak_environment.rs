//! Port of scarlett.test tests/Unit/StressSoakEnvironmentTest.php. The settings are read through a
//! lookup, so the tests never change the environment of the process they share.

use std::collections::HashMap;

use crate::soak_environment::{self, DatabaseServer, RedisServer};

#[test]
fn uses_isolated_stress_service_defaults_when_no_test_overrides_are_configured() {
    let unset = |_: &str| None;

    assert_eq!(
        soak_environment::database(&unset).unwrap(),
        DatabaseServer {
            host: "127.0.0.1".to_owned(),
            port: 5432,
            username: "postgres".to_owned(),
            password: String::new()
        }
    );
    assert_eq!(
        soak_environment::redis(&unset).unwrap(),
        RedisServer {
            host: "127.0.0.1".to_owned(),
            port: 6379,
            username: None,
            password: None,
            database: 0
        }
    );
}

#[test]
fn applies_dedicated_database_and_redis_overrides_to_stress_service_settings() {
    let overrides = HashMap::from([
        ("SCARLETT_TEST_POSTGRES_HOST", "postgres.internal"),
        ("SCARLETT_TEST_POSTGRES_PORT", "5433"),
        ("SCARLETT_TEST_POSTGRES_USERNAME", "stress-user"),
        ("SCARLETT_TEST_POSTGRES_PASSWORD", "stress-password"),
        ("SCARLETT_TEST_REDIS_HOST", "redis.internal"),
        ("SCARLETT_TEST_REDIS_PORT", "6380"),
        ("SCARLETT_TEST_REDIS_USERNAME", "redis-user"),
        ("SCARLETT_TEST_REDIS_PASSWORD", "redis-password"),
        ("SCARLETT_TEST_REDIS_DATABASE", "4"),
    ]);
    let configured = |name: &str| overrides.get(name).map(|value| (*value).to_owned());

    assert_eq!(
        soak_environment::database(&configured).unwrap(),
        DatabaseServer {
            host: "postgres.internal".to_owned(),
            port: 5433,
            username: "stress-user".to_owned(),
            password: "stress-password".to_owned(),
        }
    );
    assert_eq!(
        soak_environment::redis(&configured).unwrap(),
        RedisServer {
            host: "redis.internal".to_owned(),
            port: 6380,
            username: Some("redis-user".to_owned()),
            password: Some("redis-password".to_owned()),
            database: 4,
        }
    );
}

#[test]
fn refuses_service_settings_that_are_not_whole_numbers_in_range() {
    let bad_port = |name: &str| (name == "SCARLETT_TEST_POSTGRES_PORT").then(|| "0".to_owned());
    assert_eq!(
        soak_environment::database(&bad_port).unwrap_err().to_string(),
        "SCARLETT_TEST_POSTGRES_PORT must be a positive integer."
    );

    let bad_database = |name: &str| (name == "SCARLETT_TEST_REDIS_DATABASE").then(|| "-1".to_owned());
    assert_eq!(
        soak_environment::redis(&bad_database).unwrap_err().to_string(),
        "SCARLETT_TEST_REDIS_DATABASE must be a non-negative integer."
    );

    let empty = |_: &str| Some(String::new());
    assert_eq!(soak_environment::redis(&empty).unwrap().port, 6379);
}
