//! Where the soak test finds its services. Dedicated variables keep it away from the settings of
//! the application under test.

use scarlett::InvalidArgument;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseServer {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisServer {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub database: u32,
}

pub fn database(env: &dyn Fn(&str) -> Option<String>) -> Result<DatabaseServer, InvalidArgument> {
    Ok(DatabaseServer {
        host: value(env, "SCARLETT_TEST_POSTGRES_HOST", "127.0.0.1"),
        port: positive(env, "SCARLETT_TEST_POSTGRES_PORT", 5432)?,
        username: value(env, "SCARLETT_TEST_POSTGRES_USERNAME", "postgres"),
        password: value(env, "SCARLETT_TEST_POSTGRES_PASSWORD", ""),
    })
}

pub fn redis(env: &dyn Fn(&str) -> Option<String>) -> Result<RedisServer, InvalidArgument> {
    Ok(RedisServer {
        host: value(env, "SCARLETT_TEST_REDIS_HOST", "127.0.0.1"),
        port: positive(env, "SCARLETT_TEST_REDIS_PORT", 6379)?,
        username: nullable(env, "SCARLETT_TEST_REDIS_USERNAME"),
        password: nullable(env, "SCARLETT_TEST_REDIS_PASSWORD"),
        database: non_negative(env, "SCARLETT_TEST_REDIS_DATABASE", 0)?,
    })
}

fn nullable(env: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    env(name).filter(|value| !value.is_empty())
}

fn value(env: &dyn Fn(&str) -> Option<String>, name: &str, default: &str) -> String {
    nullable(env, name).unwrap_or_else(|| default.to_owned())
}

fn positive(env: &dyn Fn(&str) -> Option<String>, name: &str, default: u16) -> Result<u16, InvalidArgument> {
    value(env, name, &default.to_string())
        .parse()
        .ok()
        .filter(|port| *port >= 1)
        .ok_or_else(|| InvalidArgument(format!("{name} must be a positive integer.")))
}

fn non_negative(env: &dyn Fn(&str) -> Option<String>, name: &str, default: u32) -> Result<u32, InvalidArgument> {
    value(env, name, &default.to_string())
        .parse()
        .map_err(|_| InvalidArgument(format!("{name} must be a non-negative integer.")))
}
