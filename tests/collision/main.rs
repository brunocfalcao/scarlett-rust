//! Ports of the PHP collision suite: real commits on a dedicated database and real parallel
//! connections. Tests share one database, so each one holds the gate for its whole run.

/// One test per dataset row of a PHP scenario.
macro_rules! cases {
    ($scenario:ident: $($name:ident($($arg:expr),*)),+ $(,)?) => {
        cases!(crate::harness::create => $scenario: $($name($($arg),*)),+);
    };
    ($app:path => $scenario:ident: $($name:ident($($arg:expr),*)),+ $(,)?) => {
        $(
            #[laravel::test(app = $app)]
            async fn $name(app: Application) -> laravel::Result<()> {
                $scenario(&app $(, $arg)*).await
            }
        )+
    };
}

#[path = "../suite/common.rs"]
mod common;
#[allow(dead_code)]
mod harness;

mod admission_transactions;
mod connection_release;
mod consumer_lifecycle;
mod current_workflows;
mod migrations;
mod ownership;
mod parent_child;
mod queue;
mod queue_redis;
mod rate_limit;
mod recovery_and_cooldown;
mod retention;
mod runtime_children;
mod scale_and_chaos;
mod step_lock;
mod subject_deletion;
mod transaction_snapshot;
