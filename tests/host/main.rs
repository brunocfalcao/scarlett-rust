//! Ports of the tests of scarlett.test, the application that hosts PHP Scarlett: its HTTP
//! boundary, its example workflow, real queue workers and the `scarlett:stress` command.

#[allow(dead_code)]
mod app;
#[path = "../suite/common.rs"]
mod common;
#[allow(dead_code)]
mod soak_environment;
#[allow(dead_code)]
mod support;

mod feature_example;
mod feature_stress_command;
mod feature_stress_concurrency;
mod feature_stress_verification;
mod feature_workflow;
mod integration_dispatcher_parity;
mod integration_lifecycle_worker;
mod integration_stress_interruption;
mod integration_stress_soak;
mod integration_worker;
mod unit_example;
mod unit_stress_soak_environment;
