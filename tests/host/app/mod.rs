//! The Scarlett test host: a small application that drives the engine through HTTP, a console
//! command and real queue workers. The host test binary and the `scarlett-host` example share it.

pub mod fixtures;
pub mod http;
pub mod quote;
pub mod stress;

use std::path::PathBuf;

use laravel::container::Registrar;
use laravel::foundation::{Application, ApplicationBuilder, ServiceProvider};
use scarlett::{ScarlettConfig, ScarlettServiceProvider};
use serde_json::{Value, json};

laravel::db::migrations!(fn migrations = "tests/host/migrations");

/// Defaults of the `scarlett:stress` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StressDefaults {
    pub workflows: i64,
    pub width: i64,
    pub depth: i64,
    pub workers: i64,
    pub busy_timeout_ms: i64,
    pub timeout_seconds: i64,
}

/// Synthetic demonstration settings, not real tax or shipping rules. The rates are raw JSON so a
/// wrongly typed setting reaches the check that refuses it.
#[derive(Debug, Clone, PartialEq)]
pub struct LabConfig {
    pub stress: StressDefaults,
    pub tax_basis_points: Value,
    pub shipping_basis_points: Value,
    /// The program stress workers run; the running program when unset.
    pub host_program: Option<PathBuf>,
    /// Every disposable stress database starts with this name.
    pub stress_database_prefix: String,
}

impl Default for LabConfig {
    fn default() -> Self {
        Self {
            stress: StressDefaults {
                workflows: 10,
                width: 3,
                depth: 2,
                workers: 2,
                busy_timeout_ms: 5000,
                timeout_seconds: 120,
            },
            tax_basis_points: json!(1000),
            shipping_basis_points: json!(500),
            host_program: None,
            stress_database_prefix: "scarlett_rust_stress_".to_owned(),
        }
    }
}

struct HostProvider {
    lab: LabConfig,
}

impl ServiceProvider for HostProvider {
    fn register(&self, app: &mut Registrar) {
        app.migrations().add(migrations());
        app.instance(self.lab.clone());
        app.discover(env!("CARGO_CRATE_NAME"));
    }
}

pub fn scarlett_provider(engine: ScarlettConfig) -> ScarlettServiceProvider {
    ScarlettServiceProvider::new()
        .config(engine)
        .step::<quote::CreateQuote>()
        .step::<quote::CalculateAdjustment>()
        .step::<quote::FinalizeQuote>()
        .step::<quote::StressStep>()
        .step::<fixtures::FailingExample>()
        .step::<fixtures::Parity>()
        .step::<fixtures::ParityJoin>()
        .step::<fixtures::SimpleValue>()
        .step::<fixtures::RuntimeParent>()
        .step::<fixtures::RuntimeChild>()
        .step::<fixtures::Cascade>()
        .step::<fixtures::ThrottledStep>()
        .step::<fixtures::RetryAndVerify>()
        .step::<fixtures::Concurrent>()
        .step::<fixtures::ObservedStress>()
}

/// The lab settings a host process takes from its environment.
pub fn lab_from_env() -> LabConfig {
    let mut lab = LabConfig::default();
    if let Some(prefix) = std::env::var("SCARLETT_STRESS_DATABASE_PREFIX")
        .ok()
        .filter(|prefix| !prefix.is_empty())
    {
        lab.stress_database_prefix = prefix;
    }

    lab
}

/// The engine settings a host process takes from its environment, as a queue worker does.
pub fn engine_from_env() -> ScarlettConfig {
    let mut engine = ScarlettConfig::default();
    if let Some(queue) = std::env::var("SCARLETT_QUEUE").ok().filter(|queue| !queue.is_empty()) {
        engine.queue = queue;
    }
    engine.connection = std::env::var("SCARLETT_QUEUE_CONNECTION")
        .ok()
        .filter(|connection| !connection.is_empty());

    engine
}

pub fn configure(lab: LabConfig, engine: ScarlettConfig) -> ApplicationBuilder {
    Application::configure()
        .with_providers(move |providers| {
            providers.add(scarlett_provider(engine.clone()));
            providers.add(HostProvider { lab: lab.clone() });
        })
        .with_routing(|routing, _| {
            routing.routes(http::routes);
        })
}
