# Scarlett for Rust

Scarlett is a durable workflow engine for [Laravel for Rust](https://crates.io/crates/laravel-rust). It is a port of the PHP package `brunocfalcao/scarlett`.

A workflow is a staged graph of steps stored in PostgreSQL, MySQL/MariaDB, or SQLite. Plain queue jobs move it forward. Every step runs under a lease, so work lost with its worker is found and run again. A step can retry, wait, skip, stop, fail, hand off to children it discovers while running, be rescued by another step, and run a failure hook that is itself durable work.

Scarlett uses the framework's queue, database, cache, scheduler, console and clock. It does not use the framework's workflow module.

## Documentation

- [Usage guide](docs/guide.md) — steps, workflows, rescues, failure hooks, slots, rate limits, `Work`, `StepPolicy`, `StepLock`, commands
- [Architecture](docs/architecture.md) — 9-table schema, lock ordering, lifecycle, outbox and recovery
- [Database support](docs/databases.md) — PostgreSQL, MySQL/MariaDB, and SQLite Cargo features, collation and WAL guidance
- [PHP parity map](PARITY.md) — source mapping and test-by-test parity with `brunocfalcao/scarlett`

## Requirements

- Rust 1.99 or newer, `laravel-rust` 0.2
- PostgreSQL, MySQL 8.0+ / MariaDB 11.4.6+, or SQLite 3

## Install

The crate is not published yet. Depend on it by path or by git. PostgreSQL is enabled by default; enable `mysql` and/or `sqlite` through Cargo features:

```toml
[dependencies]
# PostgreSQL (default)
scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0" }

# MySQL / MariaDB only
# scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0", default-features = false, features = ["mysql"] }

# SQLite only
# scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0", default-features = false, features = ["sqlite"] }

# All three engines
# scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0", features = ["postgres", "mysql", "sqlite"] }
```

## Define a step

```rust
use scarlett::{Context, Inputs, Outcome, Step, async_trait};
use serde_json::json;

struct SendInvoice {
    order: i64,
}

#[async_trait]
impl Step for SendInvoice {
    const NAME: &'static str = "send-invoice";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self { order: inputs.get("order")? })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(json!({ "invoice": self.order })))
    }
}
```

`NAME` is stored with every row, so keep it stable. A step is built from its stored inputs on every attempt. The optional hooks are `throttle`, `before`, `verify`, `on_exception`, `on_failure` and `on_failure_without_instance`. Set `HANDLES_FAILURE = true` to get a failure hook.

## Define and start a workflow

```rust
use scarlett::{Node, Scarlett, Workflow};

let workflow = Workflow::new(vec![
    Node::of::<SendInvoice>("invoice").input("order", 42),
    Node::of::<NotifyOwner>("notify").stage(1).input_from("invoice", "invoice"),
    Node::of::<Apologise>("apologise").rescues("invoice"),
])
.for_subject("order", "42");

let scarlett = Scarlett::resolve().await?;
let record = scarlett.start(workflow).await?;
```

Nodes of the same stage run in parallel; a stage starts when the stage before it has finished. `input` stores a literal, `input_from` passes the result of an earlier step. `parent` makes a node a child of another node, and `rescues` makes it run only when its target failed. A step returns `Outcome::children(..)` to add children while it runs.

## Register with the application

```rust
use laravel::foundation::Application;
use scarlett::ScarlettServiceProvider;

Application::configure().with_providers(|providers| {
    providers.add(
        ScarlettServiceProvider::new()
            .step::<SendInvoice>()
            .step::<NotifyOwner>()
            .step::<Apologise>()
            .schedule_retention(5),
    );
})
```

The provider registers the migrations, the queue jobs, the commands and the engine. `configure(|config| ..)` changes the settings (`ScarlettConfig`), `retry_policy(..)` replaces the retry policy, and `schedule_retention(days)` schedules the hourly archive and the daily purge.

The default retry policy is `BudgetRetryPolicy`, as in PHP Scarlett: work lost with its worker starts again while the step has attempts left. An application that has steps which must never run twice chooses `.retry_policy(NeverRerunLostWork)`. Under that policy a step type with `RERUNS_AFTER_LOST_WORKER = false`, or with `rerun_after_lost_worker(false)` in its policy, fails instead of starting again. Without that choice the step setting has no effect.

Run `migrate` to create the tables. No foreign key cascades on delete.

## Run the daemon

```sh
myapp scarlett:daemon
```

The daemon keeps work moving. It recovers lost and abandoned work every 15 seconds (`--recover-every`) and records a heartbeat every second (`--sleep`, in milliseconds). Queue workers of the framework run the steps.

| Command | Purpose |
| --- | --- |
| `scarlett:daemon` | Recovery loop and heartbeat. `--ticks=N` stops after N heartbeats. |
| `scarlett:alive` | Exit code 0 when the heartbeat is recent, 1 otherwise. Use it as a readiness check. |
| `scarlett:recover [workflow]` | One recovery pass, for everything or for one workflow. |
| `scarlett:archive --days=N` or `--minutes=N` | Archive old settled workflows. |
| `scarlett:purge --days=N` or `--minutes=N` | Delete workflows archived long enough ago. |
| `scarlett:prune-throttles` | Remove expired rate-limit identities. |

The heartbeat lives in the application cache. The default `memory` store is private to one process, so a readiness check that runs in another process needs a store both processes share. With Redis:

1. Enable the `redis` feature of `laravel-rust` in the application and configure its Redis connection.
2. Name the store in the Scarlett settings:

```rust
ScarlettServiceProvider::new().configure(|config| {
    config.keeper_cache_store = Some("redis".to_owned());
})
```

The daemon and the readiness check must use the same store and the same `keeper_heartbeat_key`. Any store name the application's cache knows is accepted, for example `database`.

## Single-step work

```rust
use scarlett::Work;

Work::of::<SendInvoice>("invoice")
    .input("order", 42)
    .for_subject("order", "42")
    .queue("billing")
    .start(&scarlett)
    .await?;
```

`Work` starts one step as a one-node workflow, with subject, metadata, queue, connection, priority and earliest start.

## Step policy

```rust
use scarlett::StepPolicy;

const POLICY: Option<StepPolicy> = Some(
    StepPolicy::new()
        .attempts(5)
        .timeout_seconds(3_600)
        .backoff_seconds(10)
        .max_backoff_seconds(240)
        .fail_on_timeout(true)
        .rerun_after_lost_worker(false),
);
```

A step type that sets `POLICY` gets its attempts, a backoff that doubles up to a cap, its time limit and a lease of the time limit plus 60 seconds. Its default `on_exception` then retries passing database errors, fails on permanent ones, and asks the step through `retries`, `retry_delay`, `ignores` and `failure_reason`. Inside a step, `policy::retry_later(seconds, reason)` waits and spends an attempt, and `policy::continue_later(seconds)` waits without spending one.

## Step lock

```rust
use scarlett::{WhenBusy, exclusively};

let value = exclusively(context, "sync:customer:42", 360, WhenBusy::ContinueAfter(30), || async move {
    // Only one run at a time reaches this point.
    Ok(serde_json::json!("done"))
})
.await?;
```

The step itself owns the lock, so the same step takes it back after a lost worker instead of waiting for it to expire.

## PHP Scarlett concept -> Rust equivalent

| PHP Scarlett | Rust |
| --- | --- |
| `ScarlettServiceProvider`, `config/scarlett.php` | `ScarlettServiceProvider` builder, `ScarlettConfig` |
| `Scarlett` facade, `Engine`, `Coordinator` | `Scarlett` (`Scarlett::resolve()`) |
| `Workflow`, `Node` | `Workflow`, `Node` |
| Step class extending `Step` | Type implementing the `Step` trait, registered with `.step::<S>()` |
| Constructor and `handle()` arguments | `build(inputs, context)` and `handle(context)` |
| Literal inputs, `FromResult` | `Node::input`, `Node::input_from` |
| `Service` and model inputs, payload mappers, enums | Not ported; values are JSON (see PARITY.md) |
| `Decision` | `Decision` |
| `Decision::children()`, runtime child plan | `Outcome::children(..)`, `ChildPlan` |
| `rescues:` node argument | `Node::rescues` |
| `onFailure()`, `onFailureWithoutInstance()` | `on_failure`, `on_failure_without_instance` with `HANDLES_FAILURE` |
| `ExecutionOptions` | `ExecutionOptions` |
| `RetryPolicy` contract | `RetryPolicy` trait: `BudgetRetryPolicy`, `NeverRerunLostWork` |
| `Throttled`, throttle policies | `Throttled`, `ThrottlePolicy`, `Context::rate_limit` |
| `Subject`, `SubjectSlot`, `replace()` | `Subject`, `SubjectSlot`, `Scarlett::replace` |
| `cooldown()`, `reopen()`, `withAdmission()` | `cooldown`, `reopen`, `with_admission` |
| `Context`, `whileCurrent()` | `Context`, `Context::while_current` |
| `ExecuteStep`, `ExecuteFailure` jobs | `ExecuteStep`, `ExecuteFailure` jobs |
| Custom step states and transitions | Not ported; `StepState` is a closed set |
| `scarlett:recover`, `archive`, `purge`, `prune-throttles` | Same command names |
| Friday `BackgroundWork` | `Work`, `work::*` |
| Friday `BackgroundStep` settings | `StepPolicy`, `policy::*` |
| Friday `StepLock` | `StepLock`, `exclusively` |
| Friday dispatch daemon and readiness check | `scarlett:daemon`, `scarlett:alive`, `keeper::*` |

## Tests

Run the suite against PostgreSQL, MySQL/MariaDB, or SQLite by setting `DATABASE_URL` (for example in `.cargo/config.local.toml`) and running `cargo test --all-features --test suite`. The Redis collision and soak tests additionally use a local Redis instance (`REDIS_URL`).

See [docs/databases.md](docs/databases.md) for engine-specific notes and [PARITY.md](PARITY.md) for what is ported, what is not, and how every PHP test maps to a Rust test.

## License

MIT — see [LICENSE](LICENSE).
