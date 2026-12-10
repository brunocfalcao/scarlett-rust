# Changelog

## 1.0.0 - 2026-12-10

First stable release of Scarlett for Rust, at full functional parity with PHP Scarlett v2.4.2 across PostgreSQL, MySQL/MariaDB, and SQLite.

### Improvements

- `[IMPROVED]` Promote crate to stable `1.0.0` with locked multi-database schema, hardened engine lifecycle, full documentation, and 602 passing tests across PostgreSQL, MySQL/MariaDB, SQLite, and Redis.

## 0.2.0 - 2026-12-10

Multi-database support (PostgreSQL, MySQL/MariaDB, SQLite), parity hardening with PHP Scarlett v2.4.2, cross-platform Windows support, and package documentation.

### Features

- `[NEW FEATURE]` Add additive Cargo features `postgres` (default), `mysql`, and `sqlite` with driver-aware migrations, locking, upserts, and transient error classification across PostgreSQL, MySQL/MariaDB, and SQLite.
- `[NEW FEATURE]` Add optional `code` and `source` metadata to `Throttled` (`with_code`, `with_source`, `with_message`) matching PHP Scarlett v2.4.0.
- `[NEW FEATURE]` Add MIT `LICENSE`, crate publishing metadata, and package documentation (`docs/architecture.md`, `docs/guide.md`, `docs/databases.md`).

### Fixes

- `[BUG FIX]` Walk the full `error.chain()` when redacting and classifying wrapped `sqlx::Error` instances so database queries and parameter bindings never leak into stored step or history records, while logging full errors.
- `[BUG FIX]` Unify passing database error detection between result-save/child-handoff recovery and `StepPolicy` across PostgreSQL, MySQL/MariaDB, and SQLite.
- `[BUG FIX]` Fail fast with `StepPanicked` (terminal in `InputExceptionHandler`) when `Step::build()` panics instead of burning the retry budget.
- `[BUG FIX]` Reject duplicate `Step::NAME` registration across distinct Rust types during engine validation while keeping repeated registration of the same type idempotent.
- `[BUG FIX]` Release `StepLock` in `exclusively()` even when the guarded closure panics.
- `[BUG FIX]` Enforce `decision.state == Some(StepState::Completed)` in `engine::admit_children`.
- `[BUG FIX]` Preserve exact case and trailing-space key semantics on MySQL/MariaDB (`utf8mb4_0900_bin`) and filter subject slot matches in Rust against collation equivalence.
- `[BUG FIX]` Make `examples/scarlett-host` and the host/collision test harnesses work on Windows as well as Unix (8 MiB CLI stack, cross-platform stress workers, direct `sqlx` test database setup, `/up` health route, trimmed string subtotals).

### Improvements

- `[IMPROVED]` Keyset-paginate step and failure recovery scans in batches of 100 (`LIMIT 1` for `stalled()`), skip `'pending'` failure hooks and `snapshot` payloads during recovery scans, and batch-load owner steps in `failures::publish` (eliminating N+1 queries).
- `[IMPROVED]` Skip redundant `signature::record(Build)` writes during verification retries when `action_completed` is already true.
- `[IMPROVED]` Add `tests/suite/hardening.rs` and expanded result-persistence coverage (602 total tests; all 415 core suite tests verified on PostgreSQL, MySQL/MariaDB, and SQLite).

## 0.1.0 - 2026-12-06

First version: a port of PHP Scarlett to Laravel for Rust 0.2 on PostgreSQL.

### Added

- Workflow definition: staged nodes, parallel stages, literal inputs and inputs taken from earlier results, parents, rescue nodes, subject, metadata, title, queue, connection, priority and earliest start.
- Engine: claim, lease, heartbeat, saved action, verification, finish, decisions (complete, children, skip, stop, fail, retry, throttle), cancellation of a step or a whole workflow.
- Runtime children, nested children and child-before-parent settlement.
- Durable failure hooks with their own lease, retries and recovery.
- Recovery of expired leases and lost deliveries, with a pluggable retry policy (`BudgetRetryPolicy` by default, `NeverRerunLostWork` to opt in).
- Outbox delivery, history journal, workflow attempt lock, admission control (cooldown, held workflows, reopen).
- Subject slots with replace, subject deletion, current workflow lookups.
- Throttles and named rate limits.
- Archive and purge of settled workflows.
- Commands: `scarlett:recover`, `scarlett:archive`, `scarlett:purge`, `scarlett:prune-throttles`, `scarlett:daemon`, `scarlett:alive`.
- Single-step work (`Work`), step policy (`StepPolicy`), exclusive step lock (`StepLock`, `exclusively`), keeper heartbeat and scheduled retention.
- Migrations for the Scarlett tables and the step lock table. No foreign key cascades on delete.

### Not included

- Encrypted payloads, payload mappers, enum and model references.
- Custom step states, transitions and completion guards.
- SQLite and MySQL support.
- The Scarlett UI.
