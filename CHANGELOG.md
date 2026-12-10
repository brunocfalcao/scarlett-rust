# Changelog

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
