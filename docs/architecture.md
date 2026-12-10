# Architecture

Scarlett for Rust is a database-backed workflow engine for `laravel-rust`. Plain queue jobs (`ExecuteStep` and `ExecuteFailure`) drive execution; the database is the single source of truth for graph state, ownership leases, outbox deliveries, rate-limit grants, and durable failure hooks.

## Schema (9 tables, no cascading deletes)

All foreign keys use `ON DELETE RESTRICT`. Retention and subject deletion delete child rows explicitly inside bounded transactions.

| Table | Role |
| --- | --- |
| `scarlett_control` | Single admission-control row (`id = 'admission'`, `cooldown` flag) serialized with row locks. |
| `scarlett_workflows` | Workflow envelope: status (`held`, `running`, `completed`, `failed`, `cancelled`), timestamps, `archived_at`, optional subject, metadata, labels. |
| `scarlett_steps` | Every step node: `key`, `class` (`Step::NAME`), `state`, `parent_key`, `rescues_key`, dependencies, inputs, result, `action_completed`, attempt UUID, `lease_until`, retry/verification counters, execution snapshot, throttle reservations, signature/arguments audit. |
| `scarlett_deliveries` | Transactional outbox for step queue jobs (`attempt`, `available_at`, `sent_at`, `publishing_until`). |
| `scarlett_history` | Append-only state transition journal per step. |
| `scarlett_subject_slots` | Current workflow pointer per `(subject_type, subject_id, name)` hashed to a 64-char SHA-256 primary key. |
| `scarlett_failures` | Durable failure hook queue/state per failed step (`pending`, `queued`, `running`, `completed`, `failed`, `cancelled`), snapshot, lease, and outbox columns. |
| `scarlett_throttles` | Shared rolling-window rate-limit buckets keyed by SHA-256 `(policy, sharing_key)`. |
| `scarlett_step_locks` | Owner-fenced exclusive step locks (`name`, `owner`, `expires_at`) so a step reclaims its own lock after worker loss. |

## Execution lifecycle

1. **Admission (`src/admission.rs`, `src/definition.rs`)**: Validates engine configuration, duplicate `Step::NAME` registrations, graph acyclicity, key length/UTF-8, routing names, and JSON nesting (`MAX_JSON_DEPTH = 100`). Under a transaction, acquires the `scarlett_control` lock, writes the workflow, steps, history, and initial deliveries, then flushes the outbox after commit. During cooldown, workflows are stored as `held` without dispatching until `reopen()`.
2. **Claim & Lease (`src/engine.rs`, `src/runner.rs`)**: A worker claims a queued step attempt by matching `(step_id, attempt)` and setting `state = 'running'` and `lease_until`. No database connection is held while user code (`build`, `throttle`, `before`, `handle`, `verify`, `on_exception`) executes.
3. **Action, Save, Verify, Finish**:
   - Inputs are resolved in one batched read of predecessor results.
   - `build` panics fail fast via `StepPanicked` (terminal in `InputExceptionHandler`).
   - Action results are persisted (`save_action`) before `verify` runs. Verification retries skip `handle` and `signature::record(Build)` so the business action is never replayed.
   - Passing database errors during result save or child handoff are classified consistently by `policy::is_passing_database_error` across PostgreSQL, MySQL/MariaDB, and SQLite. Database errors stored in `scarlett_steps.error` or `scarlett_history.reason` are redacted to their SQLSTATE/code while full details are logged.
4. **Progression & Runtime Children**: Completing a step evaluates downstream stage barriers, nested child-before-parent settlement, rescue activation (`rescues_key`), and workflow settlement in one locked transaction. Returning `Outcome::children(..)` transitions the parent to `WaitingForChildren` and admits validated child nodes.
5. **Durable Failure Hooks (`src/failures.rs`)**: Steps with `HANDLES_FAILURE = true` create a `scarlett_failures` row. Child failure hooks drain before their parent's hook is released. `publish()` batch-loads owner steps in chunks of 500 to avoid N+1 queries.
6. **Recovery (`src/engine.rs`, `src/failures.rs`)**: `recover()` scans active candidates in keyset-paginated batches of 100 (`id > cursor ORDER BY id LIMIT 100`) and skips `'pending'` failure hooks and snapshot payloads during scanning. Expired leases are delegated to the configured `RetryPolicy` (`BudgetRetryPolicy` by default, or opt-in `NeverRerunLostWork`).

## Lock ordering

To avoid deadlocks under concurrent workers, slot replacement, subject deletion, and retention, transactions follow a strict lock order:

1. `scarlett_control` (when checking/toggling cooldown or reopening).
2. `scarlett_subject_slots` (ordered by `id`).
3. `scarlett_workflows` (ordered by `id`).
4. `scarlett_steps` (ordered by `workflow_id, id`).
5. Consumer tables inside `Context::while_current` / `with_admission` / `replace` / `delete_subject` callbacks.

## Keeper & Maintenance

`scarlett:daemon` runs the periodic recovery loop and writes a heartbeat to the configured cache store (`keeper_cache_store`). `scarlett:alive` verifies the heartbeat is fresher than `keeper_max_age_seconds` (minimum 5 seconds, default 15). `ScarlettServiceProvider::schedule_retention(days)` registers hourly archiving (`scarlett:archive`) and daily purging (`scarlett:purge`).
