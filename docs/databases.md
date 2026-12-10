# Database Support

Scarlett for Rust supports **PostgreSQL**, **MySQL / MariaDB**, and **SQLite** through additive Cargo features.

## Cargo Features

```toml
[dependencies]
# Default: PostgreSQL only
scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0" }

# MySQL / MariaDB only
scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0", default-features = false, features = ["mysql"] }

# SQLite only
scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0", default-features = false, features = ["sqlite"] }

# All database engines enabled together
scarlett = { git = "https://github.com/brunocfalcao/scarlett-rust", tag = "v1.0.0", features = ["postgres", "mysql", "sqlite"] }
```

| Feature | Forwarded `laravel-rust` feature | Default |
| --- | --- | --- |
| `postgres` | `laravel-rust/database-postgres` | Yes |
| `mysql` | `laravel-rust/database-mysql` | No |
| `sqlite` | `laravel-rust/database-sqlite` | No |

## Driver-Specific Schema & Query Details

Scarlett inspects `tx.driver()` / `db::default_connection()?.driver()` at runtime and adapts only where SQL dialects diverge:

| Area | PostgreSQL | MySQL / MariaDB | SQLite |
| --- | --- | --- | --- |
| Exact case & trailing-space keys (`scarlett_steps.{key,parent_key,rescues_key}`, `scarlett_step_locks.{name,owner}`) | Native byte-exact `VARCHAR` | `CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin` (`NO PAD`) | Native `BINARY` collation |
| `scarlett_slots_subject_lookup` index | `HASH (subject_id)` | Prefix index `(subject_id(191), subject_type(191))` | B-tree `(subject_id, subject_type)` |
| Row locking | `FOR UPDATE` / `FOR SHARE` | `FOR UPDATE` / `LOCK IN SHARE MODE` | Database writer lock (row-lock clauses omitted) |
| Idempotent inserts | `ON CONFLICT DO NOTHING` | `INSERT IGNORE` | `INSERT OR IGNORE` |
| Step lock acquire (`scarlett_step_locks`) | `INSERT ... ON CONFLICT (name) DO UPDATE ... WHERE ...` | Transaction (`insert_or_ignore` + `SELECT ... FOR UPDATE` + conditional `UPDATE`) | `INSERT ... ON CONFLICT (name) DO UPDATE ... WHERE ...` |

### Exact Collation Preservation

- **MySQL 8.0+ and MariaDB 11.4.6+ / 11.8.2+ / 13.x**: `utf8mb4_0900_bin` uses `NO PAD` semantics so `'step'`, `'Step'`, and `'step '` remain distinct keys.
- **Subject slots**: `slots.rs` additionally filters fetched rows in Rust with exact string equality (`subject.matches(...)`) so case- or trailing-space-insensitive collations on `TEXT` columns cannot leak another subject's slots.

## Passing vs. Permanent Database Errors

`scarlett::policy::is_passing_database_error` and `scarlett::policy::is_permanent_database_error` inspect the full error chain (`error.chain()`) so wrapped `sqlx::Error` values are classified and redacted consistently:

- **PostgreSQL**: passing SQLSTATEs include `40001`, `40P01`, `55P03`, `57014`, `08*` (`08000`–`08006`), `25006`, `25P03`, and `57P01`–`57P05`, plus transient messages such as `"too many connections"` and `"canceling statement due to lock timeout"`.
- **MySQL / MariaDB**: passing error codes include `1020`, `1040`, `1205` (lock wait timeout), `1213` (deadlock), and `08S01` (communication link failure).
- **SQLite**: passing primary error codes include `5` (`SQLITE_BUSY`, including extended codes such as `517` / `SQLITE_BUSY_SNAPSHOT`) and `6` (`SQLITE_LOCKED`).
- **Permanent errors**: `UniqueViolation`, `ForeignKeyViolation`, `NotNullViolation`, `CheckViolation`, and driver syntax/schema/type codes fail immediately without burning retry budgets.

## Production Recommendations

- **PostgreSQL** and **MySQL 8.0+ / MariaDB 11.4.6+ (InnoDB)** are recommended for multi-worker production workloads.
- **SQLite** is supported for local development, embedded deployments, and single-host workloads. Always enable WAL mode and a `busy_timeout`:

  ```text
  sqlite:///path/to/app.sqlite?mode=rwc&journal_mode=wal&busy_timeout=5000
  ```

  SQLite allows only one active writer at a time even in WAL mode; under heavy multi-worker contention, transient `SQLITE_BUSY` errors are retried automatically within `transaction_attempts` and step retry budgets.

### Windows Note for SQLite URLs

In `sqlx-sqlite 0.9.1`, URL parsing treats a colon after a Windows drive letter (`sqlite://C:/...` or `sqlite://D:/...`) as a host/port separator and fails with `InvalidPort`. Until upstream fixes this, use a forward-slash UNC path on Windows when pointing `DATABASE_URL` at a local SQLite file:

```text
sqlite:////127.0.0.1/d$/Projects/myapp/app.sqlite?mode=rwc&journal_mode=wal&busy_timeout=5000
```
