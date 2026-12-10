# Usage Guide

## Defining Steps

Implement `scarlett::Step` and register every step type on `ScarlettServiceProvider::step::<S>()`. Registering two distinct Rust types with the same `Step::NAME` fails validation at admission/engine startup; registering the same type twice is idempotent.

```rust
use scarlett::{Context, Inputs, Outcome, Step, async_trait};
use serde_json::json;

struct ChargeOrder {
    order_id: i64,
}

#[async_trait]
impl Step for ChargeOrder {
    const NAME: &'static str = "charge-order";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            order_id: inputs.get("order_id")?,
        })
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        context.heartbeat().await?;
        Ok(Outcome::Value(json!({ "charged": self.order_id })))
    }
}
```

### Optional Step Hooks & Constants

- `const POLICY: Option<StepPolicy>` — declarative attempts, exponential backoff cap, timeout, lease margin (`timeout + 60s`), `fail_on_timeout`, and `rerun_after_lost_worker`.
- `const HANDLES_FAILURE: bool` — enables durable `on_failure` / `on_failure_without_instance` execution when the step terminates in failure.
- `const RERUNS_AFTER_LOST_WORKER: bool` — respected when the provider uses `.retry_policy(NeverRerunLostWork)`.
- `throttle`, `before`, `verify`, `on_exception` — lifecycle hooks returning `Decision` or `Outcome`.
- `retries`, `retry_delay`, `ignores`, `failure_reason` — policy hooks used when `POLICY` is set.

## Workflows, Stages, Dependencies & Rescues

```rust
use scarlett::{Node, Scarlett, Workflow};

let workflow = Workflow::new(vec![
    Node::of::<ChargeOrder>("charge").input("order_id", 42),
    Node::of::<SendReceipt>("receipt")
        .stage(1)
        .input_from("charge", "charge"),
    Node::of::<RefundNotice>("refund").rescues("charge"),
])
.for_subject("order", "42")
.title("Checkout #42");

let scarlett = Scarlett::resolve().await?;
let record = scarlett.start(workflow).await?;
```

- Nodes in the same `stage(n)` run in parallel; stage `n + 1` starts once stage `n` settles.
- `input(name, value)` stores a JSON literal; `input_from(name, "step-key")` wires a predecessor's saved result.
- `parent("key")` nests a step under a parent node; `rescues("key")` runs only if its target fails.
- Return `Outcome::children(nodes).into()` from `handle()` to expand dynamic child graphs at runtime.

## Guarded Consumer Writes & Admission

Fence business database writes against lease expiry and workflow cancellation using `context.while_current(...)`:

```rust
context.while_current(|| async {
    // Runs inside a transaction only while this step attempt still owns its lease.
    Ok(())
}).await?;
```

Use `scarlett.with_admission(...)` to commit business writes atomically with workflow admission, and `scarlett.cooldown()` / `scarlett.reopen()` to pause and resume new admissions without interrupting running workflows.

## Subject Slots & Subject Deletion

Track a single active workflow per subject and named slot:

```rust
use scarlett::{Subject, SubjectSlot};

let subject = Subject::new("order", "42");
let slot = SubjectSlot::new(subject.clone(), "fulfillment");

// Replace the current workflow in `slot` atomically (cancels old, admits new).
scarlett.replace(&slot, |_previous| async { Ok(Some(workflow)) }).await?;

// Batch-read current workflows for a page of subjects in one query.
let current = scarlett.current_for_subjects(&[subject.clone()], "fulfillment").await?;

// Atomically revoke and remove all workflows/slots for a subject.
scarlett.delete_subject(&subject, |_locked| async { Ok(true) }).await?;
```

## Throttles & Rate Limits

Define named policies on `ScarlettConfig::throttles` and acquire shared rolling-window grants inside a step's `throttle()` or `before()` hook:

```rust
use scarlett::ThrottlePolicy;

ScarlettServiceProvider::new().configure(|config| {
    config.throttles.insert(
        "stripe".to_owned(),
        ThrottlePolicy { max_requests: 20, per_seconds: 60 },
    );
});
```

Inside a step, call `context.rate_limit("stripe", "account-1").await?` or return `Err(Throttled::new(10).with_code("429").with_source("stripe").into())`. Throttles defer execution without spending failure retries.

## Single-Step Work, Step Policies & Step Locks

- **Single-step work**: `Work::of::<MyStep>("sync").input("id", 7).for_subject("item", "7").start(&scarlett).await?` wraps one step as a one-node workflow.
- **Step policy**: Set `const POLICY: Option<StepPolicy> = Some(StepPolicy::new()...);` to get bounded exponential backoff, automatic retry of passing database errors, and `policy::retry_later(seconds, reason)` / `policy::continue_later(seconds)`.
- **Exclusive step lock**: `exclusively(context, "sync:7", 360, WhenBusy::ContinueAfter(30), || async { ... }).await?` serializes work across workers under the step's own lock owner and releases the lock cleanly even if the closure panics.

## Console Commands

| Command | Description |
| --- | --- |
| `scarlett:daemon` | Runs recovery every `--recover-every` seconds (default 15) and updates the keeper heartbeat every `--sleep` ms (default 1000). Supports `--ticks=N`. |
| `scarlett:alive` | Exits `0` if the keeper heartbeat is fresher than `keeper_max_age_seconds`, `1` otherwise. |
| `scarlett:recover [workflow]` | Runs one recovery pass globally or for a single workflow UUID. |
| `scarlett:archive --days=N \| --minutes=N` | Archives settled workflows older than the cutoff in bounded batches. |
| `scarlett:purge --days=N \| --minutes=N` | Permanently deletes archived settled workflows older than the cutoff in bounded batches. |
| `scarlett:prune-throttles` | Removes expired rows from `scarlett_throttles` in bounded batches. |
