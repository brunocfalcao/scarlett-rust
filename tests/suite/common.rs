#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock};

use laravel::db::{self, Driver};
use laravel::foundation::ApplicationBuilder;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use scarlett::{
    ChildPlan, Context, Decision, Dispatch, ExecutionOptions, Failure, FailureRecord, Inputs, Node, Outcome, Parameter,
    Scarlett, ScarlettConfig, ScarlettServiceProvider, Step, StepRecord, Throttle, Throttled, Transport,
    WorkflowRecord, async_trait,
};
use serde_json::{Value, json};

pub use laravel::time::ToSpan;

/// What the fixtures did, per workflow, so tests running side by side never see each other.
pub mod probe {
    use super::*;

    #[derive(Default)]
    struct Store {
        counts: HashMap<(Uuid, String), i64>,
        entries: HashMap<(Uuid, String), Vec<Value>>,
        flags: HashSet<(Uuid, String)>,
    }

    static STORE: LazyLock<Mutex<Store>> = LazyLock::new(Mutex::default);

    fn store() -> MutexGuard<'static, Store> {
        STORE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn bump(workflow: Uuid, name: &str) {
        *store().counts.entry((workflow, name.to_owned())).or_default() += 1;
    }

    pub fn count(workflow: Uuid, name: &str) -> i64 {
        store().counts.get(&(workflow, name.to_owned())).copied().unwrap_or(0)
    }

    /// Every counter of the workflow whose name starts with `prefix`, without the prefix.
    pub fn counts(workflow: Uuid, prefix: &str) -> BTreeMap<String, i64> {
        store()
            .counts
            .iter()
            .filter(|((owner, name), _)| *owner == workflow && name.starts_with(prefix))
            .map(|((_, name), count)| (name[prefix.len()..].to_owned(), *count))
            .collect()
    }

    pub fn log(workflow: Uuid, channel: &str, entry: Value) {
        store()
            .entries
            .entry((workflow, channel.to_owned()))
            .or_default()
            .push(entry);
    }

    pub fn entries(workflow: Uuid, channel: &str) -> Vec<Value> {
        store()
            .entries
            .get(&(workflow, channel.to_owned()))
            .cloned()
            .unwrap_or_default()
    }

    pub fn set(workflow: Uuid, flag: &str, on: bool) {
        let key = (workflow, flag.to_owned());

        if on {
            store().flags.insert(key);
        } else {
            store().flags.remove(&key);
        }
    }

    pub fn on(workflow: Uuid, flag: &str) -> bool {
        store().flags.contains(&(workflow, flag.to_owned()))
    }
}

pub fn provider() -> ScarlettServiceProvider {
    ScarlettServiceProvider::new()
        .step::<Controlled>()
        .step::<Echo>()
        .step::<FailureAware>()
        .step::<InstanceFailure>()
        .step::<FallbackOnlyFailure>()
        .step::<RuntimeParent>()
        .step::<LifecycleEdge>()
        .step::<Throttling>()
        .step::<RateLimited>()
        .step::<InvalidChildPlan>()
        .step::<HandlerChildPlan>()
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(provider());
        })
        .refresh_database()
}

pub fn create() -> Application {
    configure().create()
}

/// Application for tests that install database triggers. On MySQL and MariaDB, DDL such as
/// `CREATE TRIGGER` implicitly commits an open transaction, so those tests run outside the
/// `refresh_database` wrapper transaction while PostgreSQL and SQLite keep full rollback isolation.
pub fn create_for_triggers() -> Application {
    let url = std::env::var("DATABASE_URL").unwrap_or_default();
    if url.starts_with("mysql://") || url.starts_with("mariadb://") {
        Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_providers(|providers| {
                providers.add(provider());
            })
            .create()
    } else {
        create()
    }
}

/// The engine with the default configuration and every fixture step.
pub fn scarlett() -> Scarlett {
    provider().build()
}

/// An engine of its own for one test, with a changed configuration.
pub fn engine(change: impl FnOnce(&mut ScarlettConfig)) -> Scarlett {
    provider().configure(change).build()
}

pub async fn states_of(workflow: Uuid) -> BTreeMap<String, String> {
    StepRecord::for_workflow(workflow)
        .await
        .unwrap()
        .into_iter()
        .map(|step| (step.key, step.state.as_str().to_owned()))
        .collect()
}

pub fn states<const N: usize>(expected: [(&str, &str); N]) -> BTreeMap<String, String> {
    expected
        .into_iter()
        .map(|(key, state)| (key.to_owned(), state.to_owned()))
        .collect()
}

pub fn controlled(key: &str, mode: &str) -> Node {
    Node::of::<Controlled>(key).input("name", key).input("mode", mode)
}

pub fn ok(key: &str) -> Node {
    controlled(key, "success")
}

pub async fn step(workflow: Uuid, key: &str) -> StepRecord {
    StepRecord::by_key(workflow, key)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("step {key} is missing"))
}

pub async fn workflow(id: Uuid) -> WorkflowRecord {
    WorkflowRecord::find(id).await.unwrap().expect("workflow is missing")
}

pub async fn status_of(id: Uuid) -> String {
    workflow(id).await.status
}

/// Deliver the step's current attempt to the real runner. A step that was never queued gets a token
/// that cannot claim anything.
pub async fn run_step(scarlett: &Scarlett, workflow: Uuid, key: &str) {
    let step = step(workflow, key).await;

    scarlett
        .run_step(step.id, step.attempt.unwrap_or_else(Uuid::nil))
        .await
        .unwrap();
}

pub async fn failure_of(workflow: Uuid, key: &str) -> Option<FailureRecord> {
    FailureRecord::for_step(step(workflow, key).await.id).await.unwrap()
}

pub async fn run_failure(scarlett: &Scarlett, workflow: Uuid, key: &str) {
    let failure = failure_of(workflow, key)
        .await
        .unwrap_or_else(|| panic!("step {key} has no failure hook"));

    scarlett
        .run_failure(failure.id, failure.attempt.unwrap_or_else(Uuid::nil))
        .await
        .unwrap();
}

pub async fn sent_at(step_id: Uuid) -> Option<Timestamp> {
    db::query!("SELECT sent_at FROM scarlett_deliveries WHERE step_id = {step_id} ORDER BY created_at DESC LIMIT 1")
        .select_as::<Option<Timestamp>>()
        .await
        .unwrap()
        .into_iter()
        .next()
        .flatten()
}

pub async fn forget_delivery(step_id: Uuid) {
    db::query!("UPDATE scarlett_deliveries SET sent_at = NULL WHERE step_id = {step_id}")
        .update()
        .await
        .unwrap();
}

pub async fn expire_lease(step_id: Uuid) {
    let past = Timestamp::from_microsecond(scarlett::clock::now().as_microsecond() - 1_000_000).unwrap();

    db::query!("UPDATE scarlett_steps SET lease_until = {past} WHERE id = {step_id}")
        .update()
        .await
        .unwrap();
}

pub async fn children_of(workflow: Uuid, parent_key: &str) -> Vec<StepRecord> {
    let mut children: Vec<StepRecord> = StepRecord::for_workflow(workflow)
        .await
        .unwrap()
        .into_iter()
        .filter(|step| step.parent_key.as_deref() == Some(parent_key))
        .collect();
    children.sort_by(|left, right| left.key.cmp(&right.key));

    children
}

pub async fn step_count(workflow: Uuid) -> usize {
    StepRecord::for_workflow(workflow).await.unwrap().len()
}

pub async fn ddl(sql: String) {
    db::default_connection()
        .unwrap()
        .query(db::sqlx::AssertSqlSafe(sql))
        .unprepared()
        .await
        .unwrap();
}

async fn session_stmt(sql: String) {
    db::default_connection()
        .unwrap()
        .query(db::sqlx::AssertSqlSafe(sql))
        .unprepared()
        .await
        .unwrap();
}

pub fn expected_trigger_sqlstate(pg_state: &str) -> String {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => pg_state.to_owned(),
        Driver::MySql | Driver::MariaDb => match pg_state {
            "P0001" => "45000".to_owned(),
            "40P01" => "40001".to_owned(),
            other => other.to_owned(),
        },
        Driver::Sqlite => "1811".to_owned(),
    }
}

pub fn expected_duplicate_sqlstate() -> &'static str {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => "23505",
        Driver::MySql | Driver::MariaDb => "23000",
        Driver::Sqlite => "1555",
    }
}

/// Make the database itself refuse history rows that record a move to `to_state`. The refusal is a
/// real database error raised inside the engine's own write.
pub async fn block_history_insert(trigger: &str, to_state: &str, message: &str) {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => {
            ddl(format!(
                "CREATE OR REPLACE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN \
                 IF NEW.to_state = '{to_state}' THEN RAISE EXCEPTION '{message}'; END IF; RETURN NEW; END $fn$; \
                 CREATE TRIGGER {trigger} BEFORE INSERT ON scarlett_history FOR EACH ROW EXECUTE FUNCTION {trigger}();"
            ))
            .await;
        }
        Driver::MySql | Driver::MariaDb => {
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE INSERT ON scarlett_history FOR EACH ROW \
                 BEGIN IF NEW.to_state = '{to_state}' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = '{message}'; END IF; END"
            ))
            .await;
        }
        Driver::Sqlite => {
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE INSERT ON scarlett_history \
                 WHEN NEW.to_state = '{to_state}' \
                 BEGIN SELECT RAISE(ABORT, '{message}'); END"
            ))
            .await;
        }
    }
}

/// Refuse the first `times` inserts of a child of `parent_key` with the given SQLSTATE.
pub async fn block_child_inserts(trigger: &str, parent_key: &str, times: i64, sqlstate: &str) {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => {
            ddl(format!(
                "CREATE SEQUENCE {trigger}_seq; \
                 CREATE OR REPLACE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN \
                 IF NEW.parent_key = '{parent_key}' AND nextval('{trigger}_seq') <= {times} THEN \
                 RAISE EXCEPTION 'private row text' USING ERRCODE = '{sqlstate}'; END IF; RETURN NEW; END $fn$; \
                 CREATE TRIGGER {trigger} BEFORE INSERT ON scarlett_steps FOR EACH ROW EXECUTE FUNCTION {trigger}();"
            ))
            .await;
        }
        Driver::MySql | Driver::MariaDb => {
            let state = mysql_signal_state(sqlstate);
            let msg = mysql_signal_message(sqlstate, "private row text");
            session_stmt(format!("SET @_scarlett_trig_{trigger} = 0")).await;
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE INSERT ON scarlett_steps FOR EACH ROW \
                 BEGIN IF NEW.parent_key = '{parent_key}' THEN \
                 SET @_scarlett_trig_{trigger} = IFNULL(@_scarlett_trig_{trigger}, 0) + 1; \
                 IF @_scarlett_trig_{trigger} <= {times} THEN \
                 SIGNAL SQLSTATE '{state}' SET MESSAGE_TEXT = '{msg}'; END IF; END IF; END"
            ))
            .await;
        }
        Driver::Sqlite => {
            let msg = sqlite_signal_message(sqlstate, "private row text");
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE INSERT ON scarlett_steps \
                 WHEN NEW.parent_key = '{parent_key}' \
                 BEGIN SELECT RAISE(ABORT, '{msg}'); END"
            ))
            .await;
        }
    }
}

/// Refuse the first `times` saves of a result on step `key` with the given SQLSTATE. The error text
/// quotes `quoted`, the way a real database error quotes the row it refused.
pub async fn block_result_save(trigger: &str, key: &str, times: i64, sqlstate: &str, quoted: &str) {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => {
            ddl(format!(
                "CREATE SEQUENCE {trigger}_seq; \
                 CREATE OR REPLACE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN \
                 IF NEW.key = '{key}' AND NEW.has_result AND NOT OLD.has_result AND nextval('{trigger}_seq') <= {times} THEN \
                 RAISE EXCEPTION 'refused row: {quoted}' USING ERRCODE = '{sqlstate}'; END IF; RETURN NEW; END $fn$; \
                 CREATE TRIGGER {trigger} BEFORE UPDATE ON scarlett_steps FOR EACH ROW EXECUTE FUNCTION {trigger}();"
            ))
            .await;
        }
        Driver::MySql | Driver::MariaDb => {
            let state = mysql_signal_state(sqlstate);
            let msg = mysql_signal_message(sqlstate, &format!("refused row: {quoted}"));
            session_stmt(format!("SET @_scarlett_trig_{trigger} = 0")).await;
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE UPDATE ON scarlett_steps FOR EACH ROW \
                 BEGIN IF NEW.`key` = '{key}' AND NEW.has_result = 1 AND OLD.has_result = 0 THEN \
                 SET @_scarlett_trig_{trigger} = IFNULL(@_scarlett_trig_{trigger}, 0) + 1; \
                 IF @_scarlett_trig_{trigger} <= {times} THEN \
                 SIGNAL SQLSTATE '{state}' SET MESSAGE_TEXT = '{msg}'; END IF; END IF; END"
            ))
            .await;
        }
        Driver::Sqlite => {
            let msg = sqlite_signal_message(sqlstate, &format!("refused row: {quoted}"));
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE UPDATE ON scarlett_steps \
                 WHEN NEW.\"key\" = '{key}' AND NEW.has_result = 1 AND OLD.has_result = 0 \
                 BEGIN SELECT RAISE(ABORT, '{msg}'); END"
            ))
            .await;
        }
    }
}

/// Refuse the first `times` row changes of one kind on a table with the given SQLSTATE. `event` is
/// INSERT, UPDATE or DELETE. [`trigger_calls`] tells how often the trigger ran.
pub async fn refuse_row_changes(trigger: &str, table: &str, event: &str, times: i64, sqlstate: &str) {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => {
            ddl(format!(
                "CREATE SEQUENCE {trigger}_seq; \
                 CREATE OR REPLACE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN \
                 IF nextval('{trigger}_seq') <= {times} THEN \
                 RAISE EXCEPTION 'refused for the test' USING ERRCODE = '{sqlstate}'; END IF; \
                 IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $fn$; \
                 CREATE TRIGGER {trigger} BEFORE {event} ON {table} FOR EACH ROW EXECUTE FUNCTION {trigger}();"
            ))
            .await;
        }
        Driver::MySql | Driver::MariaDb => {
            let state = mysql_signal_state(sqlstate);
            let msg = mysql_signal_message(sqlstate, "refused for the test");
            session_stmt(format!("SET @_scarlett_trig_{trigger} = 0")).await;
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE {event} ON {table} FOR EACH ROW \
                 BEGIN SET @_scarlett_trig_{trigger} = IFNULL(@_scarlett_trig_{trigger}, 0) + 1; \
                 IF @_scarlett_trig_{trigger} <= {times} THEN \
                 SIGNAL SQLSTATE '{state}' SET MESSAGE_TEXT = '{msg}'; END IF; END"
            ))
            .await;
        }
        Driver::Sqlite => {
            let msg = sqlite_signal_message(sqlstate, "refused for the test");
            ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await;
            ddl(format!(
                "CREATE TRIGGER {trigger} BEFORE {event} ON {table} \
                 BEGIN SELECT RAISE(ABORT, '{msg}'); END"
            ))
            .await;
        }
    }
}

fn mysql_signal_state(sqlstate: &str) -> &str {
    // MySQL/MariaDB SIGNAL accepts standard 5-character SQLSTATEs (alphanumeric, not starting with 00/01/02).
    if sqlstate == "40P01" { "40001" } else { sqlstate }
}

fn mysql_signal_message(sqlstate: &str, base: &str) -> String {
    if sqlstate == "40P01" {
        format!("deadlock detected: {base}")
    } else {
        base.to_owned()
    }
}

fn sqlite_signal_message(sqlstate: &str, base: &str) -> String {
    if matches!(sqlstate, "40001" | "40P01" | "08006" | "57P03") {
        format!("deadlock detected: {base}")
    } else {
        base.to_owned()
    }
}

pub async fn trigger_calls(trigger: &str) -> i64 {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => db::default_connection()
            .unwrap()
            .query(db::sqlx::AssertSqlSafe(format!(
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM {trigger}_seq"
            )))
            .select_as::<i64>()
            .await
            .unwrap()[0],
        Driver::MySql | Driver::MariaDb => db::default_connection()
            .unwrap()
            .query(db::sqlx::AssertSqlSafe(format!(
                "SELECT CAST(IFNULL(@_scarlett_trig_{trigger}, 0) AS SIGNED)"
            )))
            .select_one_as::<i64>()
            .await
            .unwrap()
            .unwrap_or(0),
        Driver::Sqlite => 0,
    }
}

pub async fn drop_trigger(trigger: &str, table: &str) {
    match db::default_connection().unwrap().driver() {
        Driver::Postgres => ddl(format!("DROP TRIGGER IF EXISTS {trigger} ON {table}")).await,
        Driver::MySql | Driver::MariaDb | Driver::Sqlite => ddl(format!("DROP TRIGGER IF EXISTS {trigger}")).await,
    }
}

pub fn is_postgres() -> bool {
    db::default_connection().unwrap().driver() == Driver::Postgres
}

pub fn is_sqlite() -> bool {
    db::default_connection().unwrap().driver() == Driver::Sqlite
}

/// Runs an async block under a task-scoped `tracing` subscriber (surviving `.await` thread hops)
/// and returns `(result, captured_messages)`.
pub async fn with_captured_logs<T, Fut>(work: Fut) -> (T, Vec<String>)
where
    Fut: std::future::Future<Output = T>,
{
    use tracing::instrument::WithSubscriber;

    struct Collector(Arc<Mutex<Vec<String>>>);

    struct MessageVisitor(String);
    impl tracing::field::Visit for MessageVisitor {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if !self.0.is_empty() {
                self.0.push(' ');
            }
            self.0.push_str(&format!("{}={value:?}", field.name()));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if !self.0.is_empty() {
                self.0.push(' ');
            }
            self.0.push_str(&format!("{}={value}", field.name()));
        }
    }

    impl tracing::Subscriber for Collector {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut visitor = MessageVisitor(String::new());
            event.record(&mut visitor);
            self.0.lock().unwrap().push(visitor.0);
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    let entries = Arc::new(Mutex::new(Vec::new()));
    let outcome = work.with_subscriber(Collector(Arc::clone(&entries))).await;
    let messages = entries.lock().unwrap().clone();

    (outcome, messages)
}

pub fn message(error: &laravel::Error) -> String {
    error.to_string()
}

/// A transport that can refuse to send and counts what it was asked to send.
#[derive(Default)]
pub struct Wire {
    pub down: std::sync::atomic::AtomicBool,
    pub steps: Mutex<Vec<Dispatch>>,
    pub failures: Mutex<Vec<Dispatch>>,
    pub attempts: AtomicU64,
}

impl Wire {
    pub fn step_count(&self) -> usize {
        self.steps.lock().unwrap().len()
    }

    pub fn failure_count(&self) -> usize {
        self.failures.lock().unwrap().len()
    }

    pub fn cut(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }
}

#[derive(Clone, Default)]
pub struct WireTransport(pub Arc<Wire>);

#[async_trait]
impl Transport for WireTransport {
    async fn step(&self, dispatch: &Dispatch) -> laravel::Result<()> {
        self.0.attempts.fetch_add(1, Ordering::SeqCst);
        if self.0.down.load(Ordering::SeqCst) {
            return Err(laravel::Error::msg("Transport unavailable"));
        }

        self.0.steps.lock().unwrap().push(dispatch.clone());

        Ok(())
    }

    async fn failure(&self, dispatch: &Dispatch) -> laravel::Result<()> {
        self.0.attempts.fetch_add(1, Ordering::SeqCst);
        if self.0.down.load(Ordering::SeqCst) {
            return Err(laravel::Error::msg("Transport unavailable"));
        }

        self.0.failures.lock().unwrap().push(dispatch.clone());

        Ok(())
    }
}

/// An engine whose deliveries go to an in-memory wire the test controls.
pub fn wired(change: impl FnOnce(&mut ScarlettConfig)) -> (Scarlett, Arc<Wire>) {
    let wire = Arc::new(Wire::default());
    let scarlett = provider()
        .configure(change)
        .transport(WireTransport(Arc::clone(&wire)))
        .build();

    (scarlett, wire)
}

/// Runs every queued, due step and failure hook until nothing is left to run.
pub async fn drain(scarlett: &Scarlett, workflow: Uuid) {
    for _ in 0..500 {
        let now = scarlett::clock::now();
        let due = StepRecord::for_workflow(workflow)
            .await
            .unwrap()
            .into_iter()
            .find(|step| step.state == scarlett::StepState::Queued && step.available_at.is_some_and(|at| at <= now));

        if let Some(step) = due {
            scarlett.run_step(step.id, step.attempt.unwrap()).await.unwrap();
            continue;
        }

        let hook = FailureRecord::for_workflow(workflow)
            .await
            .unwrap()
            .into_iter()
            .find(|failure| {
                failure.status == scarlett::FailureStatus::Queued && failure.available_at.is_some_and(|at| at <= now)
            });

        match hook {
            Some(failure) => scarlett
                .run_failure(failure.id, failure.attempt.unwrap())
                .await
                .unwrap(),
            None => return,
        }
    }

    panic!("the workflow never came to rest");
}

fn text(inputs: &Inputs, name: &str, default: &str) -> laravel::Result<String> {
    Ok(inputs.optional::<String>(name)?.unwrap_or_else(|| default.to_owned()))
}

fn value(inputs: &Inputs, name: &str) -> Value {
    inputs.raw(name).cloned().unwrap_or(Value::Null)
}

/// A configurable business step that makes lifecycle outcomes observable. The construction and
/// action logs reveal early construction or duplicate execution.
pub struct Controlled {
    pub name: String,
    pub mode: String,
    pub value: Value,
}

impl Controlled {
    fn from(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        let step = Self {
            name: inputs.get("name")?,
            mode: text(inputs, "mode", "success")?,
            value: value(inputs, "value"),
        };
        probe::log(context.workflow_id, "constructed", json!([step.name, step.value]));

        Ok(step)
    }

    fn precheck(&self) -> Option<Decision> {
        match self.mode.as_str() {
            "skip" => Some(Decision::skip()),
            "stop" => Some(Decision::stop()),
            "fail" => Some(Decision::fail()),
            _ => None,
        }
    }

    fn act(&self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, &format!("action:{}", self.name));

        match self.mode.as_str() {
            "throw" => Err(laravel::Error::msg("test failure")),
            "throttle" => Err(Throttled::new(10).into()),
            "panic" => panic!("test panic"),
            _ => Ok(Outcome::Value(self.value.clone())),
        }
    }
}

#[async_trait]
impl Step for Controlled {
    const NAME: &'static str = "controlled";

    fn parameters() -> Option<Vec<Parameter>> {
        Some(vec![
            Parameter::required("name"),
            Parameter::optional("mode"),
            Parameter::optional("value"),
        ])
    }

    fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        Self::from(inputs, context)
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok(self.precheck())
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        self.act(context)
    }

    async fn verify(&mut self, _context: &Context, _result: &Value) -> laravel::Result<bool> {
        Ok(self.mode != "verify")
    }
}

/// Returns its supplied value unchanged, including null.
pub struct Echo(Value);

#[async_trait]
impl Step for Echo {
    const NAME: &'static str = "echo";

    fn parameters() -> Option<Vec<Parameter>> {
        Some(vec![Parameter::optional("value")])
    }

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(value(inputs, "value")))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(self.0.clone()))
    }
}

/// Makes the original failure and the later failure hook independently controllable. The flags
/// `construction_throws` and `hook_throws` break construction and the hook for one workflow.
pub struct FailureAware(Controlled);

pub async fn record_failure(context: &Context, failure: &Failure, name: String, fallback: bool) -> laravel::Result<()> {
    let workflow_id = context.workflow_id;
    let entry = json!({
        "name": name,
        "cause": failure.cause.as_str(),
        "reason": failure.reason,
        "id": failure.id.to_string(),
        "fallback": fallback,
    });

    // The same ownership guard as a real application write: a stale hook attempt appends nothing.
    context
        .while_current(move || {
            let entry = entry.clone();

            async move {
                let mut metadata = workflow(workflow_id).await.metadata.unwrap_or_else(|| json!({}));
                if !metadata.is_object() {
                    metadata = json!({});
                }
                let failures = metadata
                    .as_object_mut()
                    .unwrap()
                    .entry("failures")
                    .or_insert_with(|| json!([]));
                failures.as_array_mut().unwrap().push(entry);

                db::query!("UPDATE scarlett_workflows SET metadata = {metadata} WHERE id = {workflow_id}")
                    .update()
                    .await?;

                Ok(())
            }
        })
        .await?;

    Ok(())
}

#[async_trait]
impl Step for FailureAware {
    const NAME: &'static str = "failure-aware";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        if probe::on(context.workflow_id, "construction_throws") {
            return Err(laravel::Error::msg("Construction unavailable."));
        }

        Ok(Self(Controlled::from(inputs, context)?))
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        match self.0.mode.as_str() {
            "fail" => Ok(Some(Decision::fail().reason("A useful failure reason."))),
            "stop" => Ok(Some(Decision::stop().reason("A useful stop reason."))),
            "handler-crash" | "classified" => Err(laravel::Error::msg("Technical exception.")),
            "redacted" => Err(laravel::Error::msg("Private words a person wrote.")),
            _ => Ok(self.0.precheck()),
        }
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        self.0.act(context)
    }

    async fn verify(&mut self, _context: &Context, _result: &Value) -> laravel::Result<bool> {
        Ok(self.0.mode != "verify")
    }

    async fn on_exception(&mut self, _error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        match self.0.mode.as_str() {
            "handler-crash" => Err(laravel::Error::msg("Handler crashed.")),
            // Keeps private text out of the step record, as a redacting consumer does.
            "redacted" if context.can_retry().await? => {
                Ok(Decision::retry().reason("RuntimeException (details withheld)"))
            }
            "redacted" => Ok(Decision::fail().reason("RuntimeException (details withheld)")),
            "classified" => Ok(Decision::fail().reason("Readable explanation.")),
            _ => Ok(Decision::retry()),
        }
    }

    async fn on_failure(&mut self, context: &Context, failure: &Failure) -> laravel::Result<()> {
        probe::bump(context.workflow_id, "hook");
        if probe::on(context.workflow_id, "hook_throws") {
            return Err(laravel::Error::msg("Temporary hook error."));
        }
        if probe::on(context.workflow_id, "hook_panics") {
            panic!("Hook panicked.");
        }
        if probe::on(context.workflow_id, "hook_db_error") {
            // A savepoint keeps the refused write from ending the surrounding test transaction.
            db::transaction(async |_tx| {
                db::query!("INSERT INTO scarlett_control (id, cooldown) VALUES ('admission', false)")
                    .insert()
                    .await?;

                Ok(())
            })
            .await?;
        }

        record_failure(context, failure, self.0.name.clone(), false).await
    }

    async fn on_failure_without_instance(context: &Context, failure: &Failure) -> laravel::Result<()> {
        let name = failure.literal_input("name")?.as_str().unwrap_or_default().to_owned();

        record_failure(context, failure, name, true).await
    }
}

/// Opts into failure hooks with a hook that does nothing.
pub struct InstanceFailure(Controlled);

#[async_trait]
impl Step for InstanceFailure {
    const NAME: &'static str = "instance-failure";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, context: &Context) -> laravel::Result<Self> {
        Ok(Self(Controlled::from(inputs, context)?))
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok(self.0.precheck())
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        self.0.act(context)
    }

    async fn verify(&mut self, _context: &Context, _result: &Value) -> laravel::Result<bool> {
        Ok(self.0.mode != "verify")
    }

    async fn on_failure(&mut self, _context: &Context, _failure: &Failure) -> laravel::Result<()> {
        Ok(())
    }
}

/// Defines only the hook that runs without an instance; the instance hook delegates to it.
pub struct FallbackOnlyFailure;

#[async_trait]
impl Step for FallbackOnlyFailure {
    const NAME: &'static str = "fallback-only-failure";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        inputs.get::<String>("label")?;

        Ok(Self)
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok(Some(Decision::fail().reason("Fallback delegation.")))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::none())
    }

    async fn on_failure(&mut self, context: &Context, failure: &Failure) -> laravel::Result<()> {
        Self::on_failure_without_instance(context, failure).await
    }

    async fn on_failure_without_instance(context: &Context, failure: &Failure) -> laravel::Result<()> {
        let label = failure.literal_input("label")?;
        let workflow_id = context.workflow_id;
        probe::log(workflow_id, "fallback", json!([label, failure.preparation_error]));

        context
            .while_current(move || {
                let metadata = json!({ "delegated": label });

                async move {
                    db::query!("UPDATE scarlett_workflows SET metadata = {metadata} WHERE id = {workflow_id}")
                        .update()
                        .await?;

                    Ok(())
                }
            })
            .await?;

        Ok(())
    }
}

/// Discovers one child per level until depth reaches zero. The handoff can come from `before`,
/// `handle` or `on_exception`, and each parent adopts its child's result.
pub struct RuntimeParent {
    depth: i64,
    entry: String,
    value: Value,
}

impl RuntimeParent {
    // Every level reuses the local name "backup": the engine must prefix each plan with its owner.
    fn plan(&self) -> ChildPlan {
        Outcome::children(vec![
            Node::of::<Self>("backup")
                .input("depth", self.depth - 1)
                .input("value", self.value.clone()),
        ])
        .result_from("backup")
    }
}

#[async_trait]
impl Step for RuntimeParent {
    const NAME: &'static str = "runtime-parent";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            depth: inputs.optional("depth")?.unwrap_or(1),
            entry: text(inputs, "entry", "handle")?,
            value: inputs.raw("value").cloned().unwrap_or_else(|| json!("backup result")),
        })
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok((self.depth > 0 && self.entry == "before").then(|| Decision::children(self.plan())))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::log(context.workflow_id, "runtime-actions", json!(self.depth));

        if self.entry == "exception" {
            return Err(laravel::Error::msg("Use backup"));
        }

        Ok(if self.depth > 0 {
            self.plan().into()
        } else {
            Outcome::Value(self.value.clone())
        })
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(Decision::children(self.plan()))
    }

    async fn verify(&mut self, context: &Context, result: &Value) -> laravel::Result<bool> {
        probe::log(context.workflow_id, "runtime-verified", json!([self.depth, result]));

        Ok(!probe::on(context.workflow_id, "verification_fails"))
    }
}

/// Controls precheck acceptance, exception classification and verification failure.
pub struct LifecycleEdge {
    mode: String,
    value: Value,
}

#[async_trait]
impl Step for LifecycleEdge {
    const NAME: &'static str = "lifecycle-edge";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            mode: text(inputs, "mode", "before-complete")?,
            value: inputs.raw("value").cloned().unwrap_or_else(|| json!("ok")),
        })
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok((self.mode == "before-complete").then(|| Decision::complete(self.value.clone())))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "edge-actions");

        if matches!(
            self.mode.as_str(),
            "exception-skip" | "exception-stop" | "exception-fail" | "exception-retry"
        ) {
            return Err(laravel::Error::msg("Action threw for exception decision."));
        }

        Ok(Outcome::Value(self.value.clone()))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(match self.mode.as_str() {
            "exception-skip" => Decision::skip(),
            "exception-stop" => Decision::stop().reason("Stopped by onException."),
            "exception-fail" => Decision::fail().reason("Failed by onException."),
            _ => Decision::retry(),
        })
    }

    async fn verify(&mut self, context: &Context, _result: &Value) -> laravel::Result<bool> {
        probe::bump(context.workflow_id, "edge-verifications");

        if self.mode == "verify-throw" {
            return Err(laravel::Error::msg("Verification exploded."));
        }

        Ok(true)
    }
}

struct FixedWait(u64);

#[async_trait]
impl Throttle for FixedWait {
    async fn delay(&self, context: &Context) -> laravel::Result<Option<u64>> {
        Ok((!probe::on(context.workflow_id, "unblocked")).then_some(self.0))
    }
}

/// Asks for the same wait through four paths: a throttle policy, a `before` decision, a
/// `Throttled` error, or an exception handler decision. The flag `unblocked` lets work through.
pub struct Throttling {
    source: String,
    seconds: u64,
}

#[async_trait]
impl Step for Throttling {
    const NAME: &'static str = "throttling";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            source: inputs.get("source")?,
            seconds: inputs.optional("seconds")?.unwrap_or(0),
        })
    }

    async fn throttle(&mut self, _context: &Context) -> laravel::Result<Option<Box<dyn Throttle>>> {
        Ok((self.source == "policy").then(|| Box::new(FixedWait(self.seconds)) as Box<dyn Throttle>))
    }

    async fn before(&mut self, context: &Context) -> laravel::Result<Option<Decision>> {
        let blocked = !probe::on(context.workflow_id, "unblocked");

        Ok((self.source == "precheck" && blocked).then(|| Decision::throttle(self.seconds)))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        let blocked = !probe::on(context.workflow_id, "unblocked");

        if blocked && self.source == "exception" {
            return Err(Throttled::new(self.seconds).into());
        }
        if blocked && self.source == "handler" {
            return Err(laravel::Error::msg("Provider requested a wait."));
        }

        probe::bump(context.workflow_id, "throttling-actions");

        Ok(Outcome::value("ready"))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(Decision::throttle(self.seconds))
    }
}

/// Draws on a real shared quota, then records its action calls. A failing action asks for a
/// five-second ordinary retry, so tests can tell quota waits from retries that spend the budget.
pub struct RateLimited {
    policy: String,
    account: String,
    fail: bool,
}

#[async_trait]
impl Step for RateLimited {
    const NAME: &'static str = "rate-limited";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            policy: inputs.get("policy")?,
            account: inputs.get("account")?,
            fail: inputs.optional("fail")?.unwrap_or(false),
        })
    }

    async fn throttle(&mut self, context: &Context) -> laravel::Result<Option<Box<dyn Throttle>>> {
        Ok(Some(Box::new(
            context.rate_limit(self.policy.clone(), self.account.clone())?,
        )))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::log(context.workflow_id, "rate-calls", json!(context.step_id.to_string()));

        if self.fail {
            return Err(laravel::Error::msg("API connection failed."));
        }

        Ok(Outcome::value(self.account.clone()))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(Decision::retry_after(5))
    }
}

/// Returns runtime child plans that admission accepts or rejects. The counters reveal whether a
/// rejected handoff replays the action or its exception handler.
pub struct InvalidChildPlan(String);

#[async_trait]
impl Step for InvalidChildPlan {
    const NAME: &'static str = "invalid-child-plan";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(text(inputs, "mode", "invalid")?))
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        Ok((self.0 == "throttle").then(|| Decision::throttle(5)))
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "plan-actions");

        // A rejection whose text reads like a database error must still settle as a rejection.
        let key = if self.0 == "deadlock-named" {
            "deadlock detected"
        } else {
            "same"
        };

        Ok(match self.0.as_str() {
            "valid" => Outcome::children(vec![ok("child")]).into(),
            _ => Outcome::children(vec![ok(key), ok(key)]).into(),
        })
    }

    async fn on_exception(&mut self, _error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        probe::bump(context.workflow_id, "plan-exceptions");

        Ok(Decision::retry())
    }
}

/// Fails its action, then answers the error with a child plan that admission rejects.
pub struct HandlerChildPlan;

#[async_trait]
impl Step for HandlerChildPlan {
    const NAME: &'static str = "handler-child-plan";
    const HANDLES_FAILURE: bool = true;

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        probe::bump(context.workflow_id, "plan-actions");

        Err(laravel::Error::msg("Action failed."))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, context: &Context) -> laravel::Result<Decision> {
        probe::bump(context.workflow_id, "plan-exceptions");

        Ok(Decision::children(Outcome::children(vec![ok("same"), ok("same")])))
    }

    async fn on_failure(&mut self, _context: &Context, _failure: &Failure) -> laravel::Result<()> {
        Ok(())
    }
}

pub fn options() -> ExecutionOptions {
    ExecutionOptions::new()
}

static UNIQUE: AtomicU64 = AtomicU64::new(0);
static RUN: OnceLock<String> = OnceLock::new();

/// A name no other test uses, for rows that are not tied to one workflow.
pub fn unique(prefix: &str) -> String {
    let run = RUN.get_or_init(|| laravel::str::uuid().to_string());

    format!("{prefix}-{run}-{}", UNIQUE.fetch_add(1, Ordering::SeqCst))
}

/// Records the statements the application sends while it is switched on.
pub struct QueryLog {
    recording: Arc<std::sync::atomic::AtomicBool>,
    statements: Arc<Mutex<Vec<String>>>,
}

impl QueryLog {
    pub fn install() -> Self {
        let log = Self {
            recording: Arc::default(),
            statements: Arc::default(),
        };
        let (recording, statements) = (Arc::clone(&log.recording), Arc::clone(&log.statements));

        db::listen(move |query| {
            if recording.load(Ordering::SeqCst) {
                statements.lock().unwrap().push(
                    query
                        .sql
                        .to_lowercase()
                        .replace(['"', '`'], "")
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" "),
                );
            }
        });

        log
    }

    pub fn start(&self) {
        self.statements.lock().unwrap().clear();
        self.recording.store(true, Ordering::SeqCst);
    }

    /// Stops recording and returns what was sent since `start`.
    pub fn stop(&self) -> Vec<String> {
        self.recording.store(false, Ordering::SeqCst);

        std::mem::take(&mut *self.statements.lock().unwrap())
    }
}
