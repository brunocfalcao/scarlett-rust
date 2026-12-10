//! Steps the host tests run in real queue workers. A worker is another process, so each step
//! reports what it did by appending lines to a log file named in its inputs.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use scarlett::{
    Context, Decision, Failure, Inputs, Node, Outcome, Step, SubjectSlot, Throttled, Workflow, async_trait,
};
use serde_json::{Value, json};

pub fn log_line(path: &str, line: &str) -> laravel::Result<()> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(format!("{line}\n").as_bytes())?;

    Ok(())
}

pub fn log_lines(path: &str) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

pub struct FailingExample;

#[async_trait]
impl Step for FailingExample {
    const NAME: &'static str = "failing-example";

    fn build(_inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self)
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Err(laravel::Error::msg("Synthetic failure."))
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        Ok(Decision::fail())
    }
}

/// One step for every decision a dispatcher must honour: its mode picks the path.
pub struct Parity {
    name: String,
    mode: String,
    value: Value,
    log_path: Option<String>,
}

impl Parity {
    fn log(&self, phase: &str) -> laravel::Result<()> {
        match &self.log_path {
            Some(path) => log_line(path, &format!("{phase}:{}:{}", self.name, self.mode)),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl Step for Parity {
    const NAME: &'static str = "parity";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            name: inputs.get("name")?,
            mode: inputs.optional("mode")?.unwrap_or_else(|| "value".to_owned()),
            value: inputs.optional("value")?.unwrap_or(Value::Null),
            log_path: inputs.optional("logPath")?,
        })
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        self.log("before")?;

        Ok(match self.mode.as_str() {
            "before-skip" => Some(Decision::skip()),
            "before-stop" => Some(Decision::stop()),
            "before-fail" => Some(Decision::fail().reason("Expected terminal failure.")),
            _ => None,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        self.log("handle")?;

        match self.mode.as_str() {
            "throw-resolve" => Err(laravel::Error::msg(format!("Transient resolve in {}", self.name))),
            "spawn-child" => Ok(Outcome::children(vec![
                Node::of::<Self>("expanded")
                    .input("name", "expanded")
                    .input("mode", "value")
                    .input("value", self.value.clone())
                    .input("logPath", json!(self.log_path)),
            ])
            .result_from("expanded")
            .into()),
            _ => Ok(Outcome::Value(self.value.clone())),
        }
    }

    async fn on_exception(&mut self, _error: &laravel::Error, _context: &Context) -> laravel::Result<Decision> {
        self.log("onException")?;

        Ok(if self.mode == "throw-resolve" {
            Decision::complete(self.value.clone())
        } else {
            Decision::retry()
        })
    }

    async fn on_failure(&mut self, _context: &Context, _failure: &Failure) -> laravel::Result<()> {
        self.log("failure")
    }
}

pub struct ParityJoin {
    zero: i64,
    flag: bool,
    empty_string: String,
    empty_array: Vec<Value>,
}

#[async_trait]
impl Step for ParityJoin {
    const NAME: &'static str = "parity-join";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            zero: inputs.get("zero")?,
            flag: inputs.get("flag")?,
            empty_string: inputs.get("emptyString")?,
            empty_array: inputs.get("emptyArray")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::value(json!({
            "zero": self.zero,
            "flag": self.flag,
            "emptyString": self.empty_string,
            "emptyArray": self.empty_array,
        })))
    }
}

pub struct SimpleValue(Value);

#[async_trait]
impl Step for SimpleValue {
    const NAME: &'static str = "simple-value";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self(inputs.optional("value")?.unwrap_or(Value::Null)))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        Ok(Outcome::Value(self.0.clone()))
    }
}

pub struct RuntimeParent {
    log_path: String,
}

#[async_trait]
impl Step for RuntimeParent {
    const NAME: &'static str = "runtime-parent-e2e";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            log_path: inputs.get("logPath")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        log_line(&self.log_path, "parent-handle")?;

        Ok(Outcome::children(vec![
            Node::of::<RuntimeChild>("first")
                .input("label", "alpha")
                .input("logPath", self.log_path.clone()),
            Node::of::<RuntimeChild>("second")
                .stage(1)
                .input("label", "beta")
                .input_from("previous", "first")
                .input("logPath", self.log_path.clone()),
        ])
        .result_from("second")
        .into())
    }

    async fn verify(&mut self, _context: &Context, result: &Value) -> laravel::Result<bool> {
        log_line(&self.log_path, &format!("parent-verify:{result}"))?;

        Ok(result.as_str().is_some_and(|result| result.contains("beta:alpha")))
    }
}

pub struct RuntimeChild {
    label: String,
    log_path: String,
    previous: Option<String>,
}

#[async_trait]
impl Step for RuntimeChild {
    const NAME: &'static str = "runtime-child-e2e";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            label: inputs.get("label")?,
            log_path: inputs.get("logPath")?,
            previous: inputs.optional("previous")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        let value = match &self.previous {
            Some(previous) => format!("{}:{previous}", self.label),
            None => self.label.clone(),
        };
        log_line(&self.log_path, &format!("child:{value}"))?;

        Ok(Outcome::value(value))
    }
}

pub struct Cascade {
    name: String,
    mode: String,
    log_path: String,
}

#[async_trait]
impl Step for Cascade {
    const NAME: &'static str = "cascade-e2e";
    const HANDLES_FAILURE: bool = true;

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            name: inputs.get("name")?,
            mode: inputs.get("mode")?,
            log_path: inputs.get("logPath")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        log_line(&self.log_path, &format!("handle:{}", self.name))?;
        if self.mode == "fail" {
            return Err(laravel::Error::msg(format!("boom:{}", self.name)));
        }

        Ok(Outcome::value(format!("done:{}", self.name)))
    }

    async fn on_failure(&mut self, _context: &Context, failure: &Failure) -> laravel::Result<()> {
        log_line(&self.log_path, &format!("onFailure:{}:{}", self.name, failure.cause))
    }
}

/// Asks to run later on its first pass, from `before` or by a throttled action.
pub struct ThrottledStep {
    mode: String,
    log_path: String,
    delay_seconds: u64,
}

#[async_trait]
impl Step for ThrottledStep {
    const NAME: &'static str = "throttled-e2e";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            mode: inputs.get("mode")?,
            log_path: inputs.get("logPath")?,
            delay_seconds: inputs.optional("delaySeconds")?.unwrap_or(0),
        })
    }

    async fn before(&mut self, _context: &Context) -> laravel::Result<Option<Decision>> {
        if self.mode != "before-throttle" {
            return Ok(None);
        }
        let seen = log_lines(&self.log_path).iter().any(|line| line == "before");
        log_line(&self.log_path, "before")?;

        Ok((!seen).then(|| Decision::throttle(self.delay_seconds)))
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        let seen = log_lines(&self.log_path).iter().any(|line| line == "handle");
        log_line(&self.log_path, "handle")?;
        if self.mode == "exception-throttled" && !seen {
            return Err(Throttled::new(self.delay_seconds).into());
        }

        Ok(Outcome::value("throttled-ok"))
    }
}

/// Fails its first action and its first verification, so a correct engine logs two of each.
pub struct RetryAndVerify {
    log_path: String,
}

#[async_trait]
impl Step for RetryAndVerify {
    const NAME: &'static str = "retry-and-verify-e2e";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            log_path: inputs.get("logPath")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        let first = log_lines(&self.log_path).is_empty();
        log_line(&self.log_path, "action")?;
        if first {
            return Err(laravel::Error::msg("Transient action failure."));
        }

        Ok(Outcome::value("action-done"))
    }

    async fn verify(&mut self, _context: &Context, result: &Value) -> laravel::Result<bool> {
        let verified_before = log_lines(&self.log_path).iter().any(|line| line == "verify");
        log_line(&self.log_path, "verify")?;

        Ok(verified_before && result == &json!("action-done"))
    }
}

/// Waits inside a file barrier until the test releases the wave, then replaces a shared slot.
pub struct Concurrent {
    barrier: String,
    wave: i64,
}

#[async_trait]
impl Step for Concurrent {
    const NAME: &'static str = "concurrent-e2e";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            barrier: inputs.get("barrier")?,
            wave: inputs.get("wave")?,
        })
    }

    async fn handle(&mut self, context: &Context) -> laravel::Result<Outcome> {
        let pid = std::process::id();
        fs::write(
            format!("{}/{}-{pid}-{}", self.barrier, self.wave, context.step_id),
            "entered",
        )?;

        let release = format!("{}/release-{}", self.barrier, self.wave);
        let deadline = Instant::now() + Duration::from_secs(15);
        while !Path::new(&release).is_file() {
            if Instant::now() >= deadline {
                return Err(laravel::Error::msg("Concurrent worker barrier was not released."));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let name = Path::new(&self.barrier)
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_owned();
        let slot = SubjectSlot::new("test-barrier", name, self.wave.to_string())?;
        let replacement = context
            .scarlett()
            .replace(slot, async move |_previous| {
                Ok(Some(Workflow::new(vec![
                    Node::of::<SimpleValue>("winner").input("value", pid),
                ])))
            })
            .await?
            .ok_or_else(|| laravel::Error::msg("The barrier slot was not replaced."))?;

        Ok(Outcome::value(
            json!({ "pid": pid, "replacement": replacement.id.to_string() }),
        ))
    }
}

/// Counts the queue workers of its own stress run while the root still holds back its children.
pub struct ObservedStress {
    value: String,
}

#[async_trait]
impl Step for ObservedStress {
    const NAME: &'static str = "observed-stress";

    fn build(inputs: &Inputs, _context: &Context) -> laravel::Result<Self> {
        Ok(Self {
            value: inputs.get("value")?,
        })
    }

    async fn handle(&mut self, _context: &Context) -> laravel::Result<Outcome> {
        tokio::time::sleep(Duration::from_millis(1800)).await;

        let queue = std::env::var("SCARLETT_QUEUE").unwrap_or_default();
        let own_queue = format!("--queue={queue}");
        let workers = count_sibling_workers(&own_queue)?;
        fs::write(
            std::env::temp_dir().join(format!("scarlett-worker-observation-{queue}")),
            workers.to_string(),
        )?;

        Ok(Outcome::value(self.value.clone()))
    }
}

fn count_sibling_workers(own_queue: &str) -> laravel::Result<usize> {
    #[cfg(unix)]
    {
        let parent = std::env::var("SCARLETT_STRESS_PARENT_PID")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or_else(std::os::unix::process::parent_id);
        let listing = std::process::Command::new("ps")
            .args(["-axo", "ppid=,command="])
            .output()?;
        let count = String::from_utf8_lossy(&listing.stdout)
            .lines()
            .filter_map(|line| line.trim().split_once(char::is_whitespace))
            .filter(|(ppid, command)| {
                ppid.parse() == Ok(parent) && command.contains("queue:work database") && command.contains(own_queue)
            })
            .count();

        Ok(count)
    }

    #[cfg(windows)]
    {
        let parent = std::env::var("SCARLETT_STRESS_PARENT_PID")
            .ok()
            .and_then(|value| value.parse::<u32>().ok());
        let filter = match parent {
            Some(pid) => format!("ParentProcessId = {pid}"),
            None => "Name LIKE '%scarlett-host%'".to_owned(),
        };
        let script = format!(
            "(Get-CimInstance Win32_Process -Filter \"{filter}\" | Where-Object {{ $_.CommandLine -like '*queue:work database*' -and $_.CommandLine -like '*{own_queue}*' }} | Measure-Object).Count"
        );
        let listing = std::process::Command::new("powershell")
            .args(["-NoProfile", "-Command", &script])
            .output()?;
        let count = String::from_utf8_lossy(&listing.stdout)
            .trim()
            .parse::<usize>()
            .unwrap_or(0);

        Ok(count)
    }
}
