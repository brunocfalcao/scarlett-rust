use std::collections::{BTreeMap, HashMap, HashSet};

use laravel::time::Timestamp;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::Scarlett;
use crate::config::ExecutionOptions;
use crate::error::{invalid, storable};
use crate::step::Step;

pub const MAX_KEY_LENGTH: usize = 255;

/// A value handed to a step: a literal, or the result of an earlier step.
#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    Literal(Value),
    FromResult(String),
}

impl Input {
    pub fn from_result(step: impl Into<String>) -> Self {
        Self::FromResult(step.into())
    }
}

impl<T: Into<Value>> From<T> for Input {
    fn from(value: T) -> Self {
        Self::Literal(value.into())
    }
}

/// One step of a workflow definition.
#[derive(Debug, Clone, PartialEq)]
pub struct Node {
    pub key: String,
    pub step: String,
    pub stage: i64,
    pub inputs: BTreeMap<String, Input>,
    pub parent: Option<String>,
    pub rescues: Option<String>,
    pub priority: Option<i64>,
    pub queue: Option<String>,
    pub connection: Option<String>,
    pub not_before: Option<Timestamp>,
    pub execution: Option<ExecutionOptions>,
    pub title: Option<String>,
    pub description: Option<String>,
    pub canonical: Option<String>,
}

impl Node {
    /// A node that runs the registered step type named `step`.
    pub fn new(key: impl Into<String>, step: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            step: step.into(),
            stage: 0,
            inputs: BTreeMap::new(),
            parent: None,
            rescues: None,
            priority: None,
            queue: None,
            connection: None,
            not_before: None,
            execution: None,
            title: None,
            description: None,
            canonical: None,
        }
    }

    pub fn of<S: Step>(key: impl Into<String>) -> Self {
        Self::new(key, S::NAME)
    }

    pub fn stage(mut self, stage: i64) -> Self {
        self.stage = stage;
        self
    }

    pub fn input(mut self, name: impl Into<String>, value: impl Into<Input>) -> Self {
        self.inputs.insert(name.into(), value.into());
        self
    }

    pub fn input_from(mut self, name: impl Into<String>, step: impl Into<String>) -> Self {
        self.inputs.insert(name.into(), Input::FromResult(step.into()));
        self
    }

    pub fn parent(mut self, key: impl Into<String>) -> Self {
        self.parent = Some(key.into());
        self
    }

    pub fn rescues(mut self, key: impl Into<String>) -> Self {
        self.rescues = Some(key.into());
        self
    }

    pub fn priority(mut self, priority: i64) -> Self {
        self.priority = Some(priority);
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn connection(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    pub fn not_before(mut self, at: Timestamp) -> Self {
        self.not_before = Some(crate::clock::truncate(at));
        self
    }

    pub fn execution(mut self, options: ExecutionOptions) -> Self {
        self.execution = Some(options);
        self
    }

    pub fn title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn canonical(mut self, canonical: impl Into<String>) -> Self {
        self.canonical = Some(canonical.into());
        self
    }
}

/// A workflow to admit: its nodes, and optionally the thing it works on.
#[derive(Debug, Clone, PartialEq)]
pub struct Workflow {
    pub nodes: Vec<Node>,
    pub subject_type: Option<String>,
    pub subject_id: Option<String>,
    pub metadata: Value,
    pub title: Option<String>,
    pub description: Option<String>,
    pub canonical: Option<String>,
}

impl Workflow {
    pub fn new(nodes: impl Into<Vec<Node>>) -> Self {
        Self {
            nodes: nodes.into(),
            subject_type: None,
            subject_id: None,
            metadata: json!({}),
            title: None,
            description: None,
            canonical: None,
        }
    }

    pub fn for_subject(mut self, subject_type: impl Into<String>, subject_id: impl Into<String>) -> Self {
        self.subject_type = Some(subject_type.into());
        self.subject_id = Some(subject_id.into());
        self
    }

    pub fn metadata(mut self, metadata: Value) -> Self {
        self.metadata = metadata;
        self
    }

    pub fn title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn canonical(mut self, canonical: impl Into<String>) -> Self {
        self.canonical = Some(canonical.into());
        self
    }

    pub fn validate(&self, scarlett: &Scarlett) -> laravel::Result<()> {
        if self.nodes.is_empty() {
            return Err(invalid("A workflow needs at least one step."));
        }

        self.validate_subject()?;

        if !self.metadata.is_object() && !self.metadata.is_array() {
            return Err(invalid("Workflow metadata accepts JSON values only."));
        }
        storable(&self.metadata, "Workflow metadata")?;

        let mut indexed: HashMap<&str, &Node> = HashMap::new();
        for node in &self.nodes {
            self.validate_node(scarlett, node, &indexed)?;
            indexed.insert(&node.key, node);
        }

        self.validate_ancestry(&indexed)
    }

    fn validate_subject(&self) -> laravel::Result<()> {
        if self.subject_type.is_none() != self.subject_id.is_none() {
            return Err(invalid("A workflow subject requires both its type and its identifier."));
        }

        bounded(self.subject_type.as_deref(), "subject type", 255)?;
        bounded(self.subject_id.as_deref(), "subject identifier", 255)?;

        if [&self.subject_type, &self.subject_id]
            .into_iter()
            .flatten()
            .any(String::is_empty)
        {
            return Err(invalid("Workflow subject values must not be empty."));
        }

        Ok(())
    }

    fn validate_node(&self, scarlett: &Scarlett, node: &Node, indexed: &HashMap<&str, &Node>) -> laravel::Result<()> {
        if node.key.is_empty() {
            return Err(invalid("Each step needs a non-empty identity."));
        }

        bounded(Some(&node.key), "step identity", MAX_KEY_LENGTH)?;
        bounded(Some(&node.step), "step class", 255)?;
        bounded(node.parent.as_deref(), "parent identity", MAX_KEY_LENGTH)?;
        bounded(node.rescues.as_deref(), "rescue identity", MAX_KEY_LENGTH)?;
        bounded(node.queue.as_deref(), "queue", 255)?;
        bounded(node.connection.as_deref(), "connection", 255)?;

        for (field, routing) in [("queue", &node.queue), ("connection", &node.connection)] {
            if routing.as_deref() == Some("") {
                return Err(invalid(format!("{field} must not be empty.")));
            }
        }

        if indexed.contains_key(node.key.as_str()) {
            return Err(invalid(format!("Duplicate step identity: {}", node.key)));
        }

        let Some(step) = scarlett.step_type(&node.step) else {
            return Err(invalid(format!("{} must be a registered Scarlett step.", node.step)));
        };

        if node.parent.is_some() && node.rescues.is_some() {
            return Err(invalid("A recovery root cannot also have a parent."));
        }

        node.execution
            .clone()
            .unwrap_or_else(step.options)
            .snapshot(scarlett.config())?;

        for (name, input) in &node.inputs {
            if let Input::Literal(value) = input {
                storable(value, &format!("Input {name} of {}", node.key))?;
            }
        }

        let Some(parameters) = (step.parameters)() else {
            return Ok(());
        };

        for parameter in &parameters {
            if parameter.required && !node.inputs.contains_key(parameter.name) {
                return Err(invalid(format!("Missing input {} for {}.", parameter.name, node.key)));
            }
        }

        for name in node.inputs.keys() {
            if !parameters.iter().any(|parameter| parameter.name == name) {
                return Err(invalid(format!("Unknown input {name} for {}.", node.key)));
            }
        }

        Ok(())
    }

    fn validate_ancestry(&self, indexed: &HashMap<&str, &Node>) -> laravel::Result<()> {
        let mut verified: HashSet<&str> = HashSet::new();

        for node in &self.nodes {
            let mut seen: HashSet<&str> = HashSet::from([node.key.as_str()]);
            let mut ancestor = node.parent.as_deref().or(node.rescues.as_deref());

            while let Some(key) = ancestor {
                if verified.contains(key) {
                    break;
                }
                if seen.contains(key) {
                    return Err(invalid("Cycle in workflow ancestry."));
                }
                let Some(found) = indexed.get(key) else {
                    return Err(invalid(format!("Unknown ancestor: {key}")));
                };

                seen.insert(key);
                ancestor = found.parent.as_deref().or(found.rescues.as_deref());
            }

            verified.extend(seen);
        }

        Ok(())
    }

    /// The keys a node waits on: every node beside it (same parent, same rescue owner) in an earlier
    /// stage.
    pub fn dependencies(&self, node: &Node) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|other| other.parent == node.parent && other.rescues == node.rescues && other.stage < node.stage)
            .map(|other| other.key.clone())
            .collect()
    }
}

fn bounded(value: Option<&str>, field: &str, maximum: usize) -> laravel::Result<()> {
    match value {
        Some(value) if value.chars().count() > maximum => {
            Err(invalid(format!("{field} exceeds the storage length limit.")))
        }
        _ => Ok(()),
    }
}

/// The thing a workflow works on, such as one conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subject {
    pub subject_type: String,
    pub subject_id: String,
}

impl Subject {
    pub fn new(subject_type: impl Into<String>, subject_id: impl Into<String>) -> laravel::Result<Self> {
        let subject = Self {
            subject_type: subject_type.into(),
            subject_id: subject_id.into(),
        };

        if subject.subject_type.is_empty() || subject.subject_id.is_empty() {
            return Err(invalid("A subject requires non-empty UTF-8 identities."));
        }

        Ok(subject)
    }

    pub fn matches(&self, subject_type: Option<&str>, subject_id: Option<&str>) -> bool {
        subject_type == Some(self.subject_type.as_str()) && subject_id == Some(self.subject_id.as_str())
    }
}

/// A named place on a subject that holds at most one current workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubjectSlot {
    pub subject_type: String,
    pub subject_id: String,
    pub name: String,
}

impl SubjectSlot {
    pub fn new(
        subject_type: impl Into<String>,
        subject_id: impl Into<String>,
        name: impl Into<String>,
    ) -> laravel::Result<Self> {
        let slot = Self {
            subject_type: subject_type.into(),
            subject_id: subject_id.into(),
            name: name.into(),
        };

        if slot.subject_type.is_empty() || slot.subject_id.is_empty() || slot.name.is_empty() {
            return Err(invalid("A subject slot requires non-empty UTF-8 identities."));
        }

        Ok(slot)
    }

    pub fn id(&self) -> String {
        hashed(&json!([self.subject_type, self.subject_id, self.name]))
    }
}

pub(crate) fn hashed(value: &Value) -> String {
    let digest = Sha256::digest(value.to_string().as_bytes());

    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}
