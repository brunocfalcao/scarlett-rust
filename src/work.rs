//! Background work that is one step: started as a workflow of its own, with the thing it works on
//! and the people it belongs to recorded on the workflow.

use laravel::db;
use laravel::time::Timestamp;
use serde_json::{Map, Value};

use crate::Scarlett;
use crate::config::ExecutionOptions;
use crate::definition::{MAX_KEY_LENGTH, Node, Workflow};
use crate::records::{StepRecord, WorkflowRecord};
use crate::step::{Context, Step};

/// The input that carries a step's arguments.
pub const ARGUMENTS: &str = "arguments";

/// A node whose step takes one `arguments` object.
pub fn node<S: Step>(key: impl Into<String>, arguments: impl Into<Value>) -> Node {
    Node::of::<S>(key).input(ARGUMENTS, arguments.into())
}

/// A workflow of several nodes whose metadata names its owners: the values the first node's
/// arguments hold under `owner_keys`.
pub fn workflow(nodes: impl Into<Vec<Node>>, owner_keys: &[&str]) -> Workflow {
    let nodes = nodes.into();
    let metadata = owners(nodes.first(), owner_keys);

    Workflow::new(nodes).metadata(Value::Object(metadata))
}

fn owners(node: Option<&Node>, owner_keys: &[&str]) -> Map<String, Value> {
    let Some(crate::definition::Input::Literal(Value::Object(arguments))) =
        node.and_then(|node| node.inputs.get(ARGUMENTS))
    else {
        return Map::new();
    };

    owner_keys
        .iter()
        .filter_map(|key| arguments.get(*key).map(|value| ((*key).to_owned(), value.clone())))
        .filter(|(_, value)| {
            !value.is_null() && value.as_str() != Some("") && value.as_array().is_none_or(|list| !list.is_empty())
        })
        .collect()
}

/// One step, started as a workflow of its own.
#[derive(Debug, Clone, PartialEq)]
pub struct Work {
    node: Node,
    subject: Option<(String, String)>,
    metadata: Map<String, Value>,
    owner_keys: Vec<String>,
    title: Option<String>,
    description: Option<String>,
}

impl Work {
    pub fn of<S: Step>(key: impl Into<String>) -> Self {
        Self::from_node(Node::of::<S>(key))
    }

    pub fn from_node(node: Node) -> Self {
        Self {
            node,
            subject: None,
            metadata: Map::new(),
            owner_keys: Vec::new(),
            title: None,
            description: None,
        }
    }

    /// The step's arguments, as one object under the `arguments` input.
    pub fn arguments(mut self, arguments: impl Into<Value>) -> Self {
        self.node = self.node.input(ARGUMENTS, arguments.into());
        self
    }

    pub fn input(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.node = self.node.input(name, value.into());
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.node = self.node.queue(queue);
        self
    }

    pub fn connection(mut self, connection: impl Into<String>) -> Self {
        self.node = self.node.connection(connection);
        self
    }

    pub fn priority(mut self, priority: i64) -> Self {
        self.node = self.node.priority(priority);
        self
    }

    pub fn not_before(mut self, at: Timestamp) -> Self {
        self.node = self.node.not_before(at);
        self
    }

    pub fn execution(mut self, options: ExecutionOptions) -> Self {
        self.node = self.node.execution(options);
        self
    }

    /// What the work is about, such as one conversation.
    pub fn for_subject(mut self, subject_type: impl Into<String>, subject_id: impl Into<String>) -> Self {
        self.subject = Some((subject_type.into(), subject_id.into()));
        self
    }

    /// One entry of the workflow's metadata. It wins over an owner copied from the arguments.
    pub fn metadata(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.metadata.insert(name.into(), value.into());
        self
    }

    /// Copy these arguments into the workflow's metadata, so the work can be found by its owner.
    /// Empty values are left out.
    pub fn owners(mut self, keys: &[&str]) -> Self {
        self.owner_keys = keys.iter().map(|key| (*key).to_owned()).collect();
        self
    }

    /// The name people see for this work. The step's own title keeps the first 255 characters.
    pub fn title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn workflow(self) -> Workflow {
        let owner_keys: Vec<&str> = self.owner_keys.iter().map(String::as_str).collect();
        let mut metadata = owners(Some(&self.node), &owner_keys);
        metadata.extend(self.metadata);

        let mut node = self.node;
        if let Some(title) = &self.title {
            node = node.title(title.chars().take(MAX_KEY_LENGTH).collect::<String>());
        }
        let mut workflow = Workflow::new(vec![node]).metadata(Value::Object(metadata));
        if let Some((subject_type, subject_id)) = self.subject {
            workflow = workflow.for_subject(subject_type, subject_id);
        }
        if let Some(title) = self.title {
            workflow = workflow.title(title);
        }
        if let Some(description) = self.description {
            workflow = workflow.description(description);
        }

        workflow
    }

    pub async fn start(self, scarlett: &Scarlett) -> laravel::Result<WorkflowRecord> {
        scarlett.start(self.workflow()).await
    }
}

/// The arguments a step was started with, or an empty object when it has none stored.
pub fn arguments(step: &StepRecord) -> Value {
    match step.inputs.get(ARGUMENTS) {
        Some(binding) if binding.get("kind").and_then(Value::as_str) == Some("literal") => {
            match binding.get("payload") {
                Some(Value::Object(arguments)) => Value::Object(arguments.clone()),
                _ => Value::Object(Map::new()),
            }
        }
        _ => Value::Object(Map::new()),
    }
}

/// The step's result, or nothing when it produced none.
pub fn result(step: &StepRecord) -> Option<Value> {
    step.has_result.then(|| step.result.clone().unwrap_or(Value::Null))
}

/// The step this one is a child of.
pub async fn parent_of(step: &StepRecord) -> laravel::Result<Option<StepRecord>> {
    match &step.parent_key {
        Some(parent_key) => StepRecord::by_key(step.workflow_id, parent_key).await,
        None => Ok(None),
    }
}

/// The results of the completed steps of type `S` that share this step's parent, oldest first.
pub async fn sibling_results<S: Step>(context: &Context) -> laravel::Result<Vec<Option<Value>>> {
    let Some(own) = StepRecord::find(context.step_id).await? else {
        return Err(crate::error::RecordNotFound("StepRecord").into());
    };
    let (workflow_id, class) = (own.workflow_id, S::NAME);
    let siblings: Vec<StepRecord> = match &own.parent_key {
        Some(parent_key) => {
            db::query!(
                "SELECT * FROM scarlett_steps
                 WHERE workflow_id = {workflow_id} AND class = {class} AND state = 'completed' AND parent_key = {parent_key}
                 ORDER BY created_at, id"
            )
            .select_as()
            .await?
        }
        None => {
            db::query!(
                "SELECT * FROM scarlett_steps
                 WHERE workflow_id = {workflow_id} AND class = {class} AND state = 'completed' AND parent_key IS NULL
                 ORDER BY created_at, id"
            )
            .select_as()
            .await?
        }
    };

    Ok(siblings.iter().filter(|step| step.class == class).map(result).collect())
}
