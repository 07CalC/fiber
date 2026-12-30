use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{
    Deserialize, Deserializer,
    de::{self, DeserializeOwned},
};

use crate::{
    Dev, Permissions, Runtime, Trigger, WorkflowManifest, default_queue_concurrency, validate_env,
    validate_id, validate_workflow,
};

pub(super) enum Document {
    Workflow(WorkflowManifest),
    Namespace(Namespace),
}

#[derive(Deserialize)]
struct Header {
    schema_version: u32,
    #[serde(default)]
    kind: Kind,
    trigger: Option<TriggerHeader>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    #[default]
    Workflow,
    Namespace,
}

#[derive(Deserialize)]
struct TriggerHeader {
    #[serde(rename = "type")]
    legacy_type: Option<toml::Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum Membership {
    Discover(PathBuf),
    Explicit(Vec<PathBuf>),
}

impl Default for Membership {
    fn default() -> Self {
        Self::Discover("workflows".into())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespaceFile {
    #[serde(rename = "schema_version")]
    _schema_version: u32,
    #[serde(rename = "kind")]
    _kind: Kind,
    id: String,
    name: Option<String>,
    description: Option<String>,
    #[serde(default)]
    workflows: Membership,
    disable_logs: Option<bool>,
    logging: Option<Logging>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    dev: Dev,
    #[serde(default)]
    defaults: Defaults,
}

pub(super) struct Namespace {
    pub id: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub members: Membership,
    pub disable_logs: bool,
    pub env: BTreeMap<String, String>,
    pub dev: Dev,
    pub runtime_defaults: Runtime,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Defaults {
    runtime: Runtime,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Logging {
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkflowFile<T> {
    #[serde(rename = "schema_version")]
    _schema_version: u32,
    #[serde(rename = "kind")]
    _kind: Option<Kind>,
    id: String,
    name: Option<String>,
    description: Option<String>,
    revision: Option<String>,
    component: PathBuf,
    trigger: T,
    disable_logs: Option<bool>,
    logging: Option<Logging>,
    permissions: Option<Permissions>,
    resources: Option<Resources>,
    sqlite: Option<LegacySqlite>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    dev: Dev,
    #[serde(default)]
    runtime: Runtime,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacySqlite {
    migrations: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sqlite {
    migrations: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Resources {
    sqlite: Option<Sqlite>,
    kv: bool,
    queue: bool,
    events: bool,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum LegacyTrigger {
    Http {
        path: String,
    },
    Cron {
        expression: String,
    },
    Queue {
        key: String,
        #[serde(default = "default_queue_concurrency")]
        concurrency: usize,
    },
    Event {
        name: String,
    },
}

impl From<LegacyTrigger> for Trigger {
    fn from(trigger: LegacyTrigger) -> Self {
        match trigger {
            LegacyTrigger::Http { path } => Self::Http { path },
            LegacyTrigger::Cron { expression } => Self::Cron { expression },
            LegacyTrigger::Queue { key, concurrency } => Self::Queue { key, concurrency },
            LegacyTrigger::Event { name } => Self::Event { name },
        }
    }
}

pub(super) fn read_document(path: &Path) -> Result<Document> {
    let content =
        fs::read_to_string(path).with_context(|| format!("Could not read '{}'", path.display()))?;
    parse_document(path, &content).with_context(|| format!("Invalid manifest '{}'", path.display()))
}

fn parse_document(path: &Path, content: &str) -> Result<Document> {
    let header: Header = toml::from_str(content)?;
    ensure!(
        header.schema_version == 1,
        "Unsupported schema_version {}; expected 1",
        header.schema_version
    );
    match header.kind {
        Kind::Namespace => {
            let file: NamespaceFile = toml::from_str(content)?;
            validate_id(&file.id, "Namespace")?;
            ensure!(
                file.name
                    .as_ref()
                    .is_none_or(|name| !name.trim().is_empty()),
                "Namespace name cannot be blank"
            );
            validate_env(&file.env, "env")?;
            validate_env(&file.dev.env, "dev.env")?;
            Ok(Document::Namespace(Namespace {
                id: file.id,
                name: file.name,
                description: file.description,
                members: file.workflows,
                disable_logs: disable_logs(file.disable_logs, file.logging)?,
                env: file.env,
                dev: file.dev,
                runtime_defaults: file.defaults.runtime,
            }))
        }
        Kind::Workflow
            if header
                .trigger
                .is_some_and(|trigger| trigger.legacy_type.is_some()) =>
        {
            decode_workflow::<LegacyTrigger>(path, content)
        }
        Kind::Workflow => decode_workflow::<Trigger>(path, content),
    }
}

fn decode_workflow<T: DeserializeOwned + Into<Trigger>>(
    path: &Path,
    content: &str,
) -> Result<Document> {
    let file: WorkflowFile<T> = toml::from_str(content)?;
    let (permissions, migrations) = if let Some(resources) = file.resources {
        ensure!(
            file.permissions.is_none() && file.sqlite.is_none(),
            "[resources] cannot be combined with [permissions] or [sqlite]"
        );
        let permissions = Permissions {
            sqlite: resources.sqlite.is_some(),
            kv: resources.kv,
            queue: resources.queue,
            events: resources.events,
        };
        (
            permissions,
            resources.sqlite.and_then(|sqlite| sqlite.migrations),
        )
    } else {
        (
            file.permissions.unwrap_or_default(),
            file.sqlite.map(|sqlite| sqlite.migrations),
        )
    };
    let workflow = WorkflowManifest {
        path: path.into(),
        id: file.id,
        name: file.name,
        description: file.description,
        revision: file.revision,
        component: file.component,
        trigger: file.trigger.into(),
        disable_logs: disable_logs(file.disable_logs, file.logging)?,
        permissions,
        env: file.env,
        dev: file.dev,
        runtime: file.runtime,
        migrations,
    };
    validate_workflow(&workflow)?;
    Ok(Document::Workflow(workflow))
}

fn disable_logs(disabled: Option<bool>, logging: Option<Logging>) -> Result<bool> {
    ensure!(
        disabled.is_none() || logging.is_none(),
        "disable_logs cannot be combined with [logging]"
    );
    Ok(logging.map_or_else(|| disabled.unwrap_or(false), |logging| !logging.enabled))
}

pub(super) fn memory<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<usize>, D::Error> {
    let text = String::deserialize(deserializer)?;
    quantity(
        &text,
        &[
            ("B", 1),
            ("KiB", 1024),
            ("MiB", 1024 * 1024),
            ("GiB", 1024 * 1024 * 1024),
        ],
    )
    .and_then(|bytes| usize::try_from(bytes).ok())
    .map(Some)
    .ok_or_else(|| de::Error::custom("memory must be a positive size, such as \"64 MiB\""))
}

pub(super) fn timeout<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    let text = String::deserialize(deserializer)?;
    quantity(&text, &[("ms", 1), ("s", 1000), ("m", 60_000)])
        .map(Some)
        .ok_or_else(|| de::Error::custom("timeout must be a positive duration, such as \"3s\""))
}

fn quantity(text: &str, units: &[(&str, u64)]) -> Option<u64> {
    let text = text.trim();
    let split = text.find(|character: char| !character.is_ascii_digit())?;
    let amount = text[..split].parse::<u64>().ok()?;
    let unit = text[split..].trim();
    let (_, multiplier) = units.iter().find(|(name, _)| *name == unit)?;
    amount.checked_mul(*multiplier).filter(|value| *value > 0)
}
