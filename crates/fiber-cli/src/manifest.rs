use std::{
    collections::HashMap,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use fiberd::MAX_QUEUE_CONCURRENCY;
use http::uri::PathAndQuery;
use serde::Deserialize;
use toml::{Table, Value};

pub(crate) const LOCAL_NAMESPACE: &str = "dev";

pub(crate) struct Project {
    pub(crate) namespace_id: String,
    pub(crate) namespace_name: String,
    pub(crate) disable_logs: bool,
    pub(crate) workflows: Vec<WorkflowManifest>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespaceManifest {
    schema_version: u32,
    id: String,
    name: Option<String>,
    workflows: PathBuf,
    #[serde(default)]
    disable_logs: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkflowManifest {
    schema_version: u32,
    #[serde(skip)]
    pub(crate) path: PathBuf,
    pub(crate) id: String,
    pub(crate) revision: String,
    pub(crate) component: PathBuf,
    pub(crate) trigger: Trigger,
    #[serde(default)]
    pub(crate) disable_logs: bool,
    #[serde(default)]
    pub(crate) permissions: Permissions,
    pub(crate) sqlite: Option<Sqlite>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Sqlite {
    pub(crate) migrations: PathBuf,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub(crate) enum Trigger {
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

fn default_queue_concurrency() -> usize {
    1
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Permissions {
    pub(crate) sqlite: bool,
    pub(crate) kv: bool,
    pub(crate) queue: bool,
    pub(crate) events: bool,
}

impl Permissions {
    pub(crate) fn label(&self) -> String {
        let enabled: Vec<_> = [
            ("sqlite", self.sqlite),
            ("kv", self.kv),
            ("queue", self.queue),
            ("events", self.events),
        ]
        .into_iter()
        .filter_map(|(name, enabled)| enabled.then_some(name))
        .collect();
        if enabled.is_empty() {
            "none".into()
        } else {
            enabled.join(", ")
        }
    }
}

impl Project {
    pub(crate) fn load(directory: &Path) -> Result<Self> {
        let directory = directory.canonicalize()?;
        let path = directory.join("fiber.toml");
        let (kind, table) = read_document(&path)?;
        match kind {
            Kind::Workflow => Ok(Self {
                namespace_id: LOCAL_NAMESPACE.into(),
                namespace_name: "Development".into(),
                disable_logs: false,
                workflows: vec![WorkflowManifest::load(path, table)?],
            }),
            Kind::Namespace => {
                let manifest = NamespaceManifest::load(&path, table)?;
                let workflows =
                    discover_workflows(&directory, &manifest.workflows).with_context(|| {
                        format!("Could not load workflows for '{}'", path.display())
                    })?;
                Ok(Self {
                    namespace_name: manifest.name.unwrap_or_else(|| manifest.id.clone()),
                    namespace_id: manifest.id,
                    disable_logs: manifest.disable_logs,
                    workflows,
                })
            }
        }
    }
}

enum Kind {
    Workflow,
    Namespace,
}

fn read_document(path: &Path) -> Result<(Kind, Table)> {
    let content =
        fs::read_to_string(path).with_context(|| format!("Could not read '{}'", path.display()))?;
    let mut table: Table = toml::from_str(&content)
        .with_context(|| format!("Could not parse '{}'", path.display()))?;
    let kind = match table.remove("kind") {
        None => Kind::Workflow,
        Some(Value::String(kind)) if kind == "workflow" => Kind::Workflow,
        Some(Value::String(kind)) if kind == "namespace" => Kind::Namespace,
        _ => bail!(
            "Invalid manifest '{}': kind must be 'namespace' or 'workflow'",
            path.display()
        ),
    };
    Ok((kind, table))
}

impl NamespaceManifest {
    fn load(path: &Path, table: Table) -> Result<Self> {
        let manifest: Self = decode(path, table)?;
        manifest
            .validate()
            .with_context(|| format!("Invalid manifest '{}'", path.display()))?;
        Ok(manifest)
    }

    fn validate(&self) -> Result<()> {
        validate_version(self.schema_version)?;
        validate_id(&self.id, "Namespace")?;
        ensure!(
            self.name
                .as_ref()
                .is_none_or(|name| !name.trim().is_empty()),
            "Namespace name cannot be blank"
        );
        ensure!(
            !self.workflows.as_os_str().is_empty() && self.workflows.is_relative(),
            "Workflows must be a directory path relative to fiber.toml"
        );
        Ok(())
    }
}

fn discover_workflows(directory: &Path, relative_path: &Path) -> Result<Vec<WorkflowManifest>> {
    let path = directory.join(relative_path);
    let workflows_dir = path
        .canonicalize()
        .with_context(|| format!("Could not resolve workflows directory '{}'", path.display()))?;
    ensure!(
        workflows_dir != directory && workflows_dir.starts_with(directory),
        "Workflows directory '{}' must be inside the namespace directory",
        path.display()
    );

    let mut paths = Vec::new();
    for entry in fs::read_dir(&workflows_dir).with_context(|| {
        format!(
            "Could not read workflows directory '{}'",
            workflows_dir.display()
        )
    })? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let path = entry.path().join("fiber.toml");
        match fs::symlink_metadata(&path) {
            Ok(_) => paths.push(path),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("Could not inspect '{}'", path.display()));
            }
        }
    }
    ensure!(
        !paths.is_empty(),
        "No workflow manifests found in '{}'",
        workflows_dir.display()
    );
    paths.sort();

    let workflows = paths
        .into_iter()
        .map(|path| {
            let (kind, table) = read_document(&path)?;
            ensure!(
                matches!(kind, Kind::Workflow),
                "Expected a workflow manifest in '{}'",
                path.display()
            );
            WorkflowManifest::load(path, table)
        })
        .collect::<Result<Vec<_>>>()?;
    validate_workflows(&workflows)?;
    Ok(workflows)
}

fn validate_workflows(workflows: &[WorkflowManifest]) -> Result<()> {
    let mut ids = HashMap::new();
    let mut routes = HashMap::new();
    let mut queue_keys = HashMap::new();
    for workflow in workflows {
        require_unique(&mut ids, "workflow ID", &workflow.id, &workflow.path)?;
        match &workflow.trigger {
            Trigger::Http { path } => {
                require_unique(&mut routes, "HTTP path", path, &workflow.path)?
            }
            Trigger::Queue { key, .. } => {
                require_unique(&mut queue_keys, "queue key", key, &workflow.path)?
            }
            Trigger::Cron { .. } | Trigger::Event { .. } => {}
        }
    }
    Ok(())
}

fn require_unique<'a>(
    entries: &mut HashMap<&'a str, &'a Path>,
    kind: &str,
    value: &'a str,
    path: &'a Path,
) -> Result<()> {
    if let Some(previous) = entries.insert(value, path) {
        bail!(
            "Duplicate {kind} '{value}' in '{}' and '{}'",
            previous.display(),
            path.display()
        );
    }
    Ok(())
}

fn decode<T: serde::de::DeserializeOwned>(path: &Path, table: Table) -> Result<T> {
    table
        .try_into()
        .with_context(|| format!("Invalid manifest '{}'", path.display()))
}

impl WorkflowManifest {
    fn load(path: PathBuf, table: Table) -> Result<Self> {
        let mut manifest: Self = decode(&path, table)?;
        manifest
            .validate()
            .with_context(|| format!("Invalid manifest '{}'", path.display()))?;
        let component = path.with_file_name(&manifest.component);
        manifest.component = component.canonicalize().with_context(|| {
            format!(
                "Could not find component '{}'; build it first",
                component.display()
            )
        })?;
        ensure!(
            manifest.component.is_file(),
            "Component '{}' must be a file",
            manifest.component.display()
        );
        if let Some(sqlite) = &mut manifest.sqlite {
            let directory = path.with_file_name(&sqlite.migrations);
            sqlite.migrations = directory.canonicalize().with_context(|| {
                format!(
                    "Could not resolve SQLite migrations '{}'",
                    directory.display()
                )
            })?;
            ensure!(
                sqlite.migrations.is_dir(),
                "SQLite migrations '{}' must be a directory",
                directory.display()
            );
        }
        manifest.path = path;
        Ok(manifest)
    }

    fn validate(&self) -> Result<()> {
        validate_version(self.schema_version)?;
        validate_id(&self.id, "Workflow")?;
        ensure!(!self.revision.trim().is_empty(), "Revision is required");
        ensure!(
            !self.component.as_os_str().is_empty() && self.component.is_relative(),
            "Component must be a path relative to fiber.toml"
        );
        if let Some(sqlite) = &self.sqlite {
            ensure!(
                self.permissions.sqlite,
                "[sqlite] requires permissions.sqlite = true"
            );
            ensure!(
                !sqlite.migrations.as_os_str().is_empty() && sqlite.migrations.is_relative(),
                "SQLite migrations must be a directory path relative to fiber.toml"
            );
        }
        match &self.trigger {
            Trigger::Http { path } => ensure!(
                path.starts_with('/')
                    && path
                        .parse::<PathAndQuery>()
                        .is_ok_and(|uri| uri.path() == path),
                "HTTP trigger path must start with '/' and contain no query or fragment"
            ),
            Trigger::Cron { expression } => ensure!(
                !expression.trim().is_empty(),
                "Cron trigger expression is required"
            ),
            Trigger::Queue { key, concurrency } => {
                ensure!(
                    (1..=128).contains(&key.len()),
                    "Queue trigger key must be between 1 and 128 bytes"
                );
                ensure!(
                    (1..=MAX_QUEUE_CONCURRENCY).contains(concurrency),
                    "Queue trigger concurrency must be between 1 and {MAX_QUEUE_CONCURRENCY}"
                );
            }
            Trigger::Event { name } => ensure!(
                (1..=128).contains(&name.len()),
                "Event trigger name must be between 1 and 128 bytes"
            ),
        }
        Ok(())
    }
}

fn validate_version(version: u32) -> Result<()> {
    ensure!(
        version == 1,
        "Unsupported schema_version {version}; expected 1"
    );
    Ok(())
}

fn validate_id(id: &str, kind: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.bytes().all(|byte| byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'-' | b'_')),
        "{kind} id must contain only lowercase ASCII letters, digits, hyphens, and underscores"
    );
    Ok(())
}
