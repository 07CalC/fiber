//! Read and resolve Fiber's workflow and namespace manifests.

mod format;

use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::ErrorKind,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use fiberd::{MAX_QUEUE_CONCURRENCY, WORKFLOW_MEMORY_LIMIT_BYTES, WorkflowTrigger};
use http::uri::PathAndQuery;
use serde::Deserialize;

use format::{Document, Membership, Namespace};

/// Namespace ID used when running a workflow on its own.
pub const LOCAL_NAMESPACE: &str = "dev";

/// Default address for local development.
pub const DEFAULT_DEV_ADDRESS: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::LOCALHOST,
    3000,
));

/// A standalone workflow or a namespace and its member workflows.
pub struct Project {
    /// Whether the root manifest declares a namespace.
    pub is_namespace: bool,
    /// Stable namespace ID.
    pub namespace_id: String,
    /// Namespace display name.
    pub namespace_name: String,
    /// Human-readable namespace description.
    pub description: Option<String>,
    /// Whether the namespace disables all workflow logging.
    pub disable_logs: bool,
    /// Plain namespace-wide environment entries.
    pub env: BTreeMap<String, String>,
    /// Local development configuration.
    pub dev: Dev,
    /// Defaults applied before individual workflow settings.
    pub runtime_defaults: Runtime,
    /// Workflows belonging to this project.
    pub workflows: Vec<WorkflowManifest>,
}

/// A validated workflow manifest, before artifact or deployment policy resolution.
pub struct WorkflowManifest {
    /// Absolute path to the manifest.
    pub path: PathBuf,
    /// Stable workflow ID.
    pub id: String,
    /// Human-readable workflow name.
    pub name: Option<String>,
    /// Human-readable workflow description.
    pub description: Option<String>,
    /// An explicit revision from a v1 manifest, if present.
    pub revision: Option<String>,
    /// Component path relative to the manifest, or absolute after resolution.
    pub component: PathBuf,
    /// The workflow's single trigger.
    pub trigger: Trigger,
    /// Whether the workflow disables logging.
    pub disable_logs: bool,
    /// Resources requested by the workflow.
    pub permissions: Permissions,
    /// Plain workflow environment entries.
    pub env: BTreeMap<String, String>,
    /// Local development configuration.
    pub dev: Dev,
    /// Workflow-specific runtime settings.
    pub runtime: Runtime,
    migrations: Option<PathBuf>,
}

/// Local-only listen address and environment overrides.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Dev {
    /// Listen address when this manifest is the local entry point.
    pub listen: Option<SocketAddr>,
    /// Plain environment overrides for local development.
    pub env: BTreeMap<String, String>,
}

/// Optional runtime settings from either a workflow or namespace defaults.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Runtime {
    /// Requested memory in bytes.
    #[serde(rename = "memory", deserialize_with = "format::memory")]
    pub memory_bytes: Option<usize>,
    /// Requested execution timeout in milliseconds.
    #[serde(rename = "timeout", deserialize_with = "format::timeout")]
    pub timeout_ms: Option<u64>,
}

/// A limit and the manifest scope that supplied it.
pub struct Setting<T> {
    /// The effective value after applying daemon limits.
    pub value: T,
    /// Scope supplying the requested value.
    pub source: &'static str,
    /// Whether a daemon limit lowered the request.
    pub capped: bool,
}

/// The effective memory and execution timeout for a workflow.
pub struct EffectiveRuntime {
    /// Effective memory limit, in bytes.
    pub memory: Setting<usize>,
    /// Effective invocation timeout, in milliseconds.
    pub timeout: Setting<u64>,
}

/// A plain environment value and the table that declared it.
pub struct EnvironmentEntry<'a> {
    /// Configured environment value.
    pub value: &'a str,
    /// Human-readable name of its configuration table.
    pub source: &'static str,
}

/// The handler that receives an invocation.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
pub enum Trigger {
    /// Exact HTTP path.
    Http {
        /// Path beginning with a slash.
        path: String,
    },
    /// UTC cron schedule.
    Cron {
        /// Five or six cron fields.
        expression: String,
    },
    /// Queue subscription.
    Queue {
        /// Key consumed by this workflow.
        key: String,
        /// Concurrent jobs allowed for this subscription.
        #[serde(default = "default_queue_concurrency")]
        concurrency: usize,
    },
    /// Event subscription.
    Event {
        /// Event name consumed by this workflow.
        name: String,
    },
}

impl Trigger {
    /// Convert the manifest trigger to its registry representation.
    pub fn kind(&self) -> WorkflowTrigger<'_> {
        match self {
            Self::Http { path } => WorkflowTrigger::Http(path),
            Self::Cron { expression } => WorkflowTrigger::Cron(expression),
            Self::Queue { key, .. } => WorkflowTrigger::Queue(key),
            Self::Event { name } => WorkflowTrigger::Event(name),
        }
    }
}

fn default_queue_concurrency() -> usize {
    1
}

/// Workflow resource requests, or the host's resolved grants for display.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Permissions {
    /// Access the workflow's SQLite database.
    pub sqlite: bool,
    /// Access the workflow's KV keyspace.
    pub kv: bool,
    /// Access the namespace's queue producer API.
    pub queue: bool,
    /// Access the namespace's event publisher API.
    pub events: bool,
}

impl Permissions {
    /// Comma-separated list of enabled resources for CLI display.
    pub fn label(&self) -> String {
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
    /// Read and validate a project rooted at the given directory.
    ///
    /// Artifacts are resolved separately so this can run before a build.
    /// # Errors
    /// Returns an error for invalid manifests, duplicate identities or trigger
    /// routes, or unreadable manifest files.
    pub fn load(directory: &Path) -> Result<Self> {
        let directory = directory
            .canonicalize()
            .context("Could not locate the project directory")?;
        let path = directory.join("fiber.toml");
        match format::read_document(&path)? {
            Document::Workflow(workflow) => Ok(Self {
                is_namespace: false,
                namespace_id: LOCAL_NAMESPACE.into(),
                namespace_name: "Development".into(),
                description: None,
                disable_logs: false,
                env: BTreeMap::new(),
                dev: Dev {
                    listen: workflow.dev.listen,
                    env: BTreeMap::new(),
                },
                runtime_defaults: Runtime::default(),
                workflows: vec![workflow],
            }),
            Document::Namespace(Namespace {
                id,
                name,
                description,
                members,
                disable_logs,
                env,
                dev,
                runtime_defaults,
            }) => {
                let paths = member_paths(&directory, members)
                    .with_context(|| format!("Invalid workflows in '{}'", path.display()))?;
                let workflows = paths
                    .into_iter()
                    .map(|path| match format::read_document(&path)? {
                        Document::Workflow(workflow) => Ok(workflow),
                        Document::Namespace(_) => {
                            bail!("Expected a workflow manifest in '{}'", path.display())
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                validate_workflows(&workflows)?;
                Ok(Self {
                    is_namespace: true,
                    namespace_name: name.unwrap_or_else(|| id.clone()),
                    namespace_id: id,
                    description,
                    disable_logs,
                    env,
                    dev,
                    runtime_defaults,
                    workflows,
                })
            }
        }
    }

    /// Resolve the local listen address with a command-line override.
    pub fn dev_address(&self, override_address: Option<SocketAddr>) -> SocketAddr {
        override_address
            .or(self.dev.listen)
            .unwrap_or(DEFAULT_DEV_ADDRESS)
    }

    /// Namespace environment with local overrides if requested.
    pub fn namespace_environment(&self, dev: bool) -> BTreeMap<&str, EnvironmentEntry<'_>> {
        environment(
            &self.env,
            &self.dev.env,
            dev,
            "namespace [env]",
            "namespace [dev.env]",
        )
    }

    /// Resolve the effective limits for a workflow in this project.
    pub fn runtime_for(&self, workflow: &WorkflowManifest) -> EffectiveRuntime {
        EffectiveRuntime {
            memory: limit(
                workflow.runtime.memory_bytes,
                self.runtime_defaults.memory_bytes,
                WORKFLOW_MEMORY_LIMIT_BYTES,
            ),
            timeout: limit(
                workflow.runtime.timeout_ms,
                self.runtime_defaults.timeout_ms,
                workflow.trigger.kind().max_timeout_ms(),
            ),
        }
    }
}

fn limit<T: Ord + Copy>(workflow: Option<T>, namespace: Option<T>, maximum: T) -> Setting<T> {
    let (value, source) = match (workflow, namespace) {
        (Some(value), _) => (value, "workflow"),
        (None, Some(value)) => (value, "namespace default"),
        (None, None) => (maximum, "daemon default"),
    };
    Setting {
        value: value.min(maximum),
        source,
        capped: value > maximum,
    }
}

impl WorkflowManifest {
    /// Workflow environment overrides with local overrides if requested.
    pub fn workflow_environment(&self, dev: bool) -> BTreeMap<&str, EnvironmentEntry<'_>> {
        environment(
            &self.env,
            &self.dev.env,
            dev,
            "workflow [env]",
            "workflow [dev.env]",
        )
    }

    /// Resolve and verify the component file after it has been built.
    /// # Errors
    /// Returns an error if the path cannot be resolved to a file.
    pub fn resolve_component(&mut self) -> Result<()> {
        let path = self.path.with_file_name(&self.component);
        self.component = path.canonicalize().with_context(|| {
            format!(
                "Could not find component '{}'; build it first",
                path.display()
            )
        })?;
        ensure!(
            self.component.is_file(),
            "Component '{}' must be a file",
            self.component.display()
        );
        Ok(())
    }

    /// Absolute or manifest-relative-resolved path to the migration directory.
    pub fn sqlite_migrations_path(&self) -> Option<PathBuf> {
        self.migrations
            .as_ref()
            .map(|path| self.path.with_file_name(path))
    }
}

fn environment<'a>(
    base: &'a BTreeMap<String, String>,
    overrides: &'a BTreeMap<String, String>,
    dev: bool,
    base_source: &'static str,
    dev_source: &'static str,
) -> BTreeMap<&'a str, EnvironmentEntry<'a>> {
    let mut entries = BTreeMap::new();
    entries.extend(base.iter().map(|(key, value)| {
        (
            key.as_str(),
            EnvironmentEntry {
                value,
                source: base_source,
            },
        )
    }));
    if dev {
        entries.extend(overrides.iter().map(|(key, value)| {
            (
                key.as_str(),
                EnvironmentEntry {
                    value,
                    source: dev_source,
                },
            )
        }));
    }
    entries
}

fn member_paths(root: &Path, members: Membership) -> Result<Vec<PathBuf>> {
    let mut paths = match members {
        Membership::Discover(path) => discover_workflows(root, &path)?,
        Membership::Explicit(members) => members
            .into_iter()
            .map(|member| workflow_directory(root, &member).map(|dir| dir.join("fiber.toml")))
            .collect::<Result<Vec<_>>>()?,
    };
    ensure!(
        !paths.is_empty(),
        "No workflow manifests found in '{}'",
        root.display()
    );
    paths.sort();
    Ok(paths)
}

fn workflow_directory(root: &Path, relative: &Path) -> Result<PathBuf> {
    ensure!(
        relative.is_relative() && !relative.as_os_str().is_empty(),
        "Workflow directory '{}' must be relative to fiber.toml",
        relative.display()
    );
    let path = root.join(relative);
    let absolute = path
        .canonicalize()
        .with_context(|| format!("Could not resolve workflows directory '{}'", path.display()))?;
    ensure!(
        absolute != root && absolute.starts_with(root),
        "Workflows directory '{}' must be inside the namespace directory",
        path.display()
    );
    ensure!(
        absolute.is_dir(),
        "Workflow path '{}' must be a directory",
        path.display()
    );
    Ok(absolute)
}

fn discover_workflows(root: &Path, relative: &Path) -> Result<Vec<PathBuf>> {
    let directory = workflow_directory(root, relative)?;
    let mut paths = Vec::new();
    for entry in fs::read_dir(&directory).with_context(|| {
        format!(
            "Could not read workflows directory '{}'",
            directory.display()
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
        directory.display()
    );
    Ok(paths)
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

fn validate_env(env: &BTreeMap<String, String>, field: &str) -> Result<()> {
    for (key, value) in env {
        ensure!(
            !key.is_empty() && !key.contains(['=', '\0']) && !value.contains('\0'),
            "Invalid environment entry '{field}.{key}'"
        );
    }
    Ok(())
}

fn validate_workflow(workflow: &WorkflowManifest) -> Result<()> {
    validate_id(&workflow.id, "Workflow")?;
    ensure!(
        workflow
            .name
            .as_ref()
            .is_none_or(|name| !name.trim().is_empty()),
        "Workflow name cannot be blank"
    );
    ensure!(
        workflow
            .revision
            .as_ref()
            .is_none_or(|revision| !revision.trim().is_empty()),
        "Revision is required"
    );
    ensure!(
        !workflow.component.as_os_str().is_empty() && workflow.component.is_relative(),
        "Component must be a path relative to fiber.toml"
    );
    if let Some(path) = &workflow.migrations {
        ensure!(
            workflow.permissions.sqlite,
            "[sqlite] requires permissions.sqlite = true"
        );
        ensure!(
            !path.as_os_str().is_empty() && path.is_relative(),
            "SQLite migrations must be a directory path relative to fiber.toml"
        );
    }
    validate_env(&workflow.env, "env")?;
    validate_env(&workflow.dev.env, "dev.env")?;
    match &workflow.trigger {
        Trigger::Http { path } => ensure!(
            path.starts_with('/')
                && path
                    .parse::<PathAndQuery>()
                    .is_ok_and(|uri| uri.path() == path),
            "HTTP trigger path must start with '/' and contain no query or fragment"
        ),
        Trigger::Cron { expression } => {
            fiber_cron::Schedule::parse(expression).context("Invalid cron trigger expression")?;
        }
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
