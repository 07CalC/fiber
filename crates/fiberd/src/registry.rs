use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};

use crate::{
    MAX_QUEUE_CONCURRENCY,
    migrations::{
        SCHEMA_VERSION, SCHEMA_WITHOUT_LOG_POLICY, SCHEMA_WITHOUT_QUEUE_CONCURRENCY,
        SCHEMA_WITHOUT_SQLITE_MIGRATIONS,
    },
};

/// A deployed namespace identified by a stable ID and a display name.
pub struct Namespace {
    /// Stable key used to scope workflows and resources.
    pub id: String,
    /// Human-readable namespace name.
    pub name: String,
    /// Whether every workflow in this namespace suppresses logging.
    pub disable_logs: bool,
    environment: Vec<(String, String)>,
}

impl Namespace {
    pub(crate) fn environment(&self) -> &[(String, String)] {
        &self.environment
    }
}

/// The active deployment and permissions for a workflow.
#[derive(Clone)]
pub struct Workflow {
    /// Namespace that owns this deployment.
    pub namespace_id: String,
    /// Workflow identity within its namespace.
    pub workflow_id: String,
    /// Active revision recorded in the registry.
    pub revision: String,
    /// Host path to the compiled WebAssembly component.
    pub component_path: PathBuf,
    /// Host directory mounted as `/` in the guest.
    pub working_directory: PathBuf,
    /// Host path to this workflow's SQLite database.
    pub database_path: PathBuf,
    /// Whether the guest can use workflow SQLite.
    pub sqlite_enabled: bool,
    /// Directory containing SQL migrations for the deployment layer to apply.
    pub sqlite_migrations_path: Option<PathBuf>,
    /// Whether the guest can use its workflow's KV keyspace.
    pub kv_enabled: bool,
    /// Whether the guest can enqueue jobs in its namespace.
    pub queue_enabled: bool,
    /// Whether the guest can publish events in its namespace.
    pub events_enabled: bool,
    /// Whether this workflow suppresses logging, including its namespace policy.
    pub disable_logs: bool,
}

/// The trigger selected by a deployed workflow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkflowTrigger<'a> {
    /// Exact HTTP route path.
    Http(&'a str),
    /// UTC cron expression.
    Cron(&'a str),
    /// Namespace queue delivery key.
    Queue(&'a str),
    /// Namespace event name.
    Event(&'a str),
}

pub(crate) struct CronWorkflow {
    pub workflow: Workflow,
    pub expression: String,
}

pub(crate) struct QueueWorkflow {
    pub workflow: Workflow,
    pub key: String,
    pub concurrency: usize,
}

pub(crate) struct EventWorkflow {
    pub workflow: Workflow,
    pub name: String,
}

/// A route and its workflow's namespace and environment.
pub struct ResolvedHttpWorkflow<'a> {
    /// Active deployment for the matched path.
    pub workflow: &'a Workflow,
    /// Namespace that owns the workflow.
    pub namespace: &'a Namespace,
    /// Environment entries supplied to the guest by its namespace.
    pub environment: &'a [(String, String)],
}

/// An in-memory snapshot of deployed workflows.
pub struct Registry {
    routes: HashMap<String, Workflow>,
    cron: Vec<CronWorkflow>,
    queue: Vec<QueueWorkflow>,
    events: Vec<EventWorkflow>,
    namespaces: HashMap<String, Namespace>,
}

impl Registry {
    /// Load an existing master database off Tokio's async workers.
    ///
    /// This does not migrate the database or open the deployed components.
    /// Version 7 snapshots use one worker per queue subscription. Versions 7
    /// and 8 use the default logging policy.
    ///
    /// # Errors
    ///
    /// Returns an error if the registry cannot be read or contains an
    /// unsupported schema version or invalid deployment records.
    pub async fn load(database_path: impl AsRef<Path>) -> Result<Self> {
        let database_path = database_path.as_ref().to_owned();
        tokio::task::spawn_blocking(move || {
            Self::read_snapshot(&database_path).with_context(|| {
                format!(
                    "Failed to load master database '{}'",
                    database_path.display()
                )
            })
        })
        .await
        .context("Workflow registry load task failed")?
    }

    /// Look up a namespace by its stable ID, whether or not it has an HTTP route.
    pub fn namespace(&self, id: &str) -> Option<&Namespace> {
        self.namespaces.get(id)
    }

    /// Whether this deployment can run without a service log writer.
    pub fn logs_disabled(&self) -> bool {
        let mut workflows = self.workflows().peekable();
        if workflows.peek().is_some() {
            workflows.all(|workflow| workflow.disable_logs)
        } else {
            !self.namespaces.is_empty()
                && self
                    .namespaces
                    .values()
                    .all(|namespace| namespace.disable_logs)
        }
    }

    pub(crate) fn http_workflows(&self) -> impl Iterator<Item = &Workflow> {
        self.routes.values()
    }

    pub(crate) fn cron_workflows(&self) -> &[CronWorkflow] {
        &self.cron
    }

    pub(crate) fn queue_workflows(&self) -> &[QueueWorkflow] {
        &self.queue
    }

    /// The configured concurrency for a queue subscription in a namespace.
    ///
    /// Returns `None` if the namespace has no subscriber for this delivery key.
    pub fn queue_concurrency(&self, namespace_id: &str, key: &str) -> Option<usize> {
        self.queue
            .iter()
            .find(|entry| entry.workflow.namespace_id == namespace_id && entry.key == key)
            .map(|entry| entry.concurrency)
    }

    pub(crate) fn event_workflows(&self) -> &[EventWorkflow] {
        &self.events
    }

    pub(crate) fn workflows(&self) -> impl Iterator<Item = &Workflow> {
        self.deployments().map(|(workflow, _)| workflow)
    }

    /// Iterate over the deployed workflows and their triggers in unspecified order.
    pub fn deployments(&self) -> impl Iterator<Item = (&Workflow, WorkflowTrigger<'_>)> {
        self.routes
            .iter()
            .map(|(path, workflow)| (workflow, WorkflowTrigger::Http(path)))
            .chain(
                self.cron
                    .iter()
                    .map(|entry| (&entry.workflow, WorkflowTrigger::Cron(&entry.expression))),
            )
            .chain(
                self.queue
                    .iter()
                    .map(|entry| (&entry.workflow, WorkflowTrigger::Queue(&entry.key))),
            )
            .chain(
                self.events
                    .iter()
                    .map(|entry| (&entry.workflow, WorkflowTrigger::Event(&entry.name))),
            )
    }

    /// Resolve the exact URI path. The caller passes the path without a query.
    pub fn resolve(&self, path: &str) -> Option<ResolvedHttpWorkflow<'_>> {
        let workflow = self.routes.get(path)?;
        let namespace = self.namespace(&workflow.namespace_id)?;
        Some(ResolvedHttpWorkflow {
            workflow,
            namespace,
            environment: &namespace.environment,
        })
    }

    fn read_snapshot(database_path: &Path) -> Result<Self> {
        let mut connection =
            Connection::open_with_flags(database_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let snapshot = connection.transaction()?;
        let version: i64 = snapshot.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        ensure!(
            (SCHEMA_WITHOUT_QUEUE_CONCURRENCY..=SCHEMA_VERSION).contains(&version),
            "Unsupported master database schema version {version}; expected {SCHEMA_VERSION}"
        );
        let queue_concurrency_column = if version > SCHEMA_WITHOUT_QUEUE_CONCURRENCY {
            "queue_concurrency"
        } else {
            "1"
        };
        let disable_logs_column = if version > SCHEMA_WITHOUT_LOG_POLICY {
            "disable_logs"
        } else {
            "0"
        };
        let sqlite_migrations_column = if version > SCHEMA_WITHOUT_SQLITE_MIGRATIONS {
            "sqlite_migrations_path"
        } else {
            "NULL"
        };

        let namespaces = Self::read_namespaces(&snapshot, disable_logs_column)?;
        let mut routes = HashMap::new();
        let mut cron = Vec::new();
        let mut queue = Vec::new();
        let mut events = Vec::new();
        {
            let mut statement = snapshot.prepare(&format!(
                "SELECT route_path, namespace_id, workflow_id, revision, component_path,
                        working_directory, database_path, sqlite_enabled, kv_enabled,
                        cron_expression, queue_key, queue_enabled, event_name, events_enabled,
                        {queue_concurrency_column}, {disable_logs_column}, {sqlite_migrations_column}
                 FROM workflows"
            ))?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                    row.get::<_, Option<String>>(12)?,
                    row.get::<_, i64>(14)?,
                    Workflow {
                        namespace_id: row.get(1)?,
                        workflow_id: row.get(2)?,
                        revision: row.get(3)?,
                        component_path: row.get::<_, String>(4)?.into(),
                        working_directory: row.get::<_, String>(5)?.into(),
                        database_path: row.get::<_, String>(6)?.into(),
                        sqlite_enabled: row.get(7)?,
                        sqlite_migrations_path: row
                            .get::<_, Option<String>>(16)?
                            .map(PathBuf::from),
                        kv_enabled: row.get(8)?,
                        queue_enabled: row.get(11)?,
                        events_enabled: row.get(13)?,
                        disable_logs: row.get(15)?,
                    },
                ))
            })?;
            for row in rows {
                let (path, expression, key, event, concurrency, mut workflow) = row?;
                let namespace = namespaces.get(&workflow.namespace_id).with_context(|| {
                    format!(
                        "Workflow '{}/{}' references an unknown namespace",
                        workflow.namespace_id, workflow.workflow_id,
                    )
                })?;
                workflow.disable_logs |= namespace.disable_logs;
                match (path, expression, key, event) {
                    (Some(path), None, None, None) => {
                        routes.insert(path, workflow);
                    }
                    (None, Some(expression), None, None) => cron.push(CronWorkflow {
                        workflow,
                        expression,
                    }),
                    (None, None, Some(key), None) => {
                        let concurrency = usize::try_from(concurrency)
                            .ok()
                            .filter(|value| (1..=MAX_QUEUE_CONCURRENCY).contains(value))
                            .with_context(|| {
                                format!(
                                    "Queue concurrency for '{}/{}' must be between 1 and {MAX_QUEUE_CONCURRENCY}",
                                    workflow.namespace_id, workflow.workflow_id
                                )
                            })?;
                        queue.push(QueueWorkflow {
                            workflow,
                            key,
                            concurrency,
                        });
                    }
                    (None, None, None, Some(name)) => events.push(EventWorkflow { workflow, name }),
                    _ => anyhow::bail!(
                        "Workflow '{}/{}' must declare exactly one trigger",
                        workflow.namespace_id,
                        workflow.workflow_id,
                    ),
                }
            }
        }

        snapshot.commit()?;
        Ok(Self {
            routes,
            cron,
            queue,
            events,
            namespaces,
        })
    }

    fn read_namespaces(
        snapshot: &Connection,
        disable_logs_column: &str,
    ) -> Result<HashMap<String, Namespace>> {
        let mut namespaces = HashMap::new();
        let mut statement = snapshot.prepare(&format!(
            "SELECT id, name, {disable_logs_column} FROM namespaces"
        ))?;
        let rows = statement.query_map([], |row| {
            Ok(Namespace {
                id: row.get(0)?,
                name: row.get(1)?,
                disable_logs: row.get(2)?,
                environment: Vec::new(),
            })
        })?;
        for row in rows {
            let namespace = row?;
            namespaces.insert(namespace.id.clone(), namespace);
        }

        let mut statement = snapshot.prepare(
            "SELECT namespace_id, name, value
             FROM namespace_environment
             ORDER BY namespace_id, name",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get(1)?, row.get(2)?))
        })?;
        for row in rows {
            let (id, name, value) = row?;
            let namespace = namespaces
                .get_mut(&id)
                .with_context(|| format!("Environment references unknown namespace '{id}'"))?;
            namespace.environment.push((name, value));
        }
        Ok(namespaces)
    }
}
