use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};

const SCHEMA_VERSION: i64 = 1;

/// The active HTTP deployment for a workflow.
pub struct HttpWorkflow {
    pub namespace_id: String,
    pub workflow_id: String,
    pub revision: String,
    pub component_path: PathBuf,
    pub working_directory: PathBuf,
    pub database_path: PathBuf,
}

/// A route and the environment scoped to its workflow's namespace.
pub struct ResolvedHttpWorkflow<'a> {
    pub workflow: &'a HttpWorkflow,
    pub environment: &'a [(String, String)],
}

/// An in-memory snapshot of deployed HTTP routes.
pub struct HttpRegistry {
    routes: HashMap<String, HttpWorkflow>,
    environments: HashMap<String, Vec<(String, String)>>,
}

impl HttpRegistry {
    /// Load an existing master database off Tokio's async workers.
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
        .context("HTTP registry load task failed")?
    }

    /// Resolve the exact URI path. The caller passes the path without a query.
    pub fn resolve(&self, path: &str) -> Option<ResolvedHttpWorkflow<'_>> {
        let workflow = self.routes.get(path)?;
        let environment = self
            .environments
            .get(&workflow.namespace_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        Some(ResolvedHttpWorkflow {
            workflow,
            environment,
        })
    }

    fn read_snapshot(database_path: &Path) -> Result<Self> {
        let mut connection =
            Connection::open_with_flags(database_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let snapshot = connection.transaction()?;
        let version: i64 = snapshot.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        ensure!(
            version == SCHEMA_VERSION,
            "Unsupported master database schema version {version}; expected {SCHEMA_VERSION}"
        );

        let mut routes = HashMap::new();
        {
            let mut statement = snapshot.prepare(
                "SELECT route_path, namespace_id, workflow_id, revision, component_path,
                        working_directory, database_path
                 FROM http_workflows",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get(0)?,
                    HttpWorkflow {
                        namespace_id: row.get(1)?,
                        workflow_id: row.get(2)?,
                        revision: row.get(3)?,
                        component_path: row.get::<_, String>(4)?.into(),
                        working_directory: row.get::<_, String>(5)?.into(),
                        database_path: row.get::<_, String>(6)?.into(),
                    },
                ))
            })?;
            for row in rows {
                let (path, workflow) = row?;
                routes.insert(path, workflow);
            }
        }

        let mut environments: HashMap<String, Vec<(String, String)>> = HashMap::new();
        {
            let mut statement = snapshot.prepare(
                "SELECT namespace_id, name, value
                 FROM namespace_environment
                 ORDER BY namespace_id, name",
            )?;
            let rows =
                statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            for row in rows {
                let (namespace, name, value) = row?;
                environments
                    .entry(namespace)
                    .or_default()
                    .push((name, value));
            }
        }

        snapshot.commit()?;
        Ok(Self {
            routes,
            environments,
        })
    }
}
