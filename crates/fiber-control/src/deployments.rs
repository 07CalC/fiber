//! Durable management operations and the single deployment writer.
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use fiber_deploy::{Publisher, bundle::unpack};
use fiber_manifest::{Permissions, Project};
use fiberd::RuntimeHandle;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::{sync::Notify, task::spawn_blocking};
use uuid::Uuid;

use crate::auth::{User, audit_deployment};

const MAX_QUEUED: i64 = 16;
const MAX_QUEUED_BYTES: i64 = 256 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct Deployments {
    database: PathBuf,
    master: PathBuf,
    directory: PathBuf,
    allowed: Arc<Permissions>,
    wake: Arc<Notify>,
}

#[derive(Serialize)]
pub(crate) struct Deployment {
    pub id: String,
    pub namespace: String,
    pub state: String,
    pub release_id: Option<String>,
    pub error: Option<String>,
}

struct Pending {
    id: Uuid,
    namespace: String,
    payload: Vec<u8>,
}

#[derive(Debug)]
pub(crate) enum SubmitError {
    Conflict,
    Full,
    Database(anyhow::Error),
}

impl Deployments {
    pub(crate) fn open(
        database: PathBuf,
        master: PathBuf,
        directory: PathBuf,
        allowed: Permissions,
    ) -> Result<Self> {
        let service = Self {
            database,
            master,
            directory,
            allowed: Arc::new(allowed),
            wake: Arc::new(Notify::new()),
        };
        service.connection()?.execute_batch(
            "CREATE TABLE IF NOT EXISTS managed_deployments (
                id TEXT PRIMARY KEY,
                actor TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                namespace TEXT NOT NULL,
                digest BLOB NOT NULL,
                payload BLOB,
                state TEXT NOT NULL CHECK (
                    state IN ('queued','preparing','migrating','activating','active','failed')
                ),
                release_id TEXT,
                error TEXT,
                UNIQUE (actor, idempotency_key)
            ) STRICT;",
        )?;
        Ok(service)
    }

    pub(crate) fn master(&self) -> &Path {
        &self.master
    }

    fn connection(&self) -> Result<Connection> {
        let connection = Connection::open_with_flags(
            &self.database,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        connection.busy_timeout(Duration::from_secs(5))?;
        Ok(connection)
    }

    pub(crate) fn unpack(&self, bytes: &[u8]) -> Result<(TempDir, Project)> {
        let staging = tempfile::Builder::new()
            .prefix("upload-")
            .tempdir_in(&self.directory)?;
        let project = unpack(bytes, staging.path())?;
        ensure!(project.is_namespace, "Deploy from a namespace manifest");
        Ok((staging, project))
    }

    fn authorize(&self, project: &mut Project) -> Result<()> {
        fiber_deploy::authorize(project, &self.allowed)
            .context("The host resource policy or component validation rejected this release")
    }

    pub(crate) async fn preview(&self, mut project: Project) -> Result<String> {
        self.authorize(&mut project)?;
        fiber_deploy::preview(project, &self.master).await
    }

    pub(crate) fn submit(
        &self,
        actor: &User,
        idempotency_key: &str,
        namespace: &str,
        payload: &[u8],
    ) -> std::result::Result<Deployment, SubmitError> {
        self.submit_transaction(actor, idempotency_key, namespace, payload)
            .map_err(|error| match error.downcast::<SubmitError>() {
                Ok(error) => error,
                Err(error) => SubmitError::Database(error),
            })
    }

    fn submit_transaction(
        &self,
        actor: &User,
        idempotency_key: &str,
        namespace: &str,
        payload: &[u8],
    ) -> Result<Deployment> {
        let digest = Sha256::digest(payload);
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let prior = transaction
            .query_row(
                "SELECT id, namespace, state, release_id, error, digest
                 FROM managed_deployments WHERE actor = ?1 AND idempotency_key = ?2",
                params![actor.id, idempotency_key],
                |row| Ok((read_deployment(row)?, row.get::<_, Vec<u8>>(5)?)),
            )
            .optional()?;
        if let Some((deployment, previous_digest)) = prior {
            if previous_digest.as_slice() != &digest[..] {
                return Err(SubmitError::Conflict.into());
            }
            return Ok(deployment);
        }

        let (count, queued_bytes): (i64, i64) = transaction.query_row(
            "SELECT count(*), COALESCE(sum(length(payload)), 0)
             FROM managed_deployments WHERE payload IS NOT NULL",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if count >= MAX_QUEUED || queued_bytes + payload.len() as i64 > MAX_QUEUED_BYTES {
            return Err(SubmitError::Full.into());
        }
        let id = Uuid::new_v4().to_string();
        transaction.execute(
            "INSERT INTO managed_deployments
                 (id, actor, idempotency_key, namespace, digest, payload, state)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'queued')",
            params![
                id,
                actor.id,
                idempotency_key,
                namespace,
                &digest[..],
                payload
            ],
        )?;
        audit_deployment(&transaction, actor, &id)?;
        transaction.commit()?;
        self.wake.notify_one();
        Ok(Deployment {
            id,
            namespace: namespace.to_owned(),
            state: "queued".into(),
            release_id: None,
            error: None,
        })
    }

    pub(crate) fn get(&self, id: &str) -> Result<Option<Deployment>> {
        Ok(self
            .connection()?
            .query_row(
                "SELECT id, namespace, state, release_id, error
             FROM managed_deployments WHERE id = ?1",
                [id],
                read_deployment,
            )
            .optional()?)
    }

    fn next(&self) -> Result<Option<Pending>> {
        self.connection()?
            .query_row(
                "SELECT id, namespace, payload FROM managed_deployments
                 WHERE payload IS NOT NULL ORDER BY rowid LIMIT 1",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?
            .map(|(id, namespace, payload)| {
                Ok(Pending {
                    id: id.parse()?,
                    namespace,
                    payload,
                })
            })
            .transpose()
    }

    fn update(
        &self,
        id: Uuid,
        state: &str,
        release_id: Option<&str>,
        error: Option<&str>,
    ) -> Result<()> {
        self.connection()?.execute(
            "UPDATE managed_deployments
             SET state = ?2, release_id = COALESCE(?3, release_id), error = ?4,
                 payload = CASE WHEN ?2 IN ('active','failed') THEN NULL ELSE payload END
             WHERE id = ?1",
            params![id.to_string(), state, release_id, error],
        )?;
        Ok(())
    }

    pub(crate) async fn run(
        self,
        mut publisher: Publisher,
        runtime: Arc<RuntimeHandle>,
    ) -> Result<()> {
        loop {
            let jobs = self.clone();
            let Some(pending) = spawn_blocking(move || jobs.next()).await?? else {
                self.wake.notified().await;
                continue;
            };
            self.run_one(&mut publisher, &runtime, pending).await?;
        }
    }

    async fn run_one(
        &self,
        publisher: &mut Publisher,
        runtime: &RuntimeHandle,
        pending: Pending,
    ) -> Result<()> {
        let id = pending.id;
        let release_id = format!("release-{id}");
        let master = self.master.clone();
        let release = release_id.clone();
        let existing = spawn_blocking(move || published_outcome(&master, &release)).await??;
        if existing.is_none()
            && let Err(error) = self.stage(publisher, runtime, pending).await
        {
            runtime.discard_prepared(&release_id);
            let jobs = self.clone();
            return spawn_blocking(move || {
                jobs.update(id, "failed", None, Some(&format!("{error:#}")))
            })
            .await?;
        }

        let jobs = self.clone();
        let release = release_id.clone();
        spawn_blocking(move || jobs.update(id, "activating", Some(&release), None)).await??;
        let mut changes = runtime.subscribe();
        let mut notified = false;
        let failure = loop {
            let master = self.master.clone();
            let release = release_id.clone();
            match spawn_blocking(move || published_outcome(&master, &release)).await?? {
                Some((Some(state), _)) if state == "activated" => break None,
                Some((Some(state), error)) if state == "failed" => {
                    break Some(error.unwrap_or_else(|| "Activation failed".into()));
                }
                Some(_) if !notified => {
                    runtime.request_activation(&release_id)?;
                    notified = true;
                }
                Some(_) => changes
                    .changed()
                    .await
                    .context("Runtime stopped during activation")?,
                None => return Err(anyhow!("Release {release_id} is missing from the registry")),
            }
        };
        let jobs = self.clone();
        let state = if failure.is_none() {
            "active"
        } else {
            "failed"
        };
        spawn_blocking(move || jobs.update(id, state, Some(&release_id), failure.as_deref()))
            .await?
    }

    async fn stage(
        &self,
        publisher: &mut Publisher,
        runtime: &RuntimeHandle,
        pending: Pending,
    ) -> Result<()> {
        let jobs = self.clone();
        let id = pending.id;
        let (staging, project) = spawn_blocking(move || {
            jobs.update(id, "preparing", None, None)?;
            let (staging, mut project) = jobs.unpack(&pending.payload)?;
            ensure!(
                project.namespace_id == pending.namespace,
                "Queued namespace changed"
            );
            jobs.authorize(&mut project)?;
            Ok::<_, anyhow::Error>((staging, project))
        })
        .await??;
        let jobs = self.clone();
        publisher
            .publish(
                project,
                Some(id),
                async |release| runtime.prepare_release(release).await,
                move || jobs.update(id, "migrating", None, None),
            )
            .await?;
        drop(staging);
        Ok(())
    }
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict => {
                f.write_str("This idempotency key already belongs to a different bundle")
            }
            Self::Full => f.write_str("Deployment queue is full"),
            Self::Database(error) => write!(f, "{error:#}"),
        }
    }
}

impl std::error::Error for SubmitError {}

fn read_deployment(row: &rusqlite::Row<'_>) -> rusqlite::Result<Deployment> {
    Ok(Deployment {
        id: row.get(0)?,
        namespace: row.get(1)?,
        state: row.get(2)?,
        release_id: row.get(3)?,
        error: row.get(4)?,
    })
}

type RecordedOutcome = (Option<String>, Option<String>);

fn published_outcome(master: &Path, release_id: &str) -> Result<Option<RecordedOutcome>> {
    let connection = Connection::open_with_flags(
        master,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    Ok(connection
        .query_row(
            "SELECT activation_outcome, activation_error FROM deployment_releases WHERE id = ?1",
            [release_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}
