//! The durable handoff between the deployment writer and the running daemon.

use std::{
    fs::{OpenOptions, TryLockError},
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};

/// An immutable registry snapshot published by the control plane.
#[derive(Clone, Debug)]
pub struct Release {
    /// Unique release identifier.
    pub id: String,
    /// Namespace changed by this release.
    pub namespace_id: String,
    /// Path to the complete snapshot, including other deployed namespaces.
    pub registry_path: PathBuf,
}

/// A desired deployment and the daemon's last recorded activation result.
#[derive(Default)]
pub struct DeploymentStatus {
    /// The published release the daemon should adopt.
    pub desired: Option<Release>,
    /// The last release the daemon successfully activated.
    pub serving: Option<Release>,
    /// Why activation of the desired release failed, if it was rejected.
    pub activation_error: Option<String>,
}

impl DeploymentStatus {
    /// Whether the desired release still needs an activation decision.
    pub fn pending(&self) -> bool {
        self.activation_error.is_none()
            && self.desired.as_ref().is_some_and(|desired| {
                self.serving
                    .as_ref()
                    .is_none_or(|serving| serving.id != desired.id)
            })
    }
}

pub(crate) fn daemon_lock_path(master: &Path) -> PathBuf {
    master.with_extension("daemon.lock")
}

/// Whether a daemon holds this registry's local service lock.
///
/// # Errors
/// Returns an error if the lock cannot be inspected.
pub fn daemon_running(master: &Path) -> Result<bool> {
    let path = daemon_lock_path(master);
    let lock = match OpenOptions::new().write(true).open(&path) {
        Ok(lock) => lock,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(error).with_context(|| format!("Could not open '{}'", path.display()));
        }
    };
    match lock.try_lock() {
        Ok(()) => Ok(false),
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

/// Read the release pointers without changing the master database.
///
/// Older registries report an empty status and keep their deployed rows.
/// # Errors
/// Returns an error if the database or deployment record cannot be read.
pub fn status(master: &Path) -> Result<DeploymentStatus> {
    let connection = Connection::open_with_flags(
        master,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .with_context(|| format!("Could not open registry '{}'", master.display()))?;
    let initialized = connection
        .query_row(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'deployment_status'",
            [],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !initialized {
        return Ok(DeploymentStatus::default());
    }
    connection.query_row(
        "SELECT d.id, d.namespace_id, d.registry_path, s.id, s.namespace_id, s.registry_path, ds.activation_error
         FROM deployment_status ds
         LEFT JOIN deployment_releases d ON d.id = ds.desired_id
         LEFT JOIN deployment_releases s ON s.id = ds.serving_id
         WHERE ds.singleton = 1",
        [],
        |row| {
            let release = |offset| -> rusqlite::Result<Option<Release>> {
                let Some(id) = row.get(offset)? else { return Ok(None) };
                Ok(Some(Release {
                    id,
                    namespace_id: row.get(offset + 1)?,
                    registry_path: PathBuf::from(row.get::<_, String>(offset + 2)?),
                }))
            };
            Ok(DeploymentStatus {
                desired: release(0)?,
                serving: release(3)?,
                activation_error: row.get(6)?,
            })
        }
    ).context("Could not read deployment status")
}

/// Publish a prepared release if it still follows the expected serving release.
/// # Errors
/// Returns an error if another release is pending, the base changed, or the
/// registry cannot record the release and desired pointer in one transaction.
pub fn publish(master: &Path, release: &Release, expected_serving: Option<&str>) -> Result<()> {
    let mut connection = writer(master)?;
    let transaction = connection.transaction()?;
    let path = release
        .registry_path
        .to_str()
        .context("Release registry path must be UTF-8")?;
    transaction.execute(
        "INSERT INTO deployment_releases (id, namespace_id, registry_path) VALUES (?1, ?2, ?3)",
        params![release.id, release.namespace_id, path],
    )?;
    let updated = transaction.execute(
        "UPDATE deployment_status SET desired_id = ?1, activation_error = NULL
         WHERE singleton = 1 AND serving_id IS ?2
           AND (desired_id IS serving_id OR activation_error IS NOT NULL)",
        params![release.id, expected_serving],
    )?;
    ensure!(
        updated == 1,
        "The serving release changed or another release is pending"
    );
    transaction.commit()?;
    Ok(())
}

pub(crate) fn record_activation(master: &Path, release: &str, error: Option<&str>) -> Result<()> {
    let connection = writer(master)?;
    let updated = connection.execute(
        "UPDATE deployment_status
         SET serving_id = CASE WHEN ?2 IS NULL THEN ?1 ELSE serving_id END, activation_error = ?2
         WHERE singleton = 1 AND desired_id = ?1",
        params![release, error],
    )?;
    ensure!(updated == 1, "The requested deployment was superseded");
    Ok(())
}

fn writer(master: &Path) -> Result<Connection> {
    let connection = Connection::open_with_flags(
        master,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    connection.pragma_update(None, "foreign_keys", true)?;
    Ok(connection)
}
