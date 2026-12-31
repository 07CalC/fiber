//! The durable handoff between the deployment writer and the running daemon.

use std::{
    fs::{OpenOptions, TryLockError},
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};

use crate::migrations::{SCHEMA_VERSION, SCHEMA_WITHOUT_RELEASE_OUTCOMES};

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

/// The durable outcome of attempting to activate a release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActivationOutcome {
    /// The release is published but has no activation decision yet.
    Pending,
    /// The daemon activated this release at some point.
    Activated,
    /// Activation was rejected, with the recorded error.
    Failed(String),
    /// The outcome was never recorded and cannot be reconstructed.
    Unknown,
}

/// One published release and its recorded activation outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReleaseRecord {
    /// Unique release identifier.
    pub id: String,
    /// Namespace changed by this release.
    pub namespace_id: String,
    /// Publication time recorded by the registry.
    pub created_at: String,
    /// Activation outcome, or unknown for older unrecorded releases.
    pub outcome: ActivationOutcome,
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

/// Read recent releases newest first without changing the master database.
///
/// Version 13 registries return the persisted per-release outcome. Version 12
/// registries derive outcomes only for the current desired and serving
/// pointers, mirroring the migration backfill; earlier releases remain
/// unknown. Pre-managed registries with no release table return an empty list.
/// # Errors
/// Returns an error if the registry cannot be read or has an unsupported
/// schema version.
pub fn history(master: &Path, namespace: Option<&str>, limit: usize) -> Result<Vec<ReleaseRecord>> {
    let mut connection = Connection::open_with_flags(
        master,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .with_context(|| format!("Could not open registry '{}'", master.display()))?;
    let transaction = connection.transaction()?;
    let version = schema_version(&transaction)?;
    if version < 12 {
        return Ok(Vec::new());
    }

    let outcome_fields = if version > SCHEMA_WITHOUT_RELEASE_OUTCOMES {
        "r.activation_outcome, r.activation_error"
    } else {
        "CASE
             WHEN r.id = s.desired_id AND s.activation_error IS NOT NULL THEN 'failed'
             WHEN r.id = s.serving_id THEN 'activated'
             WHEN r.id = s.desired_id THEN 'pending'
         END,
         CASE WHEN r.id = s.desired_id THEN s.activation_error END"
    };
    let query = format!(
        "SELECT r.id, r.namespace_id, r.created_at, {outcome_fields}
         FROM deployment_releases r
         CROSS JOIN deployment_status s
         WHERE s.singleton = 1 AND (?1 IS NULL OR r.namespace_id = ?1)
         ORDER BY r.created_at DESC, r.rowid DESC
         LIMIT ?2"
    );
    let mut statement = transaction.prepare(&query)?;
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let rows = statement.query_map(params![namespace, limit], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<String>>(4)?,
        ))
    })?;
    let mut records = Vec::new();
    for row in rows {
        let (id, namespace_id, created_at, outcome, error) = row?;
        let outcome = match outcome.as_deref() {
            Some("pending") => ActivationOutcome::Pending,
            Some("activated") => ActivationOutcome::Activated,
            Some("failed") => ActivationOutcome::Failed(error.unwrap_or_default()),
            Some(other) => {
                anyhow::bail!("Unknown activation outcome '{other}' for release '{id}'")
            }
            None => ActivationOutcome::Unknown,
        };
        records.push(ReleaseRecord {
            id,
            namespace_id,
            created_at,
            outcome,
        });
    }
    Ok(records)
}

fn schema_version(connection: &Connection) -> Result<i64> {
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .context("Could not read the master database schema version")?;
    ensure!(
        (0..=SCHEMA_VERSION).contains(&version),
        "Unsupported master database schema version {version}; latest is {SCHEMA_VERSION}"
    );
    Ok(version)
}

/// Publish a prepared release if it still follows the expected serving release.
/// # Errors
/// Returns an error if another release is pending, the base changed, or the
/// registry cannot record the release and desired pointer in one transaction.
pub fn publish(master: &Path, release: &Release, expected_serving: Option<&str>) -> Result<()> {
    let mut connection = writer(master)?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let supports_outcomes = schema_version(&transaction)? > SCHEMA_WITHOUT_RELEASE_OUTCOMES;
    let path = release
        .registry_path
        .to_str()
        .context("Release registry path must be UTF-8")?;
    if supports_outcomes {
        transaction.execute(
            "INSERT INTO deployment_releases
                 (id, namespace_id, registry_path, activation_outcome)
             VALUES (?1, ?2, ?3, 'pending')",
            params![release.id, release.namespace_id, path],
        )?;
    } else {
        transaction.execute(
            "INSERT INTO deployment_releases (id, namespace_id, registry_path)
             VALUES (?1, ?2, ?3)",
            params![release.id, release.namespace_id, path],
        )?;
    }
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
    let mut connection = writer(master)?;
    let transaction = connection.transaction()?;
    let updated = transaction.execute(
        "UPDATE deployment_status
         SET serving_id = CASE WHEN ?2 IS NULL THEN ?1 ELSE serving_id END,
             activation_error = ?2
         WHERE singleton = 1 AND desired_id = ?1",
        params![release, error],
    )?;
    ensure!(updated == 1, "The requested deployment was superseded");
    if schema_version(&transaction)? > SCHEMA_WITHOUT_RELEASE_OUTCOMES {
        let outcome = if error.is_none() {
            "activated"
        } else {
            "failed"
        };
        let recorded = transaction.execute(
            "UPDATE deployment_releases
             SET activation_outcome = ?2, activation_error = ?3
             WHERE id = ?1",
            params![release, outcome, error],
        )?;
        ensure!(recorded == 1, "The requested release was not found");
    }
    transaction.commit()?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::migrate_master_database;
    use tempdir::TempDir;

    fn release(directory: &Path, id: &str, namespace: &str) -> Release {
        Release {
            id: id.to_owned(),
            namespace_id: namespace.to_owned(),
            registry_path: directory.join(format!("{id}.sqlite")),
        }
    }

    fn history_ids(records: &[ReleaseRecord]) -> Vec<&str> {
        records.iter().map(|record| record.id.as_str()).collect()
    }

    #[test]
    fn failed_release_outcome_survives_a_later_successful_replacement() {
        let temp = TempDir::new("fiber_deploy_outcomes").unwrap();
        let master = temp.path().join("master.sqlite");
        let connection = Connection::open(&master).unwrap();
        migrate_master_database(&connection).unwrap();
        drop(connection);

        publish(&master, &release(temp.path(), "r1", "alpha"), None).unwrap();
        assert_eq!(
            history(&master, None, 10).unwrap()[0].outcome,
            ActivationOutcome::Pending
        );
        record_activation(&master, "r1", None).unwrap();

        publish(&master, &release(temp.path(), "r2", "alpha"), Some("r1")).unwrap();
        record_activation(&master, "r2", Some("component failed to compile")).unwrap();
        let records = history(&master, None, 10).unwrap();
        assert_eq!(history_ids(&records), ["r2", "r1"]);
        assert_eq!(
            records[0].outcome,
            ActivationOutcome::Failed("component failed to compile".into())
        );
        assert_eq!(records[1].outcome, ActivationOutcome::Activated);

        publish(&master, &release(temp.path(), "r3", "alpha"), Some("r1")).unwrap();
        let records = history(&master, None, 10).unwrap();
        assert_eq!(history_ids(&records), ["r3", "r2", "r1"]);
        assert_eq!(records[0].outcome, ActivationOutcome::Pending);
        assert_eq!(
            records[1].outcome,
            ActivationOutcome::Failed("component failed to compile".into())
        );
        assert_eq!(records[2].outcome, ActivationOutcome::Activated);
        assert_eq!(status(&master).unwrap().activation_error, None);

        record_activation(&master, "r3", None).unwrap();
        let records = history(&master, None, 10).unwrap();
        assert_eq!(history_ids(&records), ["r3", "r2", "r1"]);
        assert_eq!(records[0].outcome, ActivationOutcome::Activated);
        assert_eq!(
            records[1].outcome,
            ActivationOutcome::Failed("component failed to compile".into())
        );
        assert_eq!(records[2].outcome, ActivationOutcome::Activated);
    }

    #[test]
    fn history_filters_by_namespace_and_orders_deterministically() {
        let temp = TempDir::new("fiber_deploy_history").unwrap();
        let master = temp.path().join("master.sqlite");
        let connection = Connection::open(&master).unwrap();
        migrate_master_database(&connection).unwrap();
        drop(connection);

        publish(&master, &release(temp.path(), "alpha-1", "alpha"), None).unwrap();
        record_activation(&master, "alpha-1", None).unwrap();
        publish(
            &master,
            &release(temp.path(), "beta-1", "beta"),
            Some("alpha-1"),
        )
        .unwrap();
        record_activation(&master, "beta-1", None).unwrap();
        publish(
            &master,
            &release(temp.path(), "alpha-2", "alpha"),
            Some("beta-1"),
        )
        .unwrap();
        record_activation(&master, "alpha-2", None).unwrap();

        let all = history(&master, None, 10).unwrap();
        assert_eq!(history_ids(&all), ["alpha-2", "beta-1", "alpha-1"]);
        let alpha = history(&master, Some("alpha"), 10).unwrap();
        assert_eq!(history_ids(&alpha), ["alpha-2", "alpha-1"]);
        assert!(alpha.iter().all(|record| record.namespace_id == "alpha"));
        assert!(history(&master, Some("missing"), 10).unwrap().is_empty());
        let limited = history(&master, None, 2).unwrap();
        assert_eq!(history_ids(&limited), ["alpha-2", "beta-1"]);
    }

    #[test]
    fn reads_v12_registries_and_backfills_known_outcomes_on_migration() {
        let temp = TempDir::new("fiber_deploy_v12").unwrap();
        let master = temp.path().join("master.sqlite");
        let connection = Connection::open(&master).unwrap();
        migrate_master_database(&connection).unwrap();
        connection
            .execute_batch(
                "ALTER TABLE deployment_releases DROP COLUMN activation_error;
                 ALTER TABLE deployment_releases DROP COLUMN activation_outcome;
                 PRAGMA user_version = 12;
                 INSERT INTO deployment_releases (id, namespace_id, registry_path, created_at)
                 VALUES
                     ('r1', 'alpha', '/registry/r1.sqlite', '2026-01-01 00:00:01'),
                     ('r2', 'beta', '/registry/r2.sqlite', '2026-01-01 00:00:02'),
                     ('r3', 'alpha', '/registry/r3.sqlite', '2026-01-01 00:00:03');
                 UPDATE deployment_status
                 SET desired_id = 'r3', serving_id = 'r2', activation_error = NULL;",
            )
            .unwrap();

        let records = history(&master, None, 10).unwrap();
        assert_eq!(history_ids(&records), ["r3", "r2", "r1"]);
        assert_eq!(records[0].outcome, ActivationOutcome::Pending);
        assert_eq!(records[1].outcome, ActivationOutcome::Activated);
        assert_eq!(records[2].outcome, ActivationOutcome::Unknown);
        let version: i64 = connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 12);

        // A daemon on a v12 registry can still record its decision without outcomes.
        record_activation(&master, "r3", Some("compile failed")).unwrap();
        let records = history(&master, None, 10).unwrap();
        assert_eq!(
            records[0].outcome,
            ActivationOutcome::Failed("compile failed".into())
        );
        assert_eq!(records[1].outcome, ActivationOutcome::Activated);
        assert_eq!(records[2].outcome, ActivationOutcome::Unknown);

        migrate_master_database(&connection).unwrap();
        let records = history(&master, None, 10).unwrap();
        assert_eq!(
            records[0].outcome,
            ActivationOutcome::Failed("compile failed".into())
        );
        assert_eq!(records[1].outcome, ActivationOutcome::Activated);
        assert_eq!(records[2].outcome, ActivationOutcome::Unknown);

        publish(&master, &release(temp.path(), "r4", "alpha"), Some("r2")).unwrap();
        record_activation(&master, "r4", None).unwrap();
        let records = history(&master, None, 10).unwrap();
        assert_eq!(history_ids(&records), ["r4", "r3", "r2", "r1"]);
        assert_eq!(records[0].outcome, ActivationOutcome::Activated);
        assert_eq!(
            records[1].outcome,
            ActivationOutcome::Failed("compile failed".into())
        );
        assert_eq!(records[2].outcome, ActivationOutcome::Activated);
        assert_eq!(records[3].outcome, ActivationOutcome::Unknown);
    }
}
