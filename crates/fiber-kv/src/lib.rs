//! Persistent, workflow-scoped key-value storage for Fiber.
//!
//! The async keyspace operations run SQLite work on Tokio's blocking pool.

use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, params};

const MAX_KEY_BYTES: usize = 1024;
const MAX_VALUE_BYTES: usize = 64 * 1024;
const BUSY_TIMEOUT: Duration = Duration::from_millis(250);
const OPEN_FLAGS: OpenFlags =
    OpenFlags::SQLITE_OPEN_READ_WRITE.union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

/// A key validation or storage failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The key is empty or longer than 1024 UTF-8 bytes.
    InvalidKey,
    /// The value exceeds 64 KiB.
    ValueTooLarge,
    /// SQLite could not acquire a lock in time.
    Busy,
    /// The database could not be opened or the operation could not complete.
    Unavailable,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidKey => "KV key must be between 1 and 1024 bytes",
            Self::ValueTooLarge => "KV value exceeds 64 KiB",
            Self::Busy => "KV store is busy",
            Self::Unavailable => "KV store unavailable",
        })
    }
}

impl std::error::Error for Error {}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        match error.sqlite_error_code() {
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => Self::Busy,
            _ => Self::Unavailable,
        }
    }
}

/// A daemon-owned SQLite database shared by workflow keyspaces.
#[derive(Clone)]
pub struct Store {
    path: Arc<Path>,
}

impl Store {
    /// Open or initialize the service database. Call this on a blocking worker.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Busy`] for database lock contention, or
    /// [`Error::Unavailable`] if the database cannot be opened or initialized.
    pub fn open(path: PathBuf) -> Result<Self, Error> {
        let connection =
            Connection::open_with_flags(&path, OPEN_FLAGS | OpenFlags::SQLITE_OPEN_CREATE)?;
        connection.busy_timeout(BUSY_TIMEOUT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(include_str!("../migrations/0001_workflow_keys.sql"))?;
        Ok(Self { path: path.into() })
    }

    /// Bind operations to an identity selected by the daemon.
    pub fn keyspace(&self, namespace_id: &str, workflow_id: &str) -> Keyspace {
        Keyspace {
            store: self.clone(),
            namespace_id: namespace_id.into(),
            workflow_id: workflow_id.into(),
        }
    }
}

/// A workflow's private keys. Operations never take a namespace or workflow ID.
#[derive(Clone)]
pub struct Keyspace {
    store: Store,
    namespace_id: String,
    workflow_id: String,
}

impl Keyspace {
    /// Read a value. A missing key returns `Ok(None)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidKey`] for an invalid key, or a storage error.
    pub async fn get(&self, key: String) -> Result<Option<Vec<u8>>, Error> {
        self.run(key, |connection, namespace, workflow, key| {
            connection
                .query_row(
                    "SELECT value FROM workflow_kv WHERE namespace_id = ?1 AND workflow_id = ?2 AND key = ?3",
                    params![namespace, workflow, key],
                    |row| row.get(0),
                )
                .optional()
        })
        .await
    }

    /// Create or replace a key's value. Empty values are valid.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid key, a value over 64 KiB, or a storage failure.
    pub async fn set(&self, key: String, value: Vec<u8>) -> Result<(), Error> {
        if value.len() > MAX_VALUE_BYTES {
            return Err(Error::ValueTooLarge);
        }
        self.run(key, move |connection, namespace, workflow, key| {
            connection.execute(
                "INSERT INTO workflow_kv (namespace_id, workflow_id, key, value) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (namespace_id, workflow_id, key) DO UPDATE SET value = excluded.value",
                params![namespace, workflow, key, value],
            )?;
            Ok(())
        })
        .await
    }

    /// Delete a key and return whether it existed.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidKey`] for an invalid key, or a storage error.
    pub async fn delete(&self, key: String) -> Result<bool, Error> {
        self.run(key, |connection, namespace, workflow, key| {
            let changed = connection.execute(
                "DELETE FROM workflow_kv WHERE namespace_id = ?1 AND workflow_id = ?2 AND key = ?3",
                params![namespace, workflow, key],
            )?;
            Ok(changed != 0)
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        key: String,
        operation: impl FnOnce(&Connection, &str, &str, &str) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, Error> {
        if key.is_empty() || key.len() > MAX_KEY_BYTES {
            return Err(Error::InvalidKey);
        }
        let keyspace = self.clone();
        tokio::task::spawn_blocking(move || {
            let connection = Connection::open_with_flags(&*keyspace.store.path, OPEN_FLAGS)?;
            connection.busy_timeout(BUSY_TIMEOUT)?;
            operation(
                &connection,
                &keyspace.namespace_id,
                &keyspace.workflow_id,
                &key,
            )
            .map_err(Error::from)
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }
}
