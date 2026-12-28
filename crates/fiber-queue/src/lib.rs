//! Durable namespace queues with explicit, attempt-scoped delivery leases.

use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, params};

const MAX_DELIVERY_KEY_BYTES: usize = 128;
const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
const MAX_LEASE_MS: u128 = 86_400_000;
const BUSY_TIMEOUT: Duration = Duration::from_millis(250);
const OPEN_FLAGS: OpenFlags =
    OpenFlags::SQLITE_OPEN_READ_WRITE.union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidDeliveryKey,
    PayloadTooLarge,
    InvalidLease,
    LeaseLost,
    Busy,
    Unavailable,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidDeliveryKey => "Queue delivery key must be between 1 and 128 bytes",
            Self::PayloadTooLarge => "Queue payload exceeds 64 KiB",
            Self::InvalidLease => "Queue lease must be between 1 millisecond and 24 hours",
            Self::LeaseLost => "Queue delivery lease has expired or been acknowledged",
            Self::Busy => "Queue database is busy",
            Self::Unavailable => "Queue database unavailable",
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

/// The daemon-owned service database containing durable jobs.
#[derive(Clone)]
pub struct Store {
    path: Arc<Path>,
}

impl Store {
    /// Initialize the queue tables. Call this on a blocking worker.
    pub fn open(path: PathBuf) -> Result<Self, Error> {
        let connection =
            Connection::open_with_flags(&path, OPEN_FLAGS | OpenFlags::SQLITE_OPEN_CREATE)?;
        connection.busy_timeout(BUSY_TIMEOUT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(include_str!("../migrations/0001_jobs.sql"))?;
        Ok(Self { path: path.into() })
    }

    pub fn namespace(&self, namespace_id: &str) -> NamespaceQueue {
        NamespaceQueue {
            store: self.clone(),
            namespace_id: namespace_id.into(),
        }
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, Error> {
        let path = Arc::clone(&self.path);
        tokio::task::spawn_blocking(move || {
            let connection = Connection::open_with_flags(&*path, OPEN_FLAGS)?;
            connection.busy_timeout(BUSY_TIMEOUT)?;
            operation(&connection).map_err(Error::from)
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }
}

/// Enqueue jobs in a namespace selected by the daemon.
#[derive(Clone)]
pub struct NamespaceQueue {
    store: Store,
    namespace_id: String,
}

impl NamespaceQueue {
    pub async fn enqueue(&self, key: String, payload: Vec<u8>) -> Result<String, Error> {
        validate_key(&key)?;
        if payload.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::PayloadTooLarge);
        }

        let namespace = self.namespace_id.clone();
        self.store
            .run(move |connection| {
                connection.query_row(
                    "INSERT INTO queue_jobs (namespace_id, delivery_key, payload)
                     VALUES (?1, ?2, ?3) RETURNING id",
                    params![namespace, key, payload],
                    |row| row.get(0),
                )
            })
            .await
    }

    pub fn subscribe(&self, key: &str, lease: Duration) -> Result<Subscription, Error> {
        validate_key(key)?;
        let lease_ms = lease.as_millis();
        if !(1..=MAX_LEASE_MS).contains(&lease_ms) {
            return Err(Error::InvalidLease);
        }
        Ok(Subscription {
            queue: self.clone(),
            key: key.into(),
            lease_ms: lease_ms as i64,
        })
    }
}

/// A single namespace and delivery key from which to claim jobs.
pub struct Subscription {
    queue: NamespaceQueue,
    key: String,
    lease_ms: i64,
}

impl Subscription {
    pub async fn claim(&self) -> Result<Option<Delivery>, Error> {
        let namespace = self.queue.namespace_id.clone();
        let key = self.key.clone();
        let lease_ms = self.lease_ms;
        let job = self
            .queue
            .store
            .run(move |connection| {
                connection
                    .query_row(
                        "UPDATE queue_jobs
                         SET attempt = attempt + 1,
                             lease_until_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) + ?3
                         WHERE sequence = (
                             SELECT sequence FROM queue_jobs
                             WHERE namespace_id = ?1 AND delivery_key = ?2
                                   AND lease_until_ms <= CAST(unixepoch('subsec') * 1000 AS INTEGER)
                             ORDER BY sequence LIMIT 1
                         )
                         RETURNING id, attempt, payload",
                        params![namespace, key, lease_ms],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()
            })
            .await?;
        Ok(job.map(|(id, attempt, payload)| Delivery {
            queue: self.queue.clone(),
            id,
            attempt,
            payload,
            lease_ms,
        }))
    }
}

/// An owned handle for one delivery attempt. Dropping it leaves the lease intact.
pub struct Delivery {
    queue: NamespaceQueue,
    id: String,
    attempt: i64,
    payload: Vec<u8>,
    lease_ms: i64,
}

impl Delivery {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn attempt(&self) -> u64 {
        self.attempt as u64
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Remove the job only if this attempt still holds the lease.
    pub async fn ack(&self) -> Result<(), Error> {
        self.update(|connection, namespace, id, attempt| {
            connection.execute(
                "DELETE FROM queue_jobs
                 WHERE namespace_id = ?1 AND id = ?2 AND attempt = ?3
                       AND lease_until_ms > CAST(unixepoch('subsec') * 1000 AS INTEGER)",
                params![namespace, id, attempt],
            )
        })
        .await
    }

    /// Reset the active lease to its originally configured duration.
    pub async fn renew(&self) -> Result<(), Error> {
        let lease_ms = self.lease_ms;
        self.update(move |connection, namespace, id, attempt| {
            connection.execute(
                "UPDATE queue_jobs
                 SET lease_until_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) + ?4
                 WHERE namespace_id = ?1 AND id = ?2 AND attempt = ?3
                       AND lease_until_ms > CAST(unixepoch('subsec') * 1000 AS INTEGER)",
                params![namespace, id, attempt, lease_ms],
            )
        })
        .await
    }

    async fn update(
        &self,
        operation: impl FnOnce(&Connection, &str, &str, i64) -> rusqlite::Result<usize> + Send + 'static,
    ) -> Result<(), Error> {
        let namespace = self.queue.namespace_id.clone();
        let id = self.id.clone();
        let attempt = self.attempt;
        let changed = self
            .queue
            .store
            .run(move |connection| operation(connection, &namespace, &id, attempt))
            .await?;
        if changed == 0 {
            return Err(Error::LeaseLost);
        }
        Ok(())
    }
}

fn validate_key(key: &str) -> Result<(), Error> {
    if key.is_empty() || key.len() > MAX_DELIVERY_KEY_BYTES {
        return Err(Error::InvalidDeliveryKey);
    }
    Ok(())
}
