//! Durable namespace queues with explicit, attempt-scoped delivery leases.
//!
//! Async queue operations require Tokio and use its blocking pool for SQLite.

use std::{
    fmt, fs, io,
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

/// A queue validation, lease, or storage failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The delivery key is empty or longer than 128 UTF-8 bytes.
    InvalidDeliveryKey,
    /// The payload exceeds 64 KiB.
    PayloadTooLarge,
    /// The lease is outside the supported range of 1 ms to 24 hours.
    InvalidLease,
    /// This attempt no longer owns the active lease.
    LeaseLost,
    /// SQLite could not acquire a lock in time.
    Busy,
    /// The database could not be opened or the operation could not complete.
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

/// A snapshot of an outstanding queue job without its payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobInfo {
    /// The key used to select a consumer in the namespace.
    pub key: String,
    /// Number of times the job has been claimed, initially zero.
    pub attempt: u64,
    /// Delivery state at the time of the read.
    pub state: JobState,
}

/// A delivery state inferred from the current job record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    /// The job has never been claimed.
    Pending,
    /// A delivery attempt still holds the lease.
    Leased {
        /// Time until the lease expires unless it is renewed or acknowledged first.
        remaining: Duration,
    },
    /// The previous lease expired and a consumer can claim the job again.
    ReadyToRetry,
}

/// Read an outstanding job by ID and namespace without initializing the queue
/// or claiming the job. Call this on a blocking worker.
///
/// Returns `Ok(None)` if the database, queue table, or job does not exist.
/// Acknowledged jobs are removed, so their IDs also return `Ok(None)`.
///
/// # Errors
///
/// Returns [`Error::Busy`] on lock contention or [`Error::Unavailable`] if the
/// database could not be inspected.
pub fn inspect_job(path: &Path, namespace_id: &str, id: &str) -> Result<Option<JobInfo>, Error> {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(Error::Unavailable),
    }
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    connection.busy_timeout(BUSY_TIMEOUT)?;
    let has_queue: bool = connection.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'queue_jobs')",
        [],
        |row| row.get(0),
    )?;
    if !has_queue {
        return Ok(None);
    }
    connection
        .query_row(
            "SELECT delivery_key, attempt,
                    lease_until_ms - CAST(unixepoch('subsec') * 1000 AS INTEGER)
             FROM queue_jobs WHERE namespace_id = ?1 AND id = ?2",
            params![namespace_id, id],
            |row| {
                let attempt: i64 = row.get(1)?;
                let remaining_ms: i64 = row.get(2)?;
                let state = match (remaining_ms, attempt) {
                    (remaining_ms, _) if remaining_ms > 0 => JobState::Leased {
                        remaining: Duration::from_millis(remaining_ms as u64),
                    },
                    (_, 0) => JobState::Pending,
                    _ => JobState::ReadyToRetry,
                };
                Ok(JobInfo {
                    key: row.get(0)?,
                    attempt: attempt as u64,
                    state,
                })
            },
        )
        .optional()
        .map_err(Error::from)
}

/// The daemon-owned service database containing durable jobs.
#[derive(Clone)]
pub struct Store {
    path: Arc<Path>,
}

impl Store {
    /// Initialize the queue tables. Call this on a blocking worker.
    ///
    /// # Errors
    ///
    /// Returns a storage error if the database cannot be opened or initialized.
    pub fn open(path: PathBuf) -> Result<Self, Error> {
        let connection =
            Connection::open_with_flags(&path, OPEN_FLAGS | OpenFlags::SQLITE_OPEN_CREATE)?;
        connection.busy_timeout(BUSY_TIMEOUT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(include_str!("../migrations/0001_jobs.sql"))?;
        Ok(Self { path: path.into() })
    }

    /// Scope publishing and subscriptions to a host-selected namespace ID.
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
    /// Save a job and return its stable ID, even if no consumer is deployed.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid key, a payload over 64 KiB, or a storage
    /// failure.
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

    /// Create a handle for claiming jobs of this delivery key.
    ///
    /// Lease durations are rounded down to whole milliseconds.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidDeliveryKey`] or [`Error::InvalidLease`] if
    /// the corresponding argument is outside its supported range.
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
    /// Atomically lease the oldest available matching job, or return `Ok(None)`.
    /// Jobs with expired leases can be claimed again.
    ///
    /// # Errors
    ///
    /// Returns a storage error if the claim cannot be completed.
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
    /// Stable job ID shared by all delivery attempts.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// One-based attempt number, incremented on every claim.
    pub fn attempt(&self) -> u64 {
        self.attempt as u64
    }

    /// The original bytes supplied by the producer.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Remove the job only if this attempt still holds the lease.
    ///
    /// # Errors
    ///
    /// Returns [`Error::LeaseLost`] for an expired, superseded, or already
    /// acknowledged attempt, or a storage error.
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
    ///
    /// # Errors
    ///
    /// Returns [`Error::LeaseLost`] if this attempt no longer owns the lease,
    /// or a storage error.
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
