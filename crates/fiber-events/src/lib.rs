//! Durable, namespace-scoped event fan-out.
//!
//! Async operations require Tokio and use its blocking pool for SQLite.

use std::{
    collections::HashMap,
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior, params};

const MAX_NAME_BYTES: usize = 128;
const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
const MAX_ATTEMPTS: u32 = 3;
const LEASE_MS: i64 = 30_000;
const RETRY_MS: i64 = 1_000;
const BUSY_TIMEOUT: Duration = Duration::from_millis(250);
const OPEN_FLAGS: OpenFlags =
    OpenFlags::SQLITE_OPEN_READ_WRITE.union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

/// An event validation, lease, or storage failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The event name is empty or longer than 128 UTF-8 bytes.
    InvalidName,
    /// The payload exceeds 64 KiB.
    PayloadTooLarge,
    /// The delivery is expired, superseded, or already settled.
    LeaseLost,
    /// SQLite could not acquire a lock in time.
    Busy,
    /// The database could not be opened or the operation could not complete.
    Unavailable,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidName => "Event name must be between 1 and 128 bytes",
            Self::PayloadTooLarge => "Event payload exceeds 64 KiB",
            Self::LeaseLost => "Event delivery lease is no longer active",
            Self::Busy => "Event database is busy",
            Self::Unavailable => "Event database unavailable",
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

/// The daemon-owned service database containing events and delivery records.
#[derive(Clone)]
pub struct Store {
    path: Arc<Path>,
}

impl Store {
    /// Initialize the event tables. Call this on a blocking worker.
    ///
    /// # Errors
    ///
    /// Returns a storage error if the database cannot be opened or initialized.
    pub fn open(path: PathBuf) -> Result<Self, Error> {
        let connection =
            Connection::open_with_flags(&path, OPEN_FLAGS | OpenFlags::SQLITE_OPEN_CREATE)?;
        connection.busy_timeout(BUSY_TIMEOUT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(include_str!("../migrations/0001_events.sql"))?;
        Ok(Self { path: path.into() })
    }

    /// Bind a publisher to a daemon-selected namespace and subscription snapshot.
    ///
    /// `subscriptions` maps exact event names to workflow IDs. Each workflow
    /// receives at most one delivery for a published event.
    pub fn publisher(
        &self,
        namespace: &str,
        subscriptions: HashMap<String, Vec<String>>,
    ) -> Publisher {
        Publisher {
            store: self.clone(),
            namespace: namespace.into(),
            subscriptions: Arc::new(subscriptions),
        }
    }

    /// Read deliveries for one deployed workflow and its exact event name.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidName`] if the event name is outside its supported length.
    pub fn subscribe(
        &self,
        namespace: &str,
        workflow: &str,
        name: &str,
    ) -> Result<Subscription, Error> {
        validate_name(name)?;
        Ok(Subscription {
            store: self.clone(),
            namespace: namespace.into(),
            workflow: workflow.into(),
            name: name.into(),
        })
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, Error> {
        let path = Arc::clone(&self.path);
        tokio::task::spawn_blocking(move || {
            let mut connection = Connection::open_with_flags(&*path, OPEN_FLAGS)?;
            connection.busy_timeout(BUSY_TIMEOUT)?;
            connection.pragma_update(None, "foreign_keys", true)?;
            operation(&mut connection).map_err(Error::from)
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }
}

/// Publish to the subscribers for an event name in this namespace.
#[derive(Clone)]
pub struct Publisher {
    store: Store,
    namespace: String,
    subscriptions: Arc<HashMap<String, Vec<String>>>,
}

impl Publisher {
    /// Atomically store an event and its matching deliveries, returning the event ID.
    /// An event with no subscribers is still stored; later subscribers do not receive it.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid name, a payload over 64 KiB, or a storage
    /// failure. Failed inserts do not leave partial deliveries.
    pub async fn publish(&self, name: String, payload: Vec<u8>) -> Result<String, Error> {
        validate_name(&name)?;
        if payload.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::PayloadTooLarge);
        }

        let namespace = self.namespace.clone();
        let subscriptions = Arc::clone(&self.subscriptions);
        self.store
            .run(move |connection| {
                let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let id: String = tx.query_row(
                    "INSERT INTO published_events (namespace_id, name, payload)
                     VALUES (?1, ?2, ?3) RETURNING id",
                    params![namespace, name, payload],
                    |row| row.get(0),
                )?;
                if let Some(workflows) = subscriptions.get(&name) {
                    let mut insert = tx.prepare(
                        "INSERT INTO event_deliveries (event_id, workflow_id) VALUES (?1, ?2)
                         ON CONFLICT (event_id, workflow_id) DO NOTHING",
                    )?;
                    for workflow in workflows {
                        insert.execute(params![id, workflow])?;
                    }
                }
                tx.commit()?;
                Ok(id)
            })
            .await
    }
}

/// Deliveries for one namespace, workflow, and event name.
pub struct Subscription {
    store: Store,
    namespace: String,
    workflow: String,
    name: String,
}

impl Subscription {
    /// Claim the oldest available delivery for this subscriber, or `Ok(None)`.
    /// An abandoned claim may retry after its 30-second lease, up to three attempts.
    ///
    /// # Errors
    ///
    /// Returns a storage error if the claim cannot be completed.
    pub async fn claim(&self) -> Result<Option<Delivery>, Error> {
        let namespace = self.namespace.clone();
        let workflow = self.workflow.clone();
        let name = self.name.clone();
        let claimed = self.store.run(move |connection| {
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute(
                "UPDATE event_deliveries SET status = 'failed'
                 WHERE workflow_id = ?1 AND status = 'leased' AND attempt >= ?4
                   AND available_at_ms <= CAST(unixepoch('subsec') * 1000 AS INTEGER)
                   AND event_id IN (SELECT id FROM published_events WHERE namespace_id = ?2 AND name = ?3)",
                params![workflow, namespace, name, MAX_ATTEMPTS],
            )?;
            let delivery = tx.query_row(
                "UPDATE event_deliveries
                 SET status = 'leased', attempt = attempt + 1,
                     available_at_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) + ?5
                 WHERE rowid = (
                     SELECT d.rowid FROM event_deliveries d
                     JOIN published_events e ON e.id = d.event_id
                     WHERE d.workflow_id = ?1 AND e.namespace_id = ?2 AND e.name = ?3
                       AND d.status IN ('pending', 'leased') AND d.attempt < ?4
                       AND d.available_at_ms <= CAST(unixepoch('subsec') * 1000 AS INTEGER)
                     ORDER BY e.sequence LIMIT 1
                 )
                 RETURNING event_id, attempt",
                params![workflow, namespace, name, MAX_ATTEMPTS, LEASE_MS],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?)),
            ).optional()?;
            let claimed = if let Some((id, attempt)) = delivery {
                let data = tx.query_row(
                    "SELECT name, payload, published_at_ms FROM published_events WHERE id = ?1",
                    [&id],
                    |row| Ok(EventData {
                        id: id.clone(),
                        name: row.get(0)?,
                        payload: row.get(1)?,
                        published_at_ms: row.get(2)?,
                    }),
                )?;
                Some((Event(Arc::new(data)), attempt))
            } else {
                None
            };
            tx.commit()?;
            Ok(claimed)
        }).await?;
        Ok(claimed.map(|(event, attempt)| Delivery {
            store: self.store.clone(),
            workflow: self.workflow.clone(),
            event,
            attempt,
        }))
    }
}

/// Immutable event data passed to a guest. It carries no acknowledgement rights.
#[derive(Clone)]
pub struct Event(Arc<EventData>);

struct EventData {
    id: String,
    name: String,
    payload: Vec<u8>,
    published_at_ms: i64,
}

impl Event {
    /// Stable event ID shared across subscribers and delivery attempts.
    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// The exact event name supplied by the publisher.
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// The original payload bytes.
    pub fn payload(&self) -> &[u8] {
        &self.0.payload
    }

    /// Unix timestamp in milliseconds when the event was stored.
    pub fn published_at_ms(&self) -> i64 {
        self.0.published_at_ms
    }
}

/// One leased attempt for one subscriber. The daemon owns its acknowledgement.
pub struct Delivery {
    store: Store,
    workflow: String,
    event: Event,
    attempt: u32,
}

impl Delivery {
    /// The immutable event carried by this delivery.
    pub fn event(&self) -> &Event {
        &self.event
    }

    /// One-based attempt number for this subscriber.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Acknowledge the delivery when the handler starts. A later failure does
    /// not make it eligible for redelivery.
    ///
    /// # Errors
    ///
    /// Returns [`Error::LeaseLost`] if this attempt is no longer active, or a
    /// storage error.
    pub async fn mark_started(&self) -> Result<(), Error> {
        self.update(|connection, id, workflow, attempt| {
            connection.execute(
                "UPDATE event_deliveries SET status = 'started'
                 WHERE event_id = ?1 AND workflow_id = ?2 AND attempt = ?3 AND status = 'leased'
                   AND available_at_ms > CAST(unixepoch('subsec') * 1000 AS INTEGER)",
                params![id, workflow, attempt],
            )
        })
        .await
    }

    /// Record a failure to start. Retry after one second, or mark the delivery
    /// failed after the third attempt.
    ///
    /// # Errors
    ///
    /// Returns [`Error::LeaseLost`] if this attempt is no longer active, or a
    /// storage error.
    pub async fn retry_start(&self) -> Result<(), Error> {
        self.update(|connection, id, workflow, attempt| {
            connection.execute(
                "UPDATE event_deliveries
                 SET status = CASE WHEN attempt >= ?4 THEN 'failed' ELSE 'pending' END,
                     available_at_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER) + ?5
                 WHERE event_id = ?1 AND workflow_id = ?2 AND attempt = ?3 AND status = 'leased'
                   AND available_at_ms > CAST(unixepoch('subsec') * 1000 AS INTEGER)",
                params![id, workflow, attempt, MAX_ATTEMPTS, RETRY_MS],
            )
        })
        .await
    }

    async fn update(
        &self,
        operation: impl FnOnce(&Connection, &str, &str, u32) -> rusqlite::Result<usize> + Send + 'static,
    ) -> Result<(), Error> {
        let id = self.event.id().to_owned();
        let workflow = self.workflow.clone();
        let attempt = self.attempt;
        let changed = self
            .store
            .run(move |connection| operation(connection, &id, &workflow, attempt))
            .await?;
        if changed == 0 {
            return Err(Error::LeaseLost);
        }
        Ok(())
    }
}

fn validate_name(name: &str) -> Result<(), Error> {
    if name.is_empty() || name.len() > MAX_NAME_BYTES {
        return Err(Error::InvalidName);
    }
    Ok(())
}
