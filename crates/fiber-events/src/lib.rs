//! Durable, namespace-scoped event fan-out.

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidName,
    PayloadTooLarge,
    LeaseLost,
    Busy,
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
    pub fn open(path: PathBuf) -> Result<Self, Error> {
        let connection =
            Connection::open_with_flags(&path, OPEN_FLAGS | OpenFlags::SQLITE_OPEN_CREATE)?;
        connection.busy_timeout(BUSY_TIMEOUT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(include_str!("../migrations/0001_events.sql"))?;
        Ok(Self { path: path.into() })
    }

    /// Bind a publisher to a daemon-selected namespace and subscription snapshot.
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
                        "INSERT INTO event_deliveries (event_id, workflow_id) VALUES (?1, ?2)",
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

pub struct Subscription {
    store: Store,
    namespace: String,
    workflow: String,
    name: String,
}

impl Subscription {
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
    pub fn id(&self) -> &str {
        &self.0.id
    }

    pub fn name(&self) -> &str {
        &self.0.name
    }

    pub fn payload(&self) -> &[u8] {
        &self.0.payload
    }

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
    pub fn event(&self) -> &Event {
        &self.event
    }

    pub fn attempt(&self) -> u32 {
        self.attempt
    }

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
