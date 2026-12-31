//! Parameterized SQL against a pre-provisioned workflow database.

mod migrations;

use std::{
    fmt,
    path::PathBuf,
    time::{Duration, Instant},
};

use rusqlite::{
    Connection, ErrorCode, OpenFlags,
    config::DbConfig,
    hooks::{AuthAction, AuthContext, Authorization},
    limits::Limit,
    params_from_iter,
    types::{Value as SqlValue, ValueRef},
};

use migrations::is_history_table;
pub use migrations::{migrate, pending_migrations};

const MAX_BYTES: i32 = 1024 * 1024;
const MAX_ROWS: usize = 1024;
const STATEMENT_TIMEOUT: Duration = Duration::from_millis(250);

/// A parameter or result value in the workflow SQLite interface.
#[derive(Debug, PartialEq)]
pub enum Value {
    /// SQL `NULL`.
    Null,
    /// A signed 64-bit integer.
    Integer(i64),
    /// A double-precision floating-point number.
    Real(f64),
    /// UTF-8 text.
    Text(String),
    /// Binary data.
    Blob(Vec<u8>),
}

/// Rows and column names from a read-only statement.
#[derive(Debug)]
pub struct QueryResult {
    /// Result column names in SQL order.
    pub columns: Vec<String>,
    /// Each row has one value per column, in the same order.
    pub rows: Vec<Vec<Value>>,
}

/// A statement, policy, or database failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The workflow's SQLite policy denied the operation.
    Denied,
    /// The SQL, bound parameters, or result could not be used by this API.
    InvalidStatement,
    /// SQLite could not acquire a lock in time.
    Busy,
    /// The statement exceeded a reported size, result, or time limit.
    LimitExceeded,
    /// The database could not be opened or accessed reliably.
    Unavailable,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Denied => "SQLite operation denied",
            Self::InvalidStatement => "Invalid SQLite statement or parameters",
            Self::Busy => "Workflow database is busy",
            Self::LimitExceeded => "SQLite operation exceeded its limits",
            Self::Unavailable => "Workflow database unavailable",
        })
    }
}

impl std::error::Error for Error {}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        match error.sqlite_error_code() {
            Some(ErrorCode::AuthorizationForStatementDenied) => Self::Denied,
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => Self::Busy,
            Some(ErrorCode::TooBig | ErrorCode::OperationInterrupted) => Self::LimitExceeded,
            Some(
                ErrorCode::CannotOpen
                | ErrorCode::NotADatabase
                | ErrorCode::SystemIoFailure
                | ErrorCode::DatabaseCorrupt
                | ErrorCode::DiskFull
                | ErrorCode::ReadOnly
                | ErrorCode::PermissionDenied
                | ErrorCode::OutOfMemory,
            ) => Self::Unavailable,
            _ => Self::InvalidStatement,
        }
    }
}

/// A database chosen by the host, never by a guest statement or path.
#[derive(Clone)]
pub struct Database {
    path: PathBuf,
}

impl Database {
    /// Create a handle to an already provisioned SQLite file. The file is
    /// opened on demand; this does not create a database.
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    /// Run a parameterized statement that does not return rows and return its
    /// affected-row count. Requires Tokio.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid parameters, unauthorized operations, or
    /// storage or execution failures.
    pub async fn execute(&self, sql: String, parameters: Vec<Value>) -> Result<u64, Error> {
        self.run(sql, parameters, |connection, sql, parameters| {
            let mut statement = connection.prepare(sql)?;
            if statement.column_count() != 0 {
                return Err(Error::InvalidStatement);
            }
            let changes = statement.execute(params_from_iter(parameters))?;
            Ok(changes as u64)
        })
        .await
    }

    /// Run a read-only parameterized statement that returns rows. Results are
    /// limited to 1024 rows and approximately 1 MiB of column names and values.
    /// Requires Tokio.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid parameters, a non-read-only or unauthorized
    /// statement, exceeded limits, or storage or execution failures.
    pub async fn query(&self, sql: String, parameters: Vec<Value>) -> Result<QueryResult, Error> {
        self.run(sql, parameters, |connection, sql, parameters| {
            let mut statement = connection.prepare(sql)?;
            if !statement.readonly() || statement.column_count() == 0 {
                return Err(Error::InvalidStatement);
            }
            let columns: Vec<_> = statement.column_names().map(str::to_owned).collect();
            let mut bytes = columns.iter().map(String::len).sum::<usize>();
            if bytes > MAX_BYTES as usize {
                return Err(Error::LimitExceeded);
            }
            let mut cursor = statement.query(params_from_iter(parameters))?;
            let mut rows = Vec::new();
            while let Some(row) = cursor.next()? {
                if rows.len() == MAX_ROWS {
                    return Err(Error::LimitExceeded);
                }
                let mut values = Vec::with_capacity(columns.len());
                for index in 0..columns.len() {
                    let value = row.get_ref(index)?;
                    bytes += match value {
                        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes.len(),
                        _ => 8,
                    };
                    if bytes > MAX_BYTES as usize {
                        return Err(Error::LimitExceeded);
                    }
                    values.push(match value {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(value) => Value::Integer(value),
                        ValueRef::Real(value) => Value::Real(value),
                        ValueRef::Text(value) => Value::Text(
                            std::str::from_utf8(value)
                                .map_err(|_| Error::InvalidStatement)?
                                .into(),
                        ),
                        ValueRef::Blob(value) => Value::Blob(value.into()),
                    });
                }
                rows.push(values);
            }
            Ok(QueryResult { columns, rows })
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        sql: String,
        parameters: Vec<Value>,
        operation: impl FnOnce(&Connection, &str, Vec<SqlValue>) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let mut connection = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )
            .map_err(|_| Error::Unavailable)?;
            connection.busy_timeout(STATEMENT_TIMEOUT)?;
            connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
            connection.set_db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false)?;
            connection.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY, true)?;
            connection.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
            connection.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, 16 * 1024)?;
            connection.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_BYTES)?;
            connection.set_limit(Limit::SQLITE_LIMIT_COLUMN, 64)?;
            let deadline = Instant::now() + STATEMENT_TIMEOUT;
            connection.progress_handler(1000, Some(move || Instant::now() >= deadline))?;
            connection.authorizer(Some(authorize))?;

            let parameters = parameters
                .into_iter()
                .map(|value| match value {
                    Value::Null => SqlValue::Null,
                    Value::Integer(value) => SqlValue::Integer(value),
                    Value::Real(value) => SqlValue::Real(value),
                    Value::Text(value) => SqlValue::Text(value),
                    Value::Blob(value) => SqlValue::Blob(value),
                })
                .collect();
            operation(&connection, &sql, parameters)
        })
        .await
        .map_err(|_| Error::Unavailable)?
    }
}

fn authorize(context: AuthContext<'_>) -> Authorization {
    use AuthAction::*;

    match context.action {
        Read { table_name, .. }
        | Insert { table_name }
        | Update { table_name, .. }
        | Delete { table_name }
            if is_history_table(table_name) =>
        {
            Authorization::Deny
        }
        Read { .. } | Insert { .. } | Update { .. } | Delete { .. }
            if context.database_name == Some("main") =>
        {
            Authorization::Allow
        }
        // SQLite reports COUNT(*) as a table read with no column or schema.
        Read {
            column_name: "", ..
        } if context.database_name.is_none() => Authorization::Allow,
        Select | Recursive => Authorization::Allow,
        Function {
            function_name:
                "abs" | "avg" | "coalesce" | "count" | "ifnull" | "length" | "lower" | "max" | "min"
                | "nullif" | "round" | "substr" | "sum" | "total" | "upper",
        } => Authorization::Allow,
        _ => Authorization::Deny,
    }
}
