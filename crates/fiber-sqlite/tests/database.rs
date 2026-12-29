use fiber_sqlite::{Database, Error, Value};
use rusqlite::Connection;
use tempdir::TempDir;

#[test]
fn storage_failures_are_not_reported_as_invalid_sql() {
    use rusqlite::ffi::{self, SQLITE_CORRUPT, SQLITE_FULL, SQLITE_READONLY};

    for code in [SQLITE_CORRUPT, SQLITE_FULL, SQLITE_READONLY] {
        let sqlite_error = rusqlite::Error::SqliteFailure(ffi::Error::new(code), None);
        assert_eq!(Error::from(sqlite_error), Error::Unavailable);
    }
}

#[tokio::test]
async fn binds_values_and_keeps_queries_read_only() {
    let dir = TempDir::new("fiber_sqlite").unwrap();
    let path = dir.path().join("workflow.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch("CREATE TABLE inputs (value TEXT NOT NULL);")
        .unwrap();
    let database = Database::new(path);
    let text = "guest input '; DELETE FROM inputs; --";

    assert_eq!(
        database
            .execute(
                "INSERT INTO inputs VALUES (?1)".into(),
                vec![Value::Text(text.into())]
            )
            .await
            .unwrap(),
        1
    );
    assert!(matches!(
        database
            .query("DELETE FROM inputs RETURNING value".into(), vec![])
            .await,
        Err(Error::InvalidStatement)
    ));
    let result = database
        .query("SELECT value FROM inputs".into(), vec![])
        .await
        .unwrap();
    assert_eq!(result.columns, ["value"]);
    assert_eq!(result.rows, [vec![Value::Text(text.into())]]);
    let count = database
        .query("SELECT count(*) FROM inputs".into(), vec![])
        .await
        .unwrap();
    assert_eq!(count.rows, [vec![Value::Integer(1)]]);
}

#[tokio::test]
async fn denies_access_outside_the_provisioned_database() {
    let dir = TempDir::new("fiber_sqlite_scope").unwrap();
    let path = dir.path().join("workflow.sqlite");
    Connection::open(&path).unwrap();
    let database = Database::new(path);

    let outside = dir.path().join("other.sqlite");
    assert_eq!(
        database
            .execute(
                "ATTACH DATABASE ?1 AS other".into(),
                vec![Value::Text(outside.to_str().unwrap().into())]
            )
            .await,
        Err(Error::Denied)
    );
    assert!(!outside.exists());
    assert!(
        database
            .query("PRAGMA writable_schema".into(), vec![])
            .await
            .is_err()
    );
    assert!(
        database
            .query("SELECT load_extension('invalid')".into(), vec![])
            .await
            .is_err()
    );
    assert!(
        database
            .query("SELECT 1; SELECT 2".into(), vec![])
            .await
            .is_err()
    );
    assert!(matches!(
        Database::new(outside.clone())
            .query("SELECT 1".into(), vec![])
            .await,
        Err(Error::Unavailable)
    ));
    assert!(!outside.exists());
}

#[tokio::test]
async fn rejects_query_results_that_exceed_the_row_limit() {
    let dir = TempDir::new("fiber_sqlite_rows").unwrap();
    let path = dir.path().join("workflow.sqlite");
    Connection::open(&path).unwrap();
    let database = Database::new(path);

    let result = database
        .query(
            "WITH RECURSIVE numbers(n) AS (
                VALUES (1) UNION ALL SELECT n + 1 FROM numbers WHERE n < 1025
             ) SELECT n FROM numbers"
                .into(),
            vec![],
        )
        .await;
    assert!(matches!(result, Err(Error::LimitExceeded)));
}
