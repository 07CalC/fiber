use std::fs;

use fiber_sqlite::{Database, Error, migrate};
use rusqlite::Connection;
use tempdir::TempDir;

#[tokio::test]
async fn applies_in_order_once_and_checks_history() {
    let temp = TempDir::new("fiber_sqlite_migrations").unwrap();
    let directory = temp.path().join("migrations");
    let database = temp.path().join("workflow.sqlite");
    fs::create_dir(&directory).unwrap();
    fs::write(
        directory.join("2_create.sql"),
        "CREATE TABLE reports (id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
    )
    .unwrap();
    let insert = directory.join("10_insert.sql");
    fs::write(&insert, "INSERT INTO reports VALUES (1, 'new')").unwrap();
    migrate(&database, &directory).unwrap();
    migrate(&database, &directory).unwrap();

    let guest = Database::new(database.clone());
    assert_eq!(
        guest
            .query("SELECT COUNT(*) FROM reports".into(), vec![])
            .await
            .unwrap()
            .rows,
        vec![vec![fiber_sqlite::Value::Integer(1)]],
    );
    for statement in [
        "DELETE FROM _fiber_migrations",
        "UPDATE _FIBER_MIGRATIONS SET name = 'unexpected'",
    ] {
        assert_eq!(
            guest.execute(statement.into(), vec![]).await.unwrap_err(),
            Error::Denied
        );
    }
    assert_eq!(
        guest
            .query("SELECT COUNT(*) FROM _fiber_migrations".into(), vec![])
            .await
            .unwrap_err(),
        Error::Denied
    );

    fs::write(&insert, "INSERT INTO reports VALUES (1, 'edited')").unwrap();
    let error = migrate(&database, &directory).unwrap_err();
    assert!(format!("{error:#}").contains("Applied migration '10_insert.sql' has changed"));
    fs::remove_file(insert).unwrap();
    let error = migrate(&database, &directory).unwrap_err();
    assert!(format!("{error:#}").contains("Applied migration '10_insert.sql' is missing"));
}

#[test]
fn a_failed_batch_rolls_back_and_can_be_retried() {
    let temp = TempDir::new("fiber_sqlite_migration_rollback").unwrap();
    let directory = temp.path().join("migrations");
    let database = temp.path().join("workflow.sqlite");
    fs::create_dir(&directory).unwrap();
    fs::write(
        directory.join("1_create.sql"),
        "CREATE TABLE reports (hits INTEGER)",
    )
    .unwrap();
    migrate(&database, &directory).unwrap();
    fs::write(
        directory.join("2_seed.sql"),
        "INSERT INTO reports VALUES (5)",
    )
    .unwrap();
    let update = directory.join("3_update.sql");
    fs::write(&update, "UPDATE reports SET hits = hits + 1; COMMIT;").unwrap();
    let error = migrate(&database, &directory).unwrap_err();
    assert!(format!("{error:#}").contains("Could not apply migration '3_update.sql'"));
    let connection = Connection::open(&database).unwrap();
    let count: i64 = connection
        .query_row("SELECT COUNT(*) FROM reports", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    let versions: i64 = connection
        .query_row("SELECT COUNT(*) FROM _fiber_migrations", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(versions, 1);

    fs::write(update, "UPDATE reports SET hits = hits + 1").unwrap();
    migrate(&database, &directory).unwrap();
    let hits: i64 = connection
        .query_row("SELECT hits FROM reports", [], |row| row.get(0))
        .unwrap();
    assert_eq!(hits, 6);
}
