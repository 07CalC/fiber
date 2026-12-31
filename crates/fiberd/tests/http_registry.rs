use std::{path::Path, process::Command, time::Duration};

use fiberd::{HttpRegistry, migrate_master_database, serve_deployments};
use rusqlite::{Connection, ErrorCode, params};
use tempdir::TempDir;

const SCHEMA: &str = include_str!("../migrations/0001_http_registry.sql");
const DEPLOYMENTS: &str = include_str!("fixtures/deployed_http.sql");

#[test]
fn daemon_help_does_not_open_a_registry_or_create_logs() {
    let dir = TempDir::new("fiberd_help").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_fiberd"))
        .current_dir(dir.path())
        .arg("--help")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("Usage: fiberd"));
    assert!(!dir.path().join("logs").exists());
}

fn seed(path: &Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    migrate_master_database(&connection).unwrap();
    connection.execute_batch(DEPLOYMENTS).unwrap();
    connection
}

fn environment_pairs(environment: &[(String, String)]) -> Vec<(&str, &str)> {
    environment
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect()
}

#[tokio::test]
async fn resolves_exact_paths_to_namespace_scoped_deployments() {
    let dir = TempDir::new("fiberd_registry").unwrap();
    let database_path = dir.path().join("master.sqlite");
    seed(&database_path);

    let registry = HttpRegistry::load(&database_path).await.unwrap();
    let alpha = registry.resolve("/alpha").unwrap();
    let beta = registry.resolve("/beta").unwrap();

    assert_eq!(alpha.workflow.workflow_id, beta.workflow.workflow_id);
    assert_eq!(alpha.workflow.namespace_id, "alpha");
    assert_eq!(alpha.namespace.id, "alpha");
    assert_eq!(alpha.namespace.name, "Alpha Team");
    assert_eq!(alpha.workflow.component_path, Path::new("/alpha/echo.wasm"));
    assert_eq!(alpha.workflow.working_directory, Path::new("/alpha/files"));
    assert_eq!(
        alpha.workflow.database_path,
        Path::new("/alpha/workflow.sqlite")
    );
    assert_eq!(environment_pairs(alpha.environment), [("LABEL", "first")]);
    assert_eq!(beta.workflow.namespace_id, "beta");
    assert_eq!(beta.namespace.name, "Beta Team");
    assert_eq!(beta.workflow.working_directory, Path::new("/beta/files"));
    assert_eq!(
        beta.workflow.database_path,
        Path::new("/beta/workflow.sqlite")
    );
    assert_eq!(
        environment_pairs(beta.environment),
        [("BETA_ONLY", "private to beta"), ("LABEL", "second")]
    );
    assert!(registry.resolve("/unknown").is_none());
    assert!(registry.resolve("/alpha/").is_none());
    assert_eq!(registry.namespace("empty").unwrap().name, "No Routes Yet");
}

#[tokio::test]
async fn adding_namespace_names_preserves_deployed_state() {
    let dir = TempDir::new("fiberd_namespace_migration").unwrap();
    let database_path = dir.path().join("master.sqlite");
    let connection = Connection::open(&database_path).unwrap();
    connection.execute_batch(SCHEMA).unwrap();
    connection
        .execute_batch(
            "INSERT INTO namespaces (id) VALUES ('alpha');
             INSERT INTO namespace_environment VALUES ('alpha', 'LABEL', 'first');
             INSERT INTO http_workflows VALUES (
                 'alpha', 'echo', 'v1', '/alpha',
                 '/alpha/echo.wasm', '/alpha/files', '/alpha/workflow.sqlite'
             );",
        )
        .unwrap();

    migrate_master_database(&connection).unwrap();
    let registry = HttpRegistry::load(&database_path).await.unwrap();
    let route = registry.resolve("/alpha").unwrap();

    assert_eq!(route.namespace.name, "alpha");
    assert_eq!(route.workflow.workflow_id, "echo");
    assert!(!route.workflow.sqlite_enabled);
    assert!(!route.workflow.kv_enabled);
    assert!(!route.workflow.queue_enabled);
    assert!(!route.workflow.events_enabled);
    assert_eq!(environment_pairs(route.environment), [("LABEL", "first")]);
    let violations: i64 = connection
        .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(violations, 0);

    let error = connection
        .execute("UPDATE namespaces SET name = '   ' WHERE id = 'alpha'", [])
        .unwrap_err();
    assert_eq!(
        error.sqlite_error_code(),
        Some(ErrorCode::ConstraintViolation)
    );
}

#[test]
fn failed_migration_restores_connection_for_retry() {
    let connection = Connection::open_in_memory().unwrap();
    connection.execute_batch(SCHEMA).unwrap();
    connection
        .execute_batch("CREATE TABLE namespaces_with_names (id TEXT);")
        .unwrap();

    let error = migrate_master_database(&connection).unwrap_err();
    assert!(error.to_string().contains("migration 0002"), "{error}");
    assert!(connection.is_autocommit());
    let foreign_keys: bool = connection
        .pragma_query_value(None, "foreign_keys", |row| row.get(0))
        .unwrap();
    assert!(foreign_keys);
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 1);

    connection
        .execute_batch("DROP TABLE namespaces_with_names;")
        .unwrap();
    migrate_master_database(&connection).unwrap();
}

#[test]
fn migrations_do_not_close_a_callers_transaction() {
    let mut connection = Connection::open_in_memory().unwrap();
    let transaction = connection.transaction().unwrap();
    let error = migrate_master_database(&transaction).unwrap_err();
    assert!(
        error.to_string().contains("outside a transaction"),
        "{error}"
    );
    assert!(!transaction.is_autocommit());
    transaction.rollback().unwrap();
    migrate_master_database(&connection).unwrap();
}

#[test]
fn rejects_duplicate_paths_across_namespaces() {
    let dir = TempDir::new("fiberd_duplicate_route").unwrap();
    let connection = seed(&dir.path().join("master.sqlite"));
    let error = connection
        .execute(
            "UPDATE workflows SET route_path = '/alpha' WHERE namespace_id = 'beta'",
            [],
        )
        .unwrap_err();

    assert_eq!(
        error.sqlite_error_code(),
        Some(ErrorCode::ConstraintViolation)
    );
}

#[test]
fn requires_exactly_one_trigger() {
    let dir = TempDir::new("fiberd_trigger_constraint").unwrap();
    let connection = seed(&dir.path().join("master.sqlite"));
    for sql in [
        "UPDATE workflows SET cron_expression = '* * * * *' WHERE namespace_id = 'alpha'",
        "UPDATE workflows SET queue_key = 'reports' WHERE namespace_id = 'alpha'",
        "UPDATE workflows SET event_name = 'report' WHERE namespace_id = 'alpha'",
        "UPDATE workflows SET route_path = NULL WHERE namespace_id = 'alpha'",
    ] {
        let error = connection.execute(sql, []).unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(ErrorCode::ConstraintViolation)
        );
    }
}

#[test]
fn allows_one_queue_subscriber_per_namespace_and_delivery_key() {
    let dir = TempDir::new("fiberd_queue_subscription").unwrap();
    let connection = seed(&dir.path().join("master.sqlite"));
    connection
        .execute_batch("UPDATE workflows SET route_path = NULL, queue_key = 'reports';")
        .unwrap();

    let duplicate = connection.execute(
        "INSERT INTO workflows (
             namespace_id, workflow_id, revision, queue_key,
             component_path, working_directory, database_path
         )
         SELECT namespace_id, 'another', revision, queue_key,
                component_path, working_directory, database_path
         FROM workflows WHERE namespace_id = 'alpha'",
        [],
    );
    assert_eq!(
        duplicate.unwrap_err().sqlite_error_code(),
        Some(ErrorCode::ConstraintViolation),
    );
}

#[tokio::test]
async fn queue_concurrency_defaults_to_one_before_and_after_migration() {
    let dir = TempDir::new("fiberd_queue_concurrency_migration").unwrap();
    let database_path = dir.path().join("master.sqlite");
    let connection = seed(&database_path);
    connection
        .execute_batch(
            "DROP TABLE deployment_status;
             DROP TABLE deployment_releases;
             DROP TABLE workflow_environment;
             ALTER TABLE namespaces DROP COLUMN description;
             ALTER TABLE workflows DROP COLUMN name;
             ALTER TABLE workflows DROP COLUMN description;
             ALTER TABLE workflows DROP COLUMN memory_bytes;
             ALTER TABLE workflows DROP COLUMN timeout_ms;
             ALTER TABLE workflows DROP COLUMN sqlite_migrations_path;
             ALTER TABLE namespaces DROP COLUMN disable_logs;
             ALTER TABLE workflows DROP COLUMN disable_logs;
             ALTER TABLE workflows DROP COLUMN queue_concurrency;
             PRAGMA user_version = 7;
             UPDATE workflows SET route_path = NULL, queue_key = 'reports'
             WHERE namespace_id = 'alpha';",
        )
        .unwrap();

    let old = HttpRegistry::load(&database_path).await.unwrap();
    assert!(!old.logs_disabled());
    assert_eq!(old.queue_concurrency("alpha", "reports"), Some(1));
    assert_eq!(old.queue_concurrency("beta", "reports"), None);

    migrate_master_database(&connection).unwrap();
    let migrated = HttpRegistry::load(&database_path).await.unwrap();
    assert_eq!(migrated.queue_concurrency("alpha", "reports"), Some(1));
    for sql in [
        "UPDATE workflows SET queue_concurrency = 0 WHERE namespace_id = 'alpha'",
        "UPDATE workflows SET queue_concurrency = 17 WHERE namespace_id = 'alpha'",
        "UPDATE workflows SET queue_concurrency = 2 WHERE namespace_id = 'beta'",
    ] {
        assert_eq!(
            connection.execute(sql, []).unwrap_err().sqlite_error_code(),
            Some(ErrorCode::ConstraintViolation)
        );
    }
}

#[tokio::test]
async fn existing_snapshot_does_not_change_on_deployment() {
    let dir = TempDir::new("fiberd_deployment").unwrap();
    let database_path = dir.path().join("master.sqlite");
    let connection = seed(&database_path);
    let initial = HttpRegistry::load(&database_path).await.unwrap();
    connection
        .execute_batch(
            "BEGIN;
             UPDATE workflows SET revision = 'v2' WHERE namespace_id = 'alpha';
             UPDATE namespaces SET name = 'Renamed Alpha' WHERE id = 'alpha';
             COMMIT;",
        )
        .unwrap();

    let updated = HttpRegistry::load(&database_path).await.unwrap();
    let before = initial.resolve("/alpha").unwrap();
    let after = updated.resolve("/alpha").unwrap();
    assert_eq!(before.workflow.revision, "v1");
    assert_eq!(after.workflow.revision, "v2");
    assert_eq!(before.namespace.id, after.namespace.id);
    assert_eq!(before.namespace.name, "Alpha Team");
    assert_eq!(after.namespace.name, "Renamed Alpha");
}

#[tokio::test]
async fn rejects_an_uninitialized_master_database() {
    let dir = TempDir::new("fiberd_uninitialized_registry").unwrap();
    let database_path = dir.path().join("master.sqlite");
    Connection::open(&database_path).unwrap();

    let result = HttpRegistry::load(&database_path).await;
    let error = result
        .err()
        .expect("uninitialized database should fail to load");
    assert!(format!("{error:#}").contains("Unsupported master database schema version 0"));
}

#[tokio::test]
async fn daemon_starts_on_v12_registry_and_records_status_before_migration() {
    let dir = TempDir::new("fiberd_v12_daemon").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    migrate_master_database(&connection).unwrap();
    let registry_path = master.canonicalize().unwrap();
    connection
        .execute_batch(
            "ALTER TABLE deployment_releases DROP COLUMN activation_error;
             ALTER TABLE deployment_releases DROP COLUMN activation_outcome;
             PRAGMA user_version = 12;",
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO deployment_releases (id, namespace_id, registry_path)
             VALUES ('legacy-release', 'alpha', ?1)",
            params![registry_path.to_str().unwrap()],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE deployment_status SET desired_id = 'legacy-release'",
            [],
        )
        .unwrap();
    drop(connection);

    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let daemon_master = master.clone();
    let task = tokio::spawn(async move {
        serve_deployments(&daemon_master, "127.0.0.1:0".parse().unwrap(), async {
            let _ = stopped.await;
        })
        .await
    });
    let status = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let status = fiberd::deployment::status(&master).unwrap();
            if status
                .serving
                .as_ref()
                .is_some_and(|release| release.id == "legacy-release")
            {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("daemon did not record its version 12 activation status");
    assert_eq!(status.desired.unwrap().id, "legacy-release");
    assert!(status.activation_error.is_none());
    shutdown.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let connection = Connection::open(&master).unwrap();
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 12);
    let outcomes: i64 = connection
        .query_row(
            "SELECT count(*) FROM pragma_table_info('deployment_releases')
             WHERE name IN ('activation_outcome', 'activation_error')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(outcomes, 0);
}
