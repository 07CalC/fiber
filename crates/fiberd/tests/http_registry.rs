use std::path::Path;

use fiberd::HttpRegistry;
use rusqlite::{Connection, ErrorCode};
use tempdir::TempDir;

const SCHEMA: &str = include_str!("../migrations/0001_http_registry.sql");
const NAMESPACE_NAMES: &str = include_str!("../migrations/0002_namespace_names.sql");
const WORKFLOW_SQLITE: &str = include_str!("../migrations/0003_workflow_sqlite.sql");
const WORKFLOW_KV: &str = include_str!("../migrations/0004_workflow_kv.sql");
const WORKFLOW_CRON: &str = include_str!("../migrations/0005_cron_workflows.sql");
const WORKFLOW_QUEUE: &str = include_str!("../migrations/0006_queue_workflows.sql");
const WORKFLOW_EVENTS: &str = include_str!("../migrations/0007_event_workflows.sql");
const DEPLOYMENTS: &str = include_str!("fixtures/deployed_http.sql");

fn seed(path: &Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    connection.execute_batch(SCHEMA).unwrap();
    connection.execute_batch(NAMESPACE_NAMES).unwrap();
    connection.execute_batch(WORKFLOW_SQLITE).unwrap();
    connection.execute_batch(WORKFLOW_KV).unwrap();
    connection.execute_batch(WORKFLOW_CRON).unwrap();
    connection.execute_batch(WORKFLOW_QUEUE).unwrap();
    connection.execute_batch(WORKFLOW_EVENTS).unwrap();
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

    connection.execute_batch(NAMESPACE_NAMES).unwrap();
    connection.execute_batch(WORKFLOW_SQLITE).unwrap();
    connection.execute_batch(WORKFLOW_KV).unwrap();
    connection.execute_batch(WORKFLOW_CRON).unwrap();
    connection.execute_batch(WORKFLOW_QUEUE).unwrap();
    connection.execute_batch(WORKFLOW_EVENTS).unwrap();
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
