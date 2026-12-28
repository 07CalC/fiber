use std::path::Path;

use fiberd::HttpRegistry;
use rusqlite::{Connection, ErrorCode};
use tempdir::TempDir;

const SCHEMA: &str = include_str!("../migrations/0001_http_registry.sql");
const DEPLOYMENTS: &str = include_str!("fixtures/deployed_http.sql");

fn seed(path: &Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    connection.execute_batch(SCHEMA).unwrap();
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
    assert_eq!(alpha.workflow.component_path, Path::new("/alpha/echo.wasm"));
    assert_eq!(alpha.workflow.working_directory, Path::new("/alpha/files"));
    assert_eq!(
        alpha.workflow.database_path,
        Path::new("/alpha/workflow.sqlite")
    );
    assert_eq!(environment_pairs(alpha.environment), [("LABEL", "first")]);
    assert_eq!(beta.workflow.namespace_id, "beta");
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
}

#[test]
fn rejects_duplicate_paths_across_namespaces() {
    let dir = TempDir::new("fiberd_duplicate_route").unwrap();
    let connection = seed(&dir.path().join("master.sqlite"));
    let error = connection
        .execute(
            "UPDATE http_workflows SET route_path = '/alpha' WHERE namespace_id = 'beta'",
            [],
        )
        .unwrap_err();

    assert_eq!(
        error.sqlite_error_code(),
        Some(ErrorCode::ConstraintViolation)
    );
}

#[tokio::test]
async fn existing_snapshot_does_not_change_on_deployment() {
    let dir = TempDir::new("fiberd_deployment").unwrap();
    let database_path = dir.path().join("master.sqlite");
    let connection = seed(&database_path);
    let initial = HttpRegistry::load(&database_path).await.unwrap();
    connection
        .execute(
            "UPDATE http_workflows SET revision = 'v2' WHERE namespace_id = 'alpha'",
            [],
        )
        .unwrap();

    let updated = HttpRegistry::load(&database_path).await.unwrap();
    assert_eq!(initial.resolve("/alpha").unwrap().workflow.revision, "v1");
    assert_eq!(updated.resolve("/alpha").unwrap().workflow.revision, "v2");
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
