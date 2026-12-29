use std::time::Duration;

use fiber_queue::{Error, Store, inspect_job};
use rusqlite::Connection;
use tempdir::TempDir;

const LEASE: Duration = Duration::from_secs(30);

#[test]
fn inspecting_an_unused_queue_does_not_initialize_it() {
    let dir = TempDir::new("fiber_queue_inspect_missing").unwrap();
    let path = dir.path().join("resources.sqlite");
    assert!(inspect_job(&path, "alpha", "unknown").unwrap().is_none());
    assert!(!path.exists());

    let connection = Connection::open(&path).unwrap();
    connection
        .execute("CREATE TABLE other_resources (value TEXT)", [])
        .unwrap();
    assert!(inspect_job(&path, "alpha", "unknown").unwrap().is_none());
    let schema_changes: u32 = connection
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'queue_jobs'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(schema_changes, 0);
}

#[tokio::test]
async fn persists_pending_jobs_and_scopes_claims_to_namespace_and_key() {
    let dir = TempDir::new("fiber_queue_scope").unwrap();
    let path = dir.path().join("resources.sqlite");
    let store = Store::open(path.clone()).unwrap();
    let id = store
        .namespace("alpha")
        .enqueue("reports".into(), b"first".to_vec())
        .await
        .unwrap();
    drop(store);

    let store = Store::open(path).unwrap();
    let beta = store.namespace("beta").subscribe("reports", LEASE).unwrap();
    let other = store.namespace("alpha").subscribe("other", LEASE).unwrap();
    let alpha = store
        .namespace("alpha")
        .subscribe("reports", LEASE)
        .unwrap();
    assert!(beta.claim().await.unwrap().is_none());
    assert!(other.claim().await.unwrap().is_none());

    let delivery = alpha.claim().await.unwrap().unwrap();
    assert_eq!(delivery.id(), id);
    assert_eq!(delivery.payload(), b"first");
    assert_eq!(delivery.attempt(), 1);
    assert!(alpha.claim().await.unwrap().is_none());

    delivery.ack().await.unwrap();
    assert!(alpha.claim().await.unwrap().is_none());
}

#[tokio::test]
async fn only_the_current_unexpired_attempt_can_ack_or_renew() {
    let dir = TempDir::new("fiber_queue_lease").unwrap();
    let path = dir.path().join("resources.sqlite");
    let store = Store::open(path.clone()).unwrap();
    let queue = store.namespace("alpha");
    let id = queue.enqueue("reports".into(), vec![]).await.unwrap();
    let subscription = queue.subscribe("reports", LEASE).unwrap();
    let expired = subscription.claim().await.unwrap().unwrap();
    let connection = Connection::open(path).unwrap();
    connection
        .execute(
            "UPDATE queue_jobs SET lease_until_ms = 0 WHERE id = ?1",
            [&id],
        )
        .unwrap();

    assert_eq!(expired.ack().await, Err(Error::LeaseLost));
    assert_eq!(expired.renew().await, Err(Error::LeaseLost));

    let new = subscription.claim().await.unwrap().unwrap();
    assert_eq!(new.id(), expired.id());
    assert_eq!(new.attempt(), 2);
    assert_eq!(expired.ack().await, Err(Error::LeaseLost));
    assert_eq!(expired.renew().await, Err(Error::LeaseLost));
    new.renew().await.unwrap();
    new.ack().await.unwrap();
    assert!(subscription.claim().await.unwrap().is_none());
}

#[tokio::test]
async fn concurrent_claims_lease_a_pending_job_only_once() {
    let dir = TempDir::new("fiber_queue_claim").unwrap();
    let store = Store::open(dir.path().join("resources.sqlite")).unwrap();
    let queue = store.namespace("alpha");
    queue.enqueue("reports".into(), vec![]).await.unwrap();
    let left = queue.subscribe("reports", LEASE).unwrap();
    let right = queue.subscribe("reports", LEASE).unwrap();
    let (left, right) = tokio::join!(left.claim(), right.claim());
    assert_ne!(left.unwrap().is_some(), right.unwrap().is_some());
}
