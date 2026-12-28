use fiber_kv::{Error, Store};
use tempdir::TempDir;

#[tokio::test]
async fn persists_keys_and_isolates_both_parts_of_workflow_identity() {
    let dir = TempDir::new("fiber_kv_scope").unwrap();
    let path = dir.path().join("resources.sqlite");
    let store = Store::open(path.clone()).unwrap();
    store
        .keyspace("alpha", "echo")
        .set("message".into(), vec![0, 255])
        .await
        .unwrap();
    drop(store);

    let store = Store::open(path).unwrap();
    let alpha = store.keyspace("alpha", "echo");
    let beta = store.keyspace("beta", "echo");
    let other = store.keyspace("alpha", "other");
    assert_eq!(
        alpha.get("message".into()).await.unwrap(),
        Some(vec![0, 255])
    );
    assert_eq!(beta.get("message".into()).await.unwrap(), None);
    assert_eq!(other.get("message".into()).await.unwrap(), None);

    beta.set("message".into(), vec![]).await.unwrap();
    assert!(alpha.delete("message".into()).await.unwrap());
    assert!(!alpha.delete("message".into()).await.unwrap());
    assert_eq!(beta.get("message".into()).await.unwrap(), Some(vec![]));

    beta.set("message".into(), b"replacement".to_vec())
        .await
        .unwrap();
    assert_eq!(
        beta.get("message".into()).await.unwrap(),
        Some(b"replacement".to_vec())
    );
}

#[tokio::test]
async fn rejects_invalid_keys_and_large_values_without_overwriting() {
    let dir = TempDir::new("fiber_kv_limits").unwrap();
    let store = Store::open(dir.path().join("resources.sqlite")).unwrap();
    let keys = store.keyspace("alpha", "echo");

    assert_eq!(keys.get(String::new()).await, Err(Error::InvalidKey));
    assert_eq!(keys.delete("x".repeat(1025)).await, Err(Error::InvalidKey));
    keys.set("message".into(), b"original".to_vec())
        .await
        .unwrap();
    assert_eq!(
        keys.set("message".into(), vec![0; 64 * 1024 + 1]).await,
        Err(Error::ValueTooLarge)
    );
    assert_eq!(
        keys.get("message".into()).await.unwrap(),
        Some(b"original".to_vec())
    );
}
