use fiber_events::{Error, Store};
use rusqlite::Connection;
use tempdir::TempDir;

#[tokio::test]
async fn publishing_snapshots_subscribers_and_each_start_is_independent() {
    let dir = TempDir::new("fiber_events_fanout").unwrap();
    let path = dir.path().join("resources.sqlite");
    let store = Store::open(path.clone()).unwrap();
    let publisher = store.publisher(
        "alpha",
        [(
            "report".into(),
            vec!["first".into(), "second".into(), "first".into()],
        )]
        .into(),
    );
    let id = publisher
        .publish("report".into(), b"ready".to_vec())
        .await
        .unwrap();
    drop(publisher);
    drop(store);

    let store = Store::open(path).unwrap();
    let first = store.subscribe("alpha", "first", "report").unwrap();
    let second = store.subscribe("alpha", "second", "report").unwrap();
    let other_namespace = store.subscribe("beta", "first", "report").unwrap();
    let later_subscriber = store.subscribe("alpha", "third", "report").unwrap();
    assert!(other_namespace.claim().await.unwrap().is_none());
    assert!(later_subscriber.claim().await.unwrap().is_none());

    let delivery = first.claim().await.unwrap().unwrap();
    assert_eq!(delivery.event().id(), id);
    assert_eq!(delivery.event().payload(), b"ready");
    delivery.mark_started().await.unwrap();
    assert!(first.claim().await.unwrap().is_none());

    let delivery = second.claim().await.unwrap().unwrap();
    assert_eq!(delivery.event().id(), id);
    delivery.mark_started().await.unwrap();
    assert!(second.claim().await.unwrap().is_none());
}

#[tokio::test]
async fn retries_pre_start_failures_and_keeps_exhausted_deliveries() {
    let dir = TempDir::new("fiber_events_retry").unwrap();
    let path = dir.path().join("resources.sqlite");
    let store = Store::open(path.clone()).unwrap();
    let subscriber = store.subscribe("alpha", "worker", "report").unwrap();
    let id = store
        .publisher("alpha", [("report".into(), vec!["worker".into()])].into())
        .publish("report".into(), vec![])
        .await
        .unwrap();
    let connection = Connection::open(path).unwrap();

    for attempt in 1..=3 {
        let delivery = subscriber.claim().await.unwrap().unwrap();
        assert_eq!(delivery.attempt(), attempt);
        assert_eq!(delivery.event().id(), id);
        delivery.retry_start().await.unwrap();
        assert_eq!(delivery.mark_started().await, Err(Error::LeaseLost));
        assert!(subscriber.claim().await.unwrap().is_none());
        connection
            .execute(
                "UPDATE event_deliveries SET available_at_ms = 0 WHERE event_id = ?1",
                [&id],
            )
            .unwrap();
    }

    assert!(subscriber.claim().await.unwrap().is_none());
    let status: String = connection
        .query_row(
            "SELECT status FROM event_deliveries WHERE event_id = ?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status, "failed");
}

#[tokio::test]
async fn expired_attempt_cannot_acknowledge_a_new_delivery() {
    let dir = TempDir::new("fiber_events_lease").unwrap();
    let path = dir.path().join("resources.sqlite");
    let store = Store::open(path.clone()).unwrap();
    let subscriber = store.subscribe("alpha", "worker", "report").unwrap();
    let id = store
        .publisher("alpha", [("report".into(), vec!["worker".into()])].into())
        .publish("report".into(), vec![])
        .await
        .unwrap();
    let expired = subscriber.claim().await.unwrap().unwrap();
    Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE event_deliveries SET available_at_ms = 0 WHERE event_id = ?1",
            [&id],
        )
        .unwrap();

    let current = subscriber.claim().await.unwrap().unwrap();
    assert_eq!(current.attempt(), 2);
    assert_eq!(expired.mark_started().await, Err(Error::LeaseLost));
    current.mark_started().await.unwrap();
}
