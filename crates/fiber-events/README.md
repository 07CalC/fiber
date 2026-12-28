# fiber-events

`fiber-events` persists one event and its subscriber deliveries in a single
SQLite transaction. The daemon selects the namespace and snapshots exact-name
subscriptions at publish time. Subscribers added later do not receive that
event. Events with no subscribers are still recorded.

Each subscriber has its own attempt and acknowledgement. A claim leases the
delivery for 30 seconds. A failure before guest entry is eligible for retry
after one second, up to three attempts; exhausted deliveries are retained.
An expired lease cannot acknowledge a newer attempt. Once the daemon marks
a delivery started, a later workflow failure does not redeliver the event.

See the [WIT interface](../../wit/fiber-events/workflow.wit) and the
[`fiberd` event demo](../fiberd/README.md#try-a-durable-event-workflow) for the
publisher and subscriber entry points.
