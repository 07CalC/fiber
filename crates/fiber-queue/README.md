# fiber-queue

`fiber-queue` stores pending and leased jobs in the daemon's service SQLite
database. The daemon binds a queue to a namespace and a subscription to an
exact delivery key. Clients enqueue up to 64 KiB per job. A claim atomically
leases the oldest available matching job, returning its stable ID, payload,
and monotonically increasing attempt number.

Dropping a delivery does not acknowledge it. An unacknowledged job becomes
available again after the lease expires, even after a daemon restart. Only
the current, unexpired attempt can renew or acknowledge a delivery.
Acknowledging deletes the queued job; acknowledgement does not depend on the
workflow's return status.

See the [guest bindings](../../wit/fiber-queue/workflow.wit) and the
[`fiberd` queue demo](../fiberd/README.md#try-a-queue-workflow) for the producer
and consumer entry points.
