# Fiber control plane with an embedded runtime

The control plane is the HTTP service for the operator dashboard and
management API. It manages users, namespace roles, API keys, releases,
deployments, and deployment history. The dashboard and the `fiber` CLI use
the management API. The control-plane binary starts `fiberd` through its
Rust library and owns its lifecycle.

Both services run in **one OS process** with separate Tokio tasks and HTTP
listeners. An `Arc` can be cloned within that process. The control plane
holds a shared runtime handle and calls Rust methods on it to prepare and
activate releases. Each service can use its own listen address and ingress
policy. The current standalone daemon is documented in
[Self-hosting Fiber](self-hosting.md). The
[distributed runtime design](distributed-runtime.md) is deferred.

```mermaid
flowchart LR
    CLI[Dashboard and Fiber CLI] -->|Management HTTP| API[Control-plane API]
    Clients[Workflow callers] -->|Workflow HTTP| Data[Workflow listener]
    API --> Deploy[Deployment runner]
    Deploy -->|Shared Rust handle| Runtime[fiberd activation task]
    Runtime -->|Active runtime snapshot| Data
    Deploy <-->|Releases and deployment records| State[(Local storage)]
    Runtime <-->|Serving state| State
```

## What each side owns

| Component | Responsibility |
| --- | --- |
| Control plane | Authentication, authorization, deployment policy, release uploads, plan and apply, migration orchestration, status, and audit records. |
| `fiberd` host API | Runtime and listener lifecycle, candidate preparation, activation, workflow dispatch, live serving state, and graceful shutdown. |
| Deployment storage | Release artifacts, desired and last activated release IDs, and the durable outcome of each deployment. Keep the existing SQLite registry and stable workflow directories. |

Build the host API in the `fiberd` library. `fiber-sdk` is the workflow-facing
API, and deployment manifests use `schema_version = 1`. Extract the existing
deployment logic from the CLI so the control-plane service and standalone CLI
can reuse its policy checks, staging, and migration code.

## Runtime host API

Use a small handle such as `Arc<RuntimeHandle>`. The runtime keeps ownership
of its internal `Service` objects. The table describes the boundary. Exact
Rust signatures can follow the implementation.

| Operation | Contract |
| --- | --- |
| Start | Load the last activated release, initialize an empty registry for a fresh host, and return a handle once the workflow listener is ready. |
| Prepare | Load and compile a staged release on blocking workers. Keep the candidate private to the runtime until activation. |
| Request activation | After the control plane commits the desired release, wake the activation task with that release ID. The task rechecks the durable desired ID and the expected serving base. |
| Observe | Report readiness and activation progress for the CLI, dashboard, and deployment runner. Use the deployment records for results that must survive a restart. |
| Shutdown | Stop accepting new work, finish or cancel in-flight work according to the existing deadlines, flush logs, and return the runtime's exit result. |

Keep one activation task as the owner of the listener's active service and
the background worker groups. Give callers a bounded command channel to
that task. Use the existing Tokio `watch` channel to store the active
`Arc<Service>`. A request clones the current service reference at its start
and keeps that reference through completion. Use mutexes only for short
bookkeeping operations. Release any guard before compiling WASM, accessing
SQLite, or waiting for workers to drain.

The embedded runtime wakes on the in-process request. On startup it reads
the persisted desired release and resumes pending activation. Its prepared
candidate cache is disposable. It can load the staged artifact again after
a crash. The standalone daemon can keep its current SQLite watcher while
reusing the same activation code.

## Deployment lifecycle

1. The CLI or dashboard uploads a bundle with the namespace and workflow
   manifests, WASM, and SQL migrations. The control plane authenticates the
   caller, checks resource policy and route conflicts, and stores the
   immutable release. Applying it creates a durable deployment operation
   with an idempotency key. The API can return the operation ID while work
   continues.
2. The deployment runner builds a candidate registry from the currently
   serving snapshot and asks `fiberd` to prepare it. The first version
   serializes deploys for a registry because each candidate is a full snapshot
   carrying the other namespaces forward. The existing filesystem locks
   also protect these files from competing standalone writers.
3. The runner provisions stable workflow directories and applies pending
   SQLite migrations. Live migrations must be compatible with the
   workflows still serving. Each workflow database commits independently.
   A migration failure leaves the old release serving and can leave earlier
   workflow databases already migrated. Record the migration outcome in
   deployment status so retries and operators can see what happened.
4. The runner commits the desired release against the expected serving
   snapshot and calls the runtime handle. The activation task drains
   background work only for the changed namespace, swaps the active
   snapshot on the existing listener, starts that namespace's new workers,
   and records the activation result. Other namespaces keep serving.
5. The CLI and dashboard read the outcome from the management API.
   `apply --wait` succeeds after the new release is serving and its result is
   durable. An HTTP disconnect or wait timeout leaves the operation
   running. A retry with the same idempotency key returns the same operation.

Resume persisted, unfinished deployment operations on startup. Use the
registry as the source of truth across failures. If the host exits
after publishing the desired release and before waking the runtime, startup
resumes it. If the runtime swaps the snapshot and the status write fails,
it retains the applied generation in memory and retries the status write
without draining the namespace again. On a process restart, the new runtime
loads the durable registry and reconciles the pending release. The migration
ledger makes retrying the pre-publication phase safe at the individual
workflow database level.

## Startup and shutdown

On a clean host, the control plane initializes the local registry and
starts both listeners. The dashboard can report readiness and accept the
first release while the workflow listener has no routes. On an existing
host, the runtime loads the last active snapshot and reconciles any pending
release as part of startup. A rejected candidate leaves the last successful
release available.

Run the combined binary under one supervisor. On shutdown, stop accepting
new deployments, signal the runtime to stop, and record the state of pending
operations for recovery. If either listener fails to start, fail startup as
a unit. If the runtime task exits unexpectedly, surface unhealthy status
and let the process exit so the supervisor can restart it. Regular
deployments keep the workflow listener open and require no process restart.

## Implementation milestones

1. **Make `fiberd` embeddable.** Extract startup, activation, and shutdown
   from the existing live daemon loop into a shared host API. Exercise it
   with the standalone entry point and an in-process test host. Verify
   first deploy from an empty registry, same-listener updates, namespace
   isolation, and recovery after publishing a release.
2. **Build the deployment API and CLI path.** Serve management HTTP and
   workflow HTTP from one binary. Move the existing plan and apply logic
   behind authenticated bundle upload, plan, apply, status, and history.
   Add persisted operation IDs, API key scopes, and repeatable requests.
3. **Build the dashboard and package the host.** Add operator access,
   namespace permissions, API key management, release history, and
   deployment status. Ship a single service setup and test the whole path
   from a clean install through a failed deployment and restart recovery.
