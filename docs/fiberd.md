# fiberd: original design draft

**Historical design draft.** This document predates the current implementation.
For supported triggers, resource behavior, and how to run the daemon, see the
[`fiberd` guide](../crates/fiberd/README.md). For local projects, see the
[`fiber dev` guide](../crates/fiber-cli/README.md). Some proposals remain
unimplemented, including a deployment control plane and secret resolution.

The daemon owns routing, triggers, and workflow resources.
[`fiber-runtime`](../crates/fiber-runtime/README.md) remains responsible for
running one WASI component with the configuration it receives.

See [Fiber coding style](coding-style.md) for Rust conventions and the shape
of the daemon's code.

## Namespaces and workflows

A namespace groups workflows and their resources. A workflow is identified by
its namespace and workflow ID together, so the same workflow ID can be used in
different namespaces. `fiberd` resolves this identity before looking up a
component or opening any workflow resource.

`fiberd` runs one queue engine, one event engine, and one KV engine for the
service. These engines are shared infrastructure; access is scoped as follows:

| Resource | Access scope |
| --- | --- |
| Queue | Shared by workflows in one namespace. Queue items in other namespaces are inaccessible. |
| Event emitter | Shared by workflows in one namespace. Events and subscriptions are isolated from other namespaces. |
| KV | Private to each workflow within its namespace. Workflows in the same namespace still have separate keyspaces. |
| SQLite | Each workflow has its own database. |
| Filesystem | Each workflow has a persistent working directory mounted at guest `/`. No shared filesystem mount in v1. |
| Environment and secrets | Every workflow receives its namespace's configured variables and secrets. It does not inherit the daemon's environment or see another namespace's values. |

## Service architecture

Run one `fiberd` process on Tokio. The daemon composes library crates with
clear boundaries, such as `fiber-http` for HTTP adaptation and `fiber-queue`
for durable job delivery. Add those crates when their functionality lands.
Keep these responsibilities separate:

| Part | Responsibility |
| --- | --- |
| Registry | Load deployed namespace and workflow records from `fiberd`'s master SQLite database. Build route and subscription indexes from those records. |
| Trigger adapters | Accept HTTP requests, evaluate cron schedules, and receive events and queue items. Resolve each trigger to a workflow and construct its context. |
| Dispatcher | Admit invocations and bound concurrent work. Use async WASI HTTP hosting and keep blocking work off Tokio's async workers. Background adapters handle completion according to their delivery policy. |
| Resource management | Provision workflow directories and databases. Manage the service-wide queue, event, and KV engines and scope every operation to the invoking workflow or namespace. |
| Runtime integration | Load a workflow's component, build its `ExecutionConfig`, and call `fiber-runtime`. Keep component execution in the runtime and routing, scheduling, and resource policy in `fiberd`. |

Build the in-memory registry and indexes from the master database at startup,
then refresh them after successful deployments. Requests and background
triggers use the deployed records; they do not read manifests or fetch from
workflow repositories. Give each run an invocation ID for correlating results
with its trigger. Reuse compiled components while giving each run a fresh
execution environment.

### Workflow manifest and WIT

Each workflow repository has a `fiber.toml` manifest declaring its schema
version, workflow ID and release version, component artifact, trigger, and
requested permissions. The manifest represents **desired state** and is read
by the control plane at deployment time. The deployment selects the namespace
and grants permissions; the manifest cannot grant itself access.

**WIT is the guest interface from day one.** Compose standard WASI interfaces
with versioned Fiber imports and trigger handlers. The manifest's trigger
selects the expected guest world, and guest tooling generates bindings from
its WIT definitions. Keep the manifest schema version, workflow release
version, and WIT package version separate.

HTTP workflows export the standard `wasi:http/incoming-handler@0.2.12`.
Use the [WASI Preview 2 HTTP implementation in `wasmtime-wasi-http` 52.0.1](https://docs.rs/wasmtime-wasi-http/52.0.1/wasmtime_wasi_http/p2/index.html)
to match the workspace's Wasmtime release. Guests receive a standard incoming
request and send a response through WASI HTTP's response out-parameter.
A standard WASI HTTP component can run without Fiber
imports; a component that needs workflow metadata or managed services imports
the relevant interfaces. Cron, event, and queue workflows export typed Fiber
handlers with their respective trigger contexts.

Deployment validates that a component is compatible with the trigger and
supported interface versions. At invocation time, host imports use the
deployed workflow record and its effective permissions to scope each operation.

Start with a checked-in manifest and a prebuilt component referenced relative
to it. A later repository-backed deployment can pin a commit and select a
manifest within that checkout. Fetching or building an artifact belongs to
deployment.

### Deployment and the master database

The control plane is planned for later. Its deployment flow will:

1. Read the manifest and resolve the namespace, component artifact, trigger,
   and effective permissions. Validate the component and reject duplicate
   workflow IDs within a namespace, duplicate HTTP paths on the same listener,
   and duplicate queue subscriptions for a delivery key within a namespace.
2. Provision the workflow's persistent directory and its own SQLite database.
   A redeploy reuses those resources.
3. After provisioning and validation succeed, publish the **deployed state**
   in one transaction in `fiberd`'s master SQLite database. Record the workflow
   revision, artifact reference, trigger, effective permissions, and resource
   locations.
4. Make the deployed revision visible to `fiberd`'s routing and scheduler
   indexes. A failed deployment leaves the previous active revision in place.

The master database is the runtime's source of truth for deployed workflows.
It is daemon-owned and separate from the per-workflow databases available
through guest imports. Use a separate service database for durable queue jobs,
event deliveries, and KV data. Early runtime tests can seed deployed records
and provision their fixtures without requiring a control plane.

### Files and databases

Use a configurable daemon data root. A possible layout is:

```text
<data-root>/
  service/
    master.sqlite                   # Daemon-owned deployed state
    resources.sqlite                # Daemon-owned KV, queue, and event state
  namespaces/
    <namespace-id>/
      workflows/
        <workflow-id>/
          files/                    # Persistent workflow directory
          db/
            workflow.sqlite         # This workflow's database
```

Mount `files/` read-write at guest `/` and reuse it across runs. Keep the
database beside it, outside that mount. `fiberd` opens the database and
exposes workflow-scoped SQLite operations to the guest. The mount exposes
only the workflow's working directory.

Keep the daemon's own state separate from workflow databases. Queue and event
operations take their scope from the namespace; KV and SQLite operations take
their scope from both namespace and workflow. Guests do not select another
scope by passing an ID to a resource operation.

## Responsibilities

| Area | What `fiberd` owns |
| --- | --- |
| HTTP routing | Resolve an incoming request to a workflow in a namespace and translate between HTTP and the workflow invocation. |
| Cron scheduling | Keep track of schedules and submit invocations for the workflows that are due. |
| Events | Route named events to matching subscriptions within the emitting namespace. |
| Queues | Deliver queued items to workflow subscriptions within the item's namespace. |
| Filesystem | Mount provisioned workflow directories for each run. The control plane provisions them during deployment. |
| Key-value storage | Resolve key operations within the invoking workflow's private keyspace. |
| SQLite | Use the master database for deployed state and expose each workflow's provisioned database within its own scope. |
| Runtime management | Load components, prepare per-run execution configurations, invoke `fiber-runtime`, and handle the resulting guest outcome or host error. |

## Triggers and context

Each workflow declares one trigger. The handler receives the data for that
trigger. A separate, read-only Fiber context import makes the namespace ID,
workflow ID, and invocation ID available to every trigger type without
changing the standard HTTP handler signature.

| Trigger | When the workflow runs | Context examples |
| --- | --- | --- |
| HTTP request | An incoming request's path exactly matches the path declared in the manifest. | Method, path, query, headers, and body. |
| Event subscription | A matching event is emitted in its namespace. | Event name, payload, and emission time. |
| Queue subscription | `fiberd` delivers an item from its namespace's queue. | Item ID, payload, and delivery metadata. |
| Cron | Its schedule is due. | Scheduled time and the schedule that fired. |

`fiberd` assigns the invocation identity from the resolved workflow and uses
it to scope resource access. Guest input does not select a different namespace
or workflow for a resource operation.

For HTTP, the method and query string do not affect route matching. `fiberd`
returns `404` for an unmatched path without starting a workflow. A matched
request goes to the workflow, which decides which methods to accept, whether
to authenticate callers, and how to respond. `fiberd` does not authenticate
HTTP callers.

### Environment and capabilities

The guest gets environment variables and filesystem access through standard
WASI interfaces. Managed services are callable WIT imports; secrets, file
handles, and database connections are not serialized into a trigger payload.

| Guest surface | How it is provided | Scope |
| --- | --- | --- |
| Environment | `wasi:cli/environment` | A snapshot of the namespace's configured variables and secrets for the invocation. |
| Filesystem | `wasi:filesystem` with a configured preopen | The workflow's working directory mounted at `/`. |
| SQLite | Typed parameterized queries and writes | The workflow's own database; the guest does not supply a database path. Explicit transaction handles are deferred. |
| KV | Typed `get`, `set`, and `delete` | The workflow's private keyspace; the guest supplies keys, not a namespace or workflow ID. |
| Queue | A typed enqueue import and a job handle for received deliveries | The current namespace's queue. The job handle can acknowledge or renew its current lease. |
| Events | A typed publish import; delivery goes through the event trigger | The current namespace's emitter and subscriptions. |

Every run uses a fresh WASI environment. `fiberd` supplies the namespace
variables and allowed mounts, and attaches the managed-service implementations
for that invocation. The runtime continues to own component execution and
resource limits.

The master database holds namespace secret references. `fiberd` resolves
their values before each invocation, so rotation can affect new runs without
changing the environment of a run already in progress. Every workflow in the
namespace can read those values. Do not include resolved values in logs or
deployment diagnostics.

## Invocation flow

1. An HTTP route, cron schedule, event subscription, or queue selects a
   namespace and workflow and supplies the matching trigger context.
2. `fiberd` resolves the workflow and prepares its component, execution
   configuration, and resource access.
3. `fiber-runtime` runs the component in a fresh execution environment and
   returns a guest outcome or a host error.
4. `fiberd` uses the WASI HTTP response channel for HTTP, records the outcome
   for cron, or applies the event or queue delivery policy.

HTTP requests and background triggers share the same workflow lookup and
execution path. Their input, response, and delivery policies can differ.

The current `fiber-runtime` API invokes only the WASI command entry point.
Typed workflows need an additional runtime path that instantiates the
workflow world, links its approved host interfaces, and calls the typed
handler. Reuse the existing store setup and limits. Keep an HTTP response
separate from the run outcome: the guest sends the response through WASI
HTTP, while runtime traps, resource limits, and host errors are reported to
`fiberd`. The existing CLI command demo can continue to use `Runtime::execute`.

## Communication between workflows

A workflow can publish an event or enqueue an item in its namespace. A
receiving workflow runs through its declared event or queue trigger and gets
the payload in that trigger's context. For example, a workflow can publish a
JSON summary as an event payload for another workflow to consume.

`fiberd` does not directly invoke one workflow from another or automatically
forward output to stdin or a mount. Queue items and events follow the same
namespace isolation and trigger rules as other invocations.

### Queue delivery

Jobs are durable. Delivery leases one job to a workflow subscribed to its
delivery key. The workflow decides when to call `job.ack()` and can renew its
lease while working. Acknowledgement and renewal are scoped to the current
delivery attempt, so an expired attempt cannot acknowledge a job leased to
another run.

An unacknowledged job becomes available again when its lease expires,
including after a daemon restart. `fiberd` does not acknowledge a job when a
workflow starts or returns. The workflow owns application-level retry logic.
The job ID stays stable across delivery attempts.

### Event delivery

Publishing persists the event and one delivery per matching subscriber in
the namespace. The subscriber set is resolved at publish time. Each delivery
is acknowledged independently when the receiving component is instantiated and
the runtime begins invoking its handler. Merely admitting a run to the
dispatcher does not acknowledge it.

Retry pre-start failures within a bounded policy and retain exhausted
deliveries for inspection. A failure after the handler starts is a workflow
outcome and does not cause redelivery. A crash before the acknowledgement
commits can cause a duplicate start, so delivery IDs stay stable across
attempts.

## Remaining implementation choices

- **First HTTP slice:** Define the minimum deployed-record schema and the
  runtime's HTTP hosting path, including request limits and deadlines.
- **Control plane:** Finalize manifest validation, registry refresh, and
  rollback mechanics when implementing deployment.
- **Background work:** Choose lease durations, event retry bounds, cron
  catch-up behavior, and concurrency limits when implementing the adapters.
- **Storage operations:** Pick the secret source, SQLite migration and backup
  policy, and data retention defaults. Keep workflow storage across deploys.

## Suggested implementation order

1. **HTTP vertical slice:** Seed the master database with deployed workflow
   records and provision their test directories and databases. Route a request
   to a standard WASI HTTP guest and supply namespace environment and Fiber
   context. Verify that identical workflow IDs in different namespaces resolve
   to different components, environment variables, and storage.
2. **Persistent workflow resources and cron:** Expose the scoped SQLite and KV
   operations and verify data persists across runs. Add cron as a second
   adapter using the same dispatcher.
3. **Queue and events:** Add publishing and subscription interfaces through the
   namespace-scoped engines. Verify that same-namespace delivery works, that
   subscriptions never receive another namespace's messages, and that queued
   work follows the agreed acknowledgement and retry rules.
