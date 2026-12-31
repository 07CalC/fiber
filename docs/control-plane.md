# Fiber control plane and distributed runtime

## Scope

The Fiber control plane is an HTTP service that serves the operator dashboard
and a versioned API. Operators manage users, assign namespace roles, create
and revoke API keys, manage releases and deployments, and inspect runtime
nodes. The dashboard and `fiber` CLI use the same
management API. A deployment from a developer machine or CI submits the
namespace manifest, workflow manifests, built WASM, and SQLite migrations.
The server validates the bundle and enforces the namespace's resource policy.
The manifest format stays at `schema_version = 1`.

This document proposes the distributed architecture. For the current
shared-filesystem deployment, see [Self-hosting Fiber](self-hosting.md).

## Service boundaries

| Component | Responsibility |
| --- | --- |
| Control plane | Serves the dashboard and management API, authenticates users and automation, stores releases and deployment history, assigns namespaces to nodes, and tracks desired and observed state. |
| `fiberd` | Reconciles its assigned namespaces, retrieves and prepares releases, runs migrations against the workflow databases it owns, keeps the active release serving, and reports results. |
| Ingress gateway | Routes application HTTP requests from the published route table. It uses a locally cached table so application traffic can continue during a control-plane outage. |
| Release storage | Stores immutable, content-addressed bundles. Nodes keep a verified local copy of their activated release so they can restart during an outage. |

```mermaid
flowchart LR
    Dashboard[Browser dashboard] -->|HTTPS management| Control[Control plane]
    CLI[Fiber CLI and CI] -->|HTTPS management| Control
    Node[fiberd runtime node] -->|Outbound HTTPS sync and status| Control
    Control -->|Store bundles| Artifacts[Release storage]
    Node -->|Fetch assigned bundles| Artifacts
    Gateway[Ingress gateway] -->|Watch published routes| Control
    Client[Application clients] -->|HTTP requests| Gateway
    Gateway -->|Workflow requests| Node
```

Runtime nodes initiate management connections. The gateway reaches runtime
listeners over a separate private network path for application traffic.

Use PostgreSQL for distributed control-plane metadata such as users, API
keys, node assignments, desired generations, and reported outcomes. Use
object storage for release bundles. Keep the management metadata separate
from workflow resources. The control plane can schedule migration work and
track its outcome while the owning node opens the workflow's SQLite files.

## How the control plane talks to `fiberd`

Use an **outbound HTTPS reconciler built into `fiberd`**. Each node enrolls
with a one-time credential, gets its own revocable credential, and
authenticates separately from dashboard users and CLI API keys. The control
plane authorizes a node to read its assignments, download their artifacts,
and report observations for those assignments. Management keys stay scoped
to the caller's namespaces and actions. Operator and automation actions go
into the deployment audit trail.

Start with long polling. The server holds the node's sync request until its
assignments change or a short timeout expires. The client reconnects with
bounded backoff and jitter when the server is unavailable. A later watch
transport can reuse the same state model if fleet size warrants it.

| Proposed runtime API | Purpose |
| --- | --- |
| `POST /runtime/v1/enroll` | Exchange a one-time enrollment credential for a node identity and credential. |
| `GET /runtime/v1/assignments?after=<revision>` | Read the node's current desired assignments or long-poll for a newer revision. |
| `POST /runtime/v1/observations` | Report heartbeat, capacity, readiness, and migration or activation progress. |

On startup and after a sync gap, the node can fetch a full assignment
snapshot. The sync revision is a cursor for the node's assignment feed.
Each assignment has a separate, monotonically increasing deployment
generation for its namespace. It includes the namespace, target node,
ownership epoch, desired release ID, and authorized access to that
bundle. The ownership epoch identifies the node's current authority over
the namespace and changes when ownership transfers.

An observation identifies the node, process session, namespace, ownership
epoch, and generation. A new process session invalidates delayed status
from the previous process. The control plane accepts duplicate observations
idempotently and rejects observations that would overwrite a newer assignment
or regress its recorded outcome. Nodes persist their last successful release
and local activation state. After a reconnect, the node sends its current
observations and reconciles against the latest assignments. This recovers
an activation that succeeded locally when its report was lost.
An assignment is durable desired state, so a node can find it after a
restart without relying on delivery of a one-shot deploy command.

## Deployment and routing

1. The CLI or dashboard uploads a bundle. The control plane validates it,
   stores an immutable release, and records its bundle digest. A release can
   exist before any deployment targets it.
2. Applying the release checks resource grants, reserves its public routes,
   and records the desired generation and its placement. A client-supplied
   idempotency key keeps a retried API request on the same deployment. Allow
   one in-progress rollout per namespace so competing migrations and
   activations cannot race.
3. The assigned node downloads and verifies the bundle against its digest.
   It loads the candidate, validates the local runtime requirements, and
   applies pending migrations against its workflow databases. The node
   reports failure before activation if preparation or migration fails.
4. The node drains background work for the changed namespace and switches
   the in-process runtime. The listener stays up. Existing HTTP invocations
   can finish on their original runtime. The node records the active
   generation locally and reports it to the control plane.
5. The control plane publishes the new routes after the node reports
   activation. The gateway watches the route table independently from the
   management UI. The CLI's wait operation reports success after the
   assigned node activates and the ingress gateways serving the deployment
   confirm the new routing revision. The dashboard distinguishes a node
   that has activated from a deployment that still needs a routing update.

Track the desired release, the release that each node is actually running,
and the published routes as separate state. A failed preparation leaves
the previous release and published routes in place. A temporarily
unreachable node or gateway is reported separately from a failed deployment.
Keep route reservations through the routing transition so another namespace
cannot claim a route still present in a gateway's old table. For the initial
rollout, gateways can briefly serve different route table revisions as they
converge. Deployments that rename or remove routes should account for that
window.

SQL migrations must be compatible with code still serving during a live
deployment. Each workflow database commits independently. If a later
migration fails, the previous release can still be serving against some
already-migrated databases. Show which migrations succeeded in deployment
status. A code rollback creates a new deployment generation that selects an
older release for that namespace and goes through the same route and grant
checks. Recovering database state is a separate, explicit operation.

## State ownership in the first distributed release

Run many runtime nodes, with **one active owner per namespace**. A node can
own multiple namespaces. The owning node serves that namespace's HTTP
traffic and runs its queue, event, and cron dispatchers. It also owns its
workflow SQLite files and mounted files. KV, queue, and event state currently
share the node-local `resources.sqlite`. Keep these databases on the node's
local storage. SQLite WAL requires access from processes on the same host.
[SQLite WAL documentation](https://sqlite.org/wal.html)

If the control plane goes offline, nodes continue serving the releases
they have activated and the gateway continues routing from its last usable
table. New deployments and ownership transfers wait for the management
connection. If a runtime node goes offline, the namespaces it owns become
unavailable until the node or its state is recovered. Other nodes continue
running their own namespaces.

A missed heartbeat cannot distinguish a stopped node from a network
partition. Keep the namespace pinned during a partition. The ownership
epoch protects the management API from stale reports, while moving write
ownership also requires stopping or fencing the old owner so it can no
longer write or deliver jobs. For the first release, recover a failed node
by restoring its complete state volume at the same paths. Before starting
the replacement, confirm that the old node can neither write state nor
execute background work. Treat a missing expected state volume at startup
as a recovery error. Because `resources.sqlite` is shared across namespaces
on that node, node recovery moves the full volume together.

Add automatic failover only after Fiber has an explicit design for moving
or replicating each resource and enforcing exclusive write ownership.
Multiple HTTP replicas also need a defined state-access model. An extra
HTTP replica alone cannot provide safe access to node-local workflow state.

## Implementation order

1. **Management API and dashboard.** Extract bundle validation and deployment
   orchestration from the local CLI. Add user access, API keys, releases,
   plan, deploy, status, and history. The CLI keeps building or collecting
   WASM locally and submits the bundle over HTTPS.
2. **One managed runtime node.** Add enrollment, assignment sync, verified
   downloads, durable local activation, and observations. Reuse the existing
   in-process handoff. Ship this configuration as a single-host installation
   with separate management and workflow endpoints.
3. **Multiple pinned nodes.** Add placement, a gateway route table, and node
   outage and recovery status. Demonstrate two nodes, separate namespaces, a
   release update with the same daemon PIDs, and continued service on the
   healthy node when the other disconnects.
4. **Replication and recovery.** Design state movement, durable job and
   event ownership, fencing, and multi-replica routing before enabling
   automatic failover or percentage-based rollouts.

Before claiming distributed hosting is ready, exercise lost acknowledgements,
duplicate apply requests, node restarts during migrations and activation,
gateway reconnects, and control-plane outages while both nodes are handling
traffic. Verify that no second node starts queue or cron processing for an
unreachable owner and that activating one namespace leaves unrelated
namespaces and their routes intact.
