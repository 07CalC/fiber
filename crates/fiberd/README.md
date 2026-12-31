# fiberd

`fiberd` serves deployed WASI Preview 2 HTTP components, runs scheduled
cron workflows, and delivers durable queue jobs and events. It loads and
compiles a SQLite registry snapshot at startup and adopts published releases
while serving. Each invocation runs in a fresh store
with its namespace's environment variables and its workflow directory
mounted at `/`.

For a single-host Linux setup with systemd, see the
[self-hosting guide](../../docs/self-hosting.md). See the
[control-plane design](../../docs/control-plane.md) for the proposed
distributed runtime protocol.

[`migrations/0001_http_registry.sql`](migrations/0001_http_registry.sql) defines
the initial schema for namespace IDs, plain environment variables, and active
HTTP deployments. [`0002_namespace_names.sql`](migrations/0002_namespace_names.sql)
adds required display names and uses each existing namespace's ID as its
initial name. [`0003_workflow_sqlite.sql`](migrations/0003_workflow_sqlite.sql)
and [`0004_workflow_kv.sql`](migrations/0004_workflow_kv.sql) add deployment-level
permissions for guest SQLite and KV access.
[`0005_cron_workflows.sql`](migrations/0005_cron_workflows.sql) preserves those
deployments in a shared `workflows` table that requires exactly one HTTP or
cron trigger per workflow. [`0006_queue_workflows.sql`](migrations/0006_queue_workflows.sql)
adds the queue trigger and enqueue permission.
[`0007_event_workflows.sql`](migrations/0007_event_workflows.sql) adds event
subscriptions and publish permission. [`0008_queue_concurrency.sql`](migrations/0008_queue_concurrency.sql)
adds the per-subscription queue concurrency limit, defaulting to one.
[`0009_disable_logs.sql`](migrations/0009_disable_logs.sql) adds an opt-out
for logging at the namespace and workflow levels.
[`0010_workflow_sqlite_migrations.sql`](migrations/0010_workflow_sqlite_migrations.sql)
adds a directory reference for deployment-time workflow SQL.
[`0011_workflow_settings.sql`](migrations/0011_workflow_settings.sql) adds
descriptions, workflow display names, environment overrides, and runtime limits.
[`0012_deployments.sql`](migrations/0012_deployments.sql) records immutable
release snapshots, the desired release, and the daemon's last activation result.
[`0013_release_outcomes.sql`](migrations/0013_release_outcomes.sql) adds a durable
outcome and recorded error for each release. The migration backfills only the
current desired and serving releases from a version 12 registry; older releases
have no recorded outcome and remain unknown.
Display names can change,
and routes and resource scope use the stable ID. Each deployment
records its revision and provisioned component, working directory, and
database paths. Store absolute paths in
deployment records. The registry loader neither provisions nor opens those
resources; the daemon loads the component and opens the guest mount when needed.
Use `namespace_environment` and `workflow_environment` for plain configuration.
The daemon applies workflow entries over namespace entries before invoking a guest.

Apply any missing migrations in order before updating an existing master
database. The registry loader reads version 7 and version 8 snapshots with
logging enabled. Version 7 also uses the default queue concurrency of one.
Registry versions 7 through 10 use daemon defaults for the new workflow settings.
A version 12 registry has no per-release outcomes; `fiber deploy history` derives
the current desired and serving outcomes until the next apply migrates it. The
daemon can still start and record its status against a version 12 registry.
When upgrading an existing deployment, start the new `fiberd` before running
`apply` with the new CLI so the daemon can read the new release snapshots.

A deployment tool can use `fiber_manifest::Project::load` to read the same
`schema_version = 1` format as `fiber dev`. Resolve the artifact and runtime
settings, validate resource requests against deployment policy, and publish
effective grants and plain environment entries to the registry. The daemon
loads the deployed settings at startup.

For local development, [`fiber dev`](../fiber-cli/README.md) prepares a local
deployment registry and starts the service.

## Control-plane deployments

[`fiber deploy apply`](../fiber-cli/README.md#deploy-a-namespace) creates an
immutable release containing component copies, SQL files, and a complete
registry snapshot. It publishes the desired release in `master.sqlite`.
Each release changes one namespace and carries forward the other namespaces
from the last serving snapshot.

`fiberd` polls the desired release, compiles the candidate, then drains
background dispatchers for the changed namespace. Those dispatchers finish
their current invocations before handoff. Other namespaces keep processing
background work. The HTTP listener stays open and in-flight requests keep
their original snapshot. Incoming requests use the new snapshot after
activation. The daemon records the serving release or the activation error in
`master.sqlite`. On registries with release outcomes, it stores the outcome
atomically with the status pointer; on a version 12 registry it records the
status so the next apply can migrate and backfill it. On startup it can
activate a pending release immediately and falls back to the last serving
snapshot if the candidate fails.

The deployment writer and daemon each take a local lock. Run one daemon per
registry. Deployment status is available through `fiber deploy status`,
including for namespaces with logs disabled. The serving field records the
last successful activation. `fiber deploy history --database <master.sqlite>
[--namespace <id>]` reads recent releases newest first, with release ID,
namespace, publication time, and activation outcome. Outcomes are `pending`,
`activated`, `failed` with the recorded error, or `unknown` when an older
release has no recorded outcome. `activated` records that the daemon activated
the release at some point. Each release snapshot carries forward the other
namespaces, and later releases can replace the namespace changed by that release.
History is read-only, shows at most the latest 20 matching releases, and works
with version 12 or older pre-managed registries before the next apply migrates
them.

```text
<data-directory>/
  master.sqlite
  resources.sqlite
  releases/<release-id>/registry.sqlite
  releases/<release-id>/<workflow-id>/
  namespaces/<namespace-id>/workflows/<workflow-id>/files/
  namespaces/<namespace-id>/workflows/<workflow-id>/workflow.sqlite
```

Durable queue, event, and KV records stay in `resources.sqlite`. Workflow
databases and mounted directories stay under their stable workflow IDs.
Retain release directories referenced by any deployed namespace.

## Workflow SQLite migrations

The control plane can call `fiberd::migrate_workflow_databases` during
deployment, after provisioning workflow database directories and before
publishing the staged registry. Supply the candidate `Registry` and the path
to its master database. Run this blocking call on a deployment worker, and
publish only after it succeeds. `fiberd` serves workflows using the schema
already present in their database files.

For each SQLite-enabled workflow with migrations, set
`workflows.sqlite_migrations_path` to the absolute path of its SQL directory
in the candidate registry. Keep the SQL files alongside the release artifacts.
The migration hook creates the workflow database file as needed and applies
pending SQL in order. Use [`fiber migrate`](../fiber-cli/README.md#sqlite-migrations)
for local workflow databases.

The registry migration in `0010` enables this configuration on an existing
master database. Registry versions 7 through 9 still load. Each workflow
database commits its own migration batch. If a later workflow's migrations
fail, the control plane can abort publication and retry the deployment.
Earlier committed migrations remain recorded in their respective databases.
Coordinate incompatible schema changes with any workers serving the old revision.

## Production logs

`fiberd` writes service diagnostics to `logs/service.jsonl` beside the master
database, including the bound listen address. It writes each HTTP, cron, queue,
and event run to `logs/invocations/<invocation-id>.jsonl`. Each file contains
the trigger context, captured guest stdout and stderr, and the outcome. The
daemon opens the invocation log before running the guest.

The deployed registry stores the manifest's `disable_logs` policy. Set
`workflows.disable_logs = 1` or `namespaces.disable_logs = 1` when writing the
registry directly. A namespace setting applies to all of its workflows. When
every deployed workflow disables logs, `fiberd` starts without opening or
creating log files. In a mixed deployment, the service log and invocation
files for workflows with logging enabled are available.

To follow service logs in the demos below, run `tail -f "$demo/logs/service.jsonl"`.
The daemon drains pending log records on Ctrl-C or Unix SIGTERM.
See [`fiber-log`](../fiber-log/README.md) for fields and output limits.

## Run the HTTP prototype

From the workspace root, build the guest and seed a temporary deployment with
`sqlite3`:

```sh
rustup target add wasm32-wasip2
make guests
demo=$(mktemp -d)
db="$demo/master.sqlite"
mkdir "$demo/alpha" "$demo/beta"
printf 'Alpha workspace\n' > "$demo/alpha/message.txt"
printf 'Beta workspace\n' > "$demo/beta/message.txt"
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/http_workflow.wasm" "$demo/workflow.wasm"
sqlite3 -bail "$db" < crates/fiberd/migrations/0001_http_registry.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0002_namespace_names.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0003_workflow_sqlite.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0004_workflow_kv.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0005_cron_workflows.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0006_queue_workflows.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0007_event_workflows.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0008_queue_concurrency.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0009_disable_logs.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0010_workflow_sqlite_migrations.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0011_workflow_settings.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0012_deployments.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0013_release_outcomes.sql
sqlite3 -bail "$db" < crates/fiberd/tests/fixtures/deployed_http.sql
sqlite3 -bail "$db" <<SQL
UPDATE workflows
SET component_path = '$demo/workflow.wasm',
    working_directory = '$demo/' || namespace_id,
    database_path = '$demo/' || namespace_id || '.sqlite';
SQL
cargo run --locked -p fiberd -- "$db" 127.0.0.1:3000
```

From another terminal:

```sh
curl -fsS http://127.0.0.1:3000/alpha
curl -fsS --data 'sample' 'http://127.0.0.1:3000/beta?q=1'
curl -i http://127.0.0.1:3000/unknown
```

The first two requests use the same guest binary but print different
namespace labels and workspace contents. The guest also sees the original
method, query, and body. The last request returns `404` without running a
guest. The prototype buffers up to 1 MiB per request or response and limits
requests to five seconds. Press Ctrl-C to stop the daemon.

## Try the SQLite workflow

Using the same `$demo` and `$db`, stop the daemon and deploy the counter guest
on `/alpha`:

```sh
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/examples/sqlite_workflow.wasm" "$demo/counter.wasm"
mkdir -p "$demo/counter-migrations"
printf '%s\n' 'CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, hits INTEGER NOT NULL);' > "$demo/counter-migrations/0001_counters.sql"
sqlite3 -bail "$demo/alpha.sqlite" < "$demo/counter-migrations/0001_counters.sql"
sqlite3 -bail "$db" "UPDATE workflows SET component_path = '$demo/counter.wasm', sqlite_enabled = 1 WHERE route_path = '/alpha';"
cargo run --locked -p fiberd -- "$db" 127.0.0.1:3000
```

From another terminal, `curl -X POST http://127.0.0.1:3000/alpha` increments
the counter and `curl http://127.0.0.1:3000/alpha` reads it. The guest uses the
[typed SQLite interface](../../wit/fiber-sqlite/workflow.wit). `fiberd` opens
only the database in the active deployment; the guest cannot supply a path
or open another database through this interface. Schema setup is done by the
host before serving the deployed workflow.

## Try the KV workflow

Stop the daemon and deploy the KV example on `/beta`:

```sh
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/examples/kv_workflow.wasm" "$demo/kv.wasm"
sqlite3 -bail "$db" "UPDATE workflows SET component_path = '$demo/kv.wasm', kv_enabled = 1 WHERE route_path = '/beta';"
cargo run --locked -p fiberd -- "$db" 127.0.0.1:3000
```

From another terminal:

```sh
curl -fsS -X PUT --data-binary 'persistent value' http://127.0.0.1:3000/beta
curl -fsS http://127.0.0.1:3000/beta
curl -fsS -X DELETE http://127.0.0.1:3000/beta
```

`fiberd` creates `resources.sqlite` beside the master database when it loads
any KV-enabled workflow. Values survive a restart. The guest calls the
[typed KV interface](../../wit/fiber-kv/workflow.wit) with keys and values
only; the daemon selects the namespace and workflow scope.

## Try a cron workflow

Stop the daemon and add a schedule alongside the HTTP routes:

```sh
mkdir -p "$demo/report"
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/examples/cron_workflow.wasm" "$demo/cron.wasm"
sqlite3 -bail "$db" <<SQL
INSERT INTO workflows (
    namespace_id, workflow_id, revision, cron_expression,
    component_path, working_directory, database_path
) VALUES (
    'beta', 'report', 'v1', '*/5 * * * * *',
    '$demo/cron.wasm', '$demo/report', '$demo/report.sqlite'
);
SQL
cargo run --locked -p fiberd -- "$db" 127.0.0.1:3000
```

The [cron guest](../fiber-guest/examples/cron_workflow.rs) appends a line to
`$demo/report/ticks.txt` every five seconds with its workflow identity, the
scheduled timestamp in Unix milliseconds, and the namespace's `LABEL`.
HTTP routes keep working while it runs.

Schedules use UTC, with five fields or an optional leading seconds field. A
workflow does not overlap with itself or replay ticks it missed. The prototype
limits cron runs to five seconds and up to 16 simultaneous cron invocations;
ticks skipped for lack of capacity are not retried.

## Try a queue workflow

Stop the daemon and deploy an HTTP producer on `/alpha` and a queue consumer
in the same namespace:

```sh
mkdir -p "$demo/report-worker"
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/examples/queue_producer.wasm" "$demo/producer.wasm"
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/examples/queue_workflow.wasm" "$demo/consumer.wasm"
sqlite3 -bail "$db" <<SQL
UPDATE workflows SET component_path = '$demo/producer.wasm', queue_enabled = 1
WHERE route_path = '/alpha';
INSERT INTO workflows (
    namespace_id, workflow_id, revision, queue_key,
    component_path, working_directory, database_path
) VALUES (
    'alpha', 'report-worker', 'v1', 'reports',
    '$demo/consumer.wasm', '$demo/report-worker', '$demo/report-worker.sqlite'
);
SQL
cargo run --locked -p fiberd -- "$db" 127.0.0.1:3000
```

From another terminal, `curl -fsS --data 'weekly report' http://127.0.0.1:3000/alpha`
returns a job ID. The worker writes the payload to `$demo/report-worker/<job-id>.txt`
and then acknowledges it. The producer needs `queue_enabled = 1` to enqueue.
The consumer gets its leased job handle from its trigger.

Jobs are stored in `resources.sqlite`. `fiberd` leases a job for 30 seconds;
the receiving guest may renew the lease or acknowledge the job through the
[WIT job resource](../../wit/fiber-queue/workflow.wit). A run that finishes
without acknowledging leaves the job available after expiry. Use the stable
job ID to make effects safe to repeat. Each namespace can have only one
subscriber per delivery key, and pending jobs do not need an active subscriber.
Set `queue_concurrency` on a queue workflow to allow up to 16 simultaneous jobs
for its key. The daemon shares 16 queue slots across all subscriptions.
Concurrent jobs may complete out of order. Once a lease expires, a new attempt
can start even if the previous guest is still running.

## Try a durable event workflow

Stop the daemon and deploy a publisher plus two subscribers in `alpha`:

```sh
mkdir -p "$demo/listener-a" "$demo/listener-b"
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/examples/event_publisher.wasm" "$demo/publisher.wasm"
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/examples/event_workflow.wasm" "$demo/event-workflow.wasm"
sqlite3 -bail "$db" <<SQL
UPDATE workflows SET component_path = '$demo/publisher.wasm',
    queue_enabled = 0, events_enabled = 1
WHERE route_path = '/alpha';
INSERT INTO workflows (
    namespace_id, workflow_id, revision, event_name,
    component_path, working_directory, database_path
) VALUES
    ('alpha', 'listener-a', 'v1', 'report',
     '$demo/event-workflow.wasm', '$demo/listener-a', '$demo/listener-a.sqlite'),
    ('alpha', 'listener-b', 'v1', 'report',
     '$demo/event-workflow.wasm', '$demo/listener-b', '$demo/listener-b.sqlite');
SQL
cargo run --locked -p fiberd -- "$db" 127.0.0.1:3000
```

From another terminal, `curl -fsS --data 'daily report' http://127.0.0.1:3000/alpha`
returns the event ID. Each subscriber writes the same payload to its own
`reports/<event-id>.txt`. Publishing persists the event and its subscriber
deliveries together in `resources.sqlite`. Later subscriptions do not receive
previously published events.

The daemon acknowledges each delivery at the guest handler's entry boundary.
If the guest cannot start, `fiberd` retries up to three total attempts and
retains exhausted deliveries. A failure after handler entry does not trigger
another delivery. If the daemon stops after entry but before the acknowledgement
commits, the subscriber may see the same event ID again.

## Registry API and tests

Call `Registry::load` inside a Tokio runtime at startup or when refreshing
the registry. Pass the request URI's path to `resolve`. It returns the active
workflow, its named namespace, and that namespace's environment, or `None` for
an unmatched path. Use `namespace(id)` to look up a namespace that has no
HTTP route yet.
Run `make test` to build the guests and run the integration tests, including
real HTTP requests and scheduled invocations. When writing deployments, enable SQLite
foreign keys on each writer connection and publish active records in a
transaction.
