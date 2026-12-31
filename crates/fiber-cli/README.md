# fiber-cli

`fiber dev` reads `./fiber.toml` and starts the `fiberd` service in the same
process, running either a standalone workflow or a whole namespace. It never
looks in parent directories. The listen address defaults to `127.0.0.1:3000`.
Set `[dev].listen` in the entry manifest or override it with
`--listen 127.0.0.1:8080`. Press Ctrl-C to stop it.

The startup banner shows the bound URL, namespace, and each workflow's
trigger and enabled permissions.

Runtime messages use `[fiber]:`. HTTP requests get an access line, and queue,
cron, and event runs get a line when the handler finishes. When a guest writes
to stdout or stderr, Fiber announces the invocation before showing its output.
Guest lines stream as they arrive, prefixed with the workflow ID:

```text
[fiber]: QUEUE reports/report-worker key="reports" job=6d3a5751467e41cc9c4abc00e82bb408 attempt=1 started
[report-worker]: Saved report 6d3a5751467e41cc9c4abc00e82bb408
[fiber]: QUEUE reports/report-worker key="reports" job=6d3a5751467e41cc9c4abc00e82bb408 attempt=1 handler ok 5ms
[fiber]: GET /message 4ms
```

Queue `handler ok` means the handler returned successfully. Use `fiber inspect job`
with the job ID to see if the job is still outstanding. In a terminal, Fiber
uses bright white for information and guest stdout, yellow for warnings, and red for
errors and guest stderr. Set `NO_COLOR` to disable colors. The startup banner
goes to stdout; the combined log stream goes to stderr. Run `fiber dev --verbose` to
also see full invocation records, including invocation IDs and runtime errors.
See [`fiber-log`](../fiber-log/README.md) for production log locations and output limits.

Set `enabled = false` under `[logging]` in a workflow manifest to discard its
invocation logs, HTTP access lines, and guest stdout and stderr. The same
setting in a namespace manifest silences every workflow in that namespace.
Logging defaults to enabled. The setting applies even with `--verbose`.

## Start a project

With `fiber` and Rust installed:

```sh
fiber init my-reports
cd my-reports
rustup target add wasm32-wasip2
fiber check
cargo build --release
fiber dev
```

From another terminal, send a report:

```sh
curl -fsS --data 'weekly report' http://127.0.0.1:3000/reports
```

`fiber init` creates a namespace manifest, a Rust workspace, an HTTP producer
and queue worker, the SDK they use, and a README with instructions for checking
the worker's output. Run `fiber init` without a directory to initialize the
current directory. It leaves existing files in place and refuses to overwrite
any file required by the starter project.

## Try it with curl

From the repository root:

```sh
rustup target add wasm32-wasip2
make guests cli
target_dir=$(cd "${CARGO_TARGET_DIR:-target}" && pwd)
demo=$(mktemp -d)
cp examples/http/fiber.toml "$demo/"
cp "$target_dir/wasm32-wasip2/release/examples/kv_workflow.wasm" "$demo/"
cd "$demo"
"$target_dir/debug/fiber" dev
```

From another terminal:

```sh
curl -fsS -X PUT --data 'hello from Fiber' http://127.0.0.1:3000/message
curl -fsS http://127.0.0.1:3000/message
```

The first request stores the message; the second returns `hello from Fiber`.
Restart `fiber dev` in the same directory and the message is still there.

## Workflow manifest

To write your own Rust workflow, start with the [Rust SDK quickstart](../fiber-sdk/README.md#write-a-workflow).

A workflow manifest can run on its own or belong to a namespace.

```toml
kind = "workflow"
schema_version = 1
id = "submit-report"
name = "Submit a report"
description = "Accepts requests and queues them for processing."
component = "submit_report.wasm"

[trigger.http]
path = "/reports"

[resources]
queue = true

[env]
SERVICE_ROLE = "intake"

[runtime]
timeout = "3s"
memory = "32 MiB"
```

Keep `id` stable across deployments to keep the workflow's files and database.
IDs can contain lowercase ASCII letters, digits, hyphens, and underscores.
`name` and `description` give it human-readable labels. Component and migration
paths are relative to the workflow manifest. `fiber dev` labels deployments
`dev` by default. The production control plane supplies the deployment revision.

Select exactly one trigger.

| Table | Field |
| --- | --- |
| `[trigger.http]` | `path`, such as `/reports` |
| `[trigger.cron]` | `expression`, such as `*/5 * * * * *` |
| `[trigger.queue]` | `key`, the exact delivery key |
| `[trigger.event]` | `name`, the exact event name |

Queue subscriptions accept an optional `concurrency` from 1 to 16, defaulting
to 1. The daemon runs at most 16 queue jobs at once across all subscriptions.
Concurrent jobs may finish out of order. Each job requires an explicit
acknowledgement. A lease lasts 30 seconds from claim or renewal, and an expired
lease makes the job available for another attempt.

The optional `[resources]` flags are `kv`, `queue`, and `events`. Set
`queue = true` to use the namespace queue, or `events = true` to publish
namespace events. A workflow's trigger supplies its subscription and any
delivery handle. Include `[resources.sqlite]` to access the workflow database.

`[runtime]` accepts `memory` in B, KiB, MiB, or GiB and `timeout` in ms, s, or
m, using positive whole numbers. A workflow setting overrides its namespace
default. The daemon caps memory at 64 MiB per guest linear memory and caps
timeouts at 5 seconds for HTTP, cron, and events, and 120 seconds for queues.

### SQLite migrations

Set the SQL directory under the workflow's SQLite resource.

```toml
[resources.sqlite]
migrations = "migrations"
```

The path is relative to that workflow's manifest. Put files such as
`0001_create_counters.sql` and `0002_add_updated_at.sql` in the directory.
Run `fiber migrate` from the standalone workflow or namespace directory to
apply pending files in version order to each configured workflow's persistent
`workflow.sqlite`. You can run it before building the WASM components or
while `fiber dev` is running. For a schema change that requires new guest
code, stop `fiber dev`, migrate, then start it with the rebuilt component.

```sh
fiber migrate
fiber dev
```

Run `fiber migrate` again after adding a SQL file. `fiber dev` uses the
schema already present in each workflow database.

Each workflow's pending files run in one transaction. Leave committed files
in place and append a higher-numbered file for new changes. Fiber tracks names
and checksums per database and rejects edits to applied files. Write ordinary
SQLite schema and data statements. Fiber owns the transaction and connection
settings.

See the [production deployment hook](../fiberd/README.md#workflow-sqlite-migrations)
for applying the same migrations during deployment.

## Run a namespace

A namespace manifest groups workflows under one listener and sets shared
configuration.

```toml
kind = "namespace"
schema_version = 1
id = "reports"
name = "Reports"
description = "Collects and processes scheduled reports."
workflows = ["workflows/submit-report", "workflows/report-worker"]

[env]
REGION = "primary"

[defaults.runtime]
memory = "64 MiB"

[logging]
enabled = true

[dev]
listen = "127.0.0.1:3000"

[dev.env]
REGION = "local"
```

Paths in `workflows` are relative to the namespace manifest and stay inside
the namespace directory. Omit the list to discover immediate subdirectories
of `workflows/` that contain a manifest. Workflow IDs, HTTP paths, and queue keys
must be unique within the namespace. Multiple workflows can subscribe to the
same event.

Environment entries are plain strings. For local development, Fiber applies
the namespace's `[env]` and then its `[dev.env]`, followed by the workflow's
`[env]` and then its `[dev.env]`. Production deployment uses the plain
`[env]` tables. Use `[dev].listen` on the manifest passed to `fiber dev`.
Run from a workflow directory to start that workflow on its own in the local
`dev` namespace.

Existing version 1 manifests still work with a discovery directory string,
`[trigger].type`, `[permissions]`, top-level `disable_logs`, and the previous
`[sqlite]` table. The expanded syntax also uses `schema_version = 1`.

### Check the configuration

Run `fiber check` before building or running a project. It validates its
manifests and prints resolved local settings, including where environment
values and limits came from.

### Try the reports namespace

From the repository root, after `make guests cli`:

```sh
target_dir=$(cd "${CARGO_TARGET_DIR:-target}" && pwd)
demo=$(mktemp -d)
cp -R examples/reports/. "$demo/"
cp "$target_dir/wasm32-wasip2/release/examples/queue_producer.wasm" "$demo/workflows/submit-report/"
cp "$target_dir/wasm32-wasip2/release/examples/queue_workflow.wasm" "$demo/workflows/report-worker/"
echo "Reports project: $demo"
cd "$demo"
"$target_dir/debug/fiber" dev
```

From another terminal, run:

```sh
job_id=$(curl -fsS --data 'weekly report' http://127.0.0.1:3000/reports)
echo "$job_id"
```

The HTTP workflow enqueues the report. The queue worker writes
`.fiber/namespaces/reports/workflows/report-worker/files/<job-id>.txt` under
the printed project directory and acknowledges the job. To run only the HTTP
workflow, start `fiber dev` from `workflows/submit-report` on a free port. It
will accept jobs into its own local queue without starting a worker.

## Deploy a namespace

Use the namespace directory containing `fiber.toml` and prebuilt WASM
components. Use a dedicated data directory shared by the deploy CLI and
`fiberd` under the same OS account. The example grants queue access to the
reports namespace.

```sh
mkdir -p ./fiber-data
fiber deploy plan ./reports --database ./fiber-data/master.sqlite --allow queue
fiber deploy apply ./reports --database ./fiber-data/master.sqlite --allow queue
fiberd ./fiber-data/master.sqlite 127.0.0.1:3000
```

From another terminal, use the status command to see whether the daemon is
running and whether the release is pending, active, or failed.

```sh
fiber deploy status --database ./fiber-data/master.sqlite
```

Use `history` to see recent releases newest first without changing the
registry. Each row shows the release ID, namespace, publication time, and
activation outcome. Pass `--namespace` to filter by namespace. The command
shows the latest 20 matching releases.

```sh
fiber deploy history --database ./fiber-data/master.sqlite --namespace reports
```

Outcomes are `pending`, `activated`, `failed: <error>`, or `unknown`.
`activated` means the daemon activated that release at some point. Failed
outcomes remain in history after a later release succeeds. For version 12
registries, Fiber can recover the outcomes of the current desired and serving
releases. Earlier outcomes appear as `unknown`, and registries that predate
managed releases report an empty history.

With the daemon running, use `apply --wait` to wait for activation and get a
nonzero exit code if the daemon rejects the release or activation times out.
The first `apply` can run before the daemon starts. From the namespace directory,
you can omit the project argument and run
`fiber deploy apply --database ../fiber-data/master.sqlite --allow queue --wait`.

`plan` validates components, checks route conflicts, and lists pending SQL.
`apply` copies the artifacts to a release directory, provisions workflow
storage, runs SQL migrations for the target namespace, and publishes the
desired release. Pass `--allow` with the resource grants you approve for this
deployment. Production uses the manifests' `[env]` values.

Deploy subsequent releases with the same commands while `fiberd` is
running. Keep workflow IDs stable to reuse their data. Use backward-compatible
SQL migrations for live upgrades because the previous revision can still
serve while migrations run. Each workflow database commits independently.
If a later migration fails, earlier workflow databases can already have the
new schema while the previous release is still active. See
[daemon activation and storage layout](../fiberd/README.md#control-plane-deployments).

## Inspect a local deployment

From the directory where you started `fiber dev`, run:

```sh
fiber inspect
fiber inspect job "$job_id"
```

`fiber inspect` lists each deployed workflow's revision, trigger, enabled
permissions, disabled logging, and host directory mounted at guest `/`. It reads the last
successful deployment, even if the manifests have changed or `fiber dev` has
stopped.

`fiber inspect job` looks up an outstanding queue job in that deployment's
namespace. It shows the delivery key, attempt count, and which workflow is
configured to consume it. `pending` means it has never been claimed; `leased`
means a delivery attempt still holds the job; `ready to retry` means the lease
expired and a consumer can claim it again. Acknowledgement removes the job, so
a missing ID does not tell you whether it completed. Inspection works while
`fiber dev` runs and does not change the deployment or queue.

## Local state

`fiber dev` keeps the registry and durable services under `.fiber/service/`
in the directory it starts from. A standalone workflow uses a local `dev`
namespace and creates these paths as needed:

```text
.fiber/
  service/
    master.sqlite
    resources.sqlite
  workflows/
    <id>/
      files/
      workflow.sqlite
```

Only `files/` is mounted at `/` in the guest. Keep the workflow ID stable to
reuse its files, SQLite database, and KV data across revisions. A named namespace
keeps its workflow directories under `.fiber/namespaces/<namespace-id>/workflows/`
(the `dev` namespace uses `.fiber/workflows/`). Queues and events are shared
within the namespace. Removing a manifest undeploys its workflow on the next
successful start without deleting its state. Keep `.fiber/` out of version control.
