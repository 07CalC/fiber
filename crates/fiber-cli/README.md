# fiber-cli

`fiber dev` reads `./fiber.toml` and starts the `fiberd` service in the same
process, running either a standalone workflow or a whole namespace. It never
looks in parent directories. It listens on `127.0.0.1:3000` by default; override the address with
`--listen 127.0.0.1:8080`. Press Ctrl-C to stop it.

HTTP requests get one console line, such as `GET /message 4ms`. In a terminal
the method and duration are colored by response status. The startup URL is
printed on stdout; request summaries go to stderr. Detailed HTTP invocation
records and guest output are available in the [production logs](../fiber-log/README.md).

## Start a project

With `fiber` and Rust installed:

```sh
fiber init my-reports
cd my-reports
rustup target add wasm32-wasip2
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

The [example manifest](../../examples/http/fiber.toml) declares one workflow
and runs by itself when `fiber dev` starts in its directory.
Set `schema_version = 1`, `id`, `revision`, and `component`. IDs can contain
lowercase ASCII letters, digits, hyphens, and underscores. Build the component
separately and reference its path relative to `fiber.toml`. Restart `fiber dev`
to pick up a rebuilt component or a manifest change.

Select one `[trigger]`:

| `type` | Required field |
| --- | --- |
| `http` | `path`, such as `/message` |
| `cron` | `expression`, such as `*/5 * * * * *` |
| `queue` | `key`, the exact delivery key |
| `event` | `name`, the exact event name |

Optional `[permissions]` flags are `sqlite`, `kv`, `queue` (enqueue), and
`events` (publish). They default to `false`.

## Run a namespace

Use a [namespace manifest](../../examples/reports/fiber.toml) to run several
workflows on one `fiberd` listener:

```toml
kind = "namespace"
schema_version = 1
id = "reports"
name = "Reports"
workflows = "workflows"
```

The `workflows` path is relative to the namespace manifest and must be inside
the namespace directory. `fiber dev` loads any `fiber.toml` in its immediate
subdirectories. Each one is an ordinary workflow manifest and resolves its
component path relative to its own directory. Run `fiber dev` in a workflow
directory to run just that workflow in a standalone `dev` namespace.

Workflow IDs, HTTP paths, and queue keys must be unique within this project.
Multiple workflows can subscribe to the same event. The service starts only
after the full set of workflows has been validated.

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
