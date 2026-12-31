# Fiber

Fiber runs WASI Preview 2 components as workflows. [`fiberd`](crates/fiberd/README.md)
serves HTTP workflows, schedules cron runs, and delivers durable queue jobs
and events within namespaces. `fiber dev` starts a local instance for a
project, with its state in `./.fiber/`.

## Get started

With Git, curl, a C compiler, and a current [Rust toolchain](https://rustup.rs/)
installed, install `fiber` from source and start the example namespace:

```sh
git clone https://github.com/07CalC/fiber.git
cd fiber
rustup target add wasm32-wasip2
cargo install --locked --path crates/fiber-cli
cd ..
fiber init my-reports
cd my-reports
fiber check
cargo build --release
fiber dev
```

In a second terminal, from `my-reports`, send a report and read the worker's output:

```sh
job_id=$(curl -fsS --data 'weekly report' http://127.0.0.1:3000/reports)
report=".fiber/namespaces/my-reports/workflows/report-worker/files/$job_id.txt"
for attempt in 1 2 3 4 5; do
    [ -s "$report" ] && break
    sleep 1
done
cat "$report"
```

The request returns a job ID; the worker writes `weekly report` asynchronously.
Use [`fiber inspect`](crates/fiber-cli/README.md#inspect-a-local-deployment) to
see the deployed workflows or look up an outstanding job. `fiber dev` shows
guest stdout and stderr by default; `fiber dev --verbose` adds full invocation
details.

See the [CLI guide](crates/fiber-cli/README.md) for manifests and local state, or
the [Rust SDK quickstart](crates/fiber-sdk/README.md#write-a-workflow) for a
standalone workflow.

Use [`fiber deploy plan` and `fiber deploy apply`](crates/fiber-cli/README.md#deploy-a-namespace)
to publish prebuilt workflows to a standalone `fiberd`, and `fiber deploy
history` to inspect recent releases and their activation outcomes.

To deploy over HTTP and manage releases in the dashboard, see the
[control-plane hosting guide](docs/managed-hosting.md). The
[standalone hosting guide](docs/self-hosting.md) covers running `fiberd`
directly. See the [control-plane design](docs/control-plane.md) for the
embedded runtime and deployment lifecycle.

## Crates

| Crate | Start here if you want to… |
| --- | --- |
| [`fiber-sdk`](crates/fiber-sdk/README.md) | Write a Rust workflow using Fiber's guest types and functions. |
| [`fiber-runtime`](crates/fiber-runtime/README.md) | Embed Fiber in a Rust application or configure what a guest can access. |
| [`fiber-cli`](crates/fiber-cli/README.md) | Create a project with `fiber init` and run it with `fiber dev`. |
| [`fiberd`](crates/fiberd/README.md) | Serve deployed workflows from a master database. |
| [`fiber-guest`](crates/fiber-guest/README.md) | Build example components that exercise WASI capabilities. |
| [`fiber-core`](crates/fiber-core/README.md) | See the workflow data model and what it currently represents. |
| [`fiber-log`](crates/fiber-log/README.md) | See how service and per-invocation logs are recorded. |

The [original daemon design draft](docs/fiberd.md) records early plans. Use the
[`fiberd` guide](crates/fiberd/README.md) for current behavior.
