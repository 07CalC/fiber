# {{namespace}}

This Fiber namespace contains two Rust workflows:

- `submit-report` accepts `POST /reports` and queues the request body.
- `report-worker` receives the job, writes a file named after its ID, and
  acknowledges it.

## Run locally

From this directory, with `fiber` and a current Rust toolchain on your `PATH`:

```sh
rustup target add wasm32-wasip2
fiber check
cargo build --release
fiber dev
```

From another terminal, in the same directory:

```sh
job_id=$(curl -fsS --data 'weekly report' http://127.0.0.1:3000/reports)
cat "{{workflow_root}}/report-worker/files/$job_id.txt"
```

The request returns as soon as the job is queued. If the file isn't there yet,
run `fiber inspect job "$job_id"` to see whether the job is still in the queue.
Use `fiber inspect` to see deployed workflows and the workers' output directories.

## Make it your own

The root `fiber.toml` declares the namespace. Each folder under `workflows/`
has a `fiber.toml` for its trigger and resources, and a `src/lib.rs` for its
handler. Edit the Rust code, rebuild, and restart `fiber dev` to test changes.
The bundled `vendor/` directory supplies the SDK, so your handlers can import
`fiber_sdk` with no WIT setup.

To add a workflow, create its folder under `workflows/` and add the path to
`fiber.toml` and the workspace members in `Cargo.toml`. Run `fiber dev` from an individual workflow
directory to test just that workflow. Files and durable job state stay under
the `.fiber/` directory where you start the service.
