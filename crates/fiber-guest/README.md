# fiber-guest

`fiber-guest` contains small WASI Preview 2 command components that exercise
the runtime from the guest side. They give hosts concrete examples for checking
what a guest sees and how it interacts with WASI.

Build the binaries using the guest build command in the
[root quickstart](../../README.md#get-started). Cargo places the `.wasm` files
under `target/wasm32-wasip2/release/`.

| Binary | What it demonstrates |
| --- | --- |
| [`fs_read`](src/bin/fs_read.rs) | Reads a mounted file and optionally checks it against expected text. |
| [`fs_write`](src/bin/fs_write.rs) | Writes supplied text to a path on a writable mount. |
| [`exit_code`](src/bin/exit_code.rs) | Exercises explicit guest exit through Rust's WASI adapter. |
| [`trap`](src/bin/trap.rs) | A placeholder used by the CLI demo; it currently returns normally. |
| [`http_workflow`](src/http_workflow.rs) | A standard WASI HTTP component that reads the namespace's `LABEL` and `/message.txt` and includes the incoming method, target, and body in its response. Build it with `make guests` and run it through the [fiberd prototype](../fiberd/README.md#run-the-http-prototype). |
| [`sqlite_workflow`](examples/sqlite_workflow.rs) | A WASI HTTP counter using the Fiber SQLite WIT interface. Build it with `make guests` and run it with a [deployed workflow database](../fiberd/README.md#try-the-sqlite-workflow). |
| [`kv_workflow`](examples/kv_workflow.rs) | A WASI HTTP guest that writes, reads, and deletes a value through the Fiber KV WIT interface. Build it with `make guests` and run it on a [KV-enabled workflow](../fiberd/README.md#try-the-kv-workflow). |
| [`cron_workflow`](examples/cron_workflow.rs) | A scheduled guest that records its workflow identity, scheduled timestamp, and namespace label in `/ticks.txt`. See the [fiberd cron demo](../fiberd/README.md#try-a-cron-workflow). |
| [`queue_producer`](examples/queue_producer.rs) | An HTTP guest that enqueues a request body and returns the job ID. |
| [`queue_workflow`](examples/queue_workflow.rs) | A queue guest that writes a file named by job ID, then explicitly acknowledges the delivery. Run both queue guests with the [fiberd queue demo](../fiberd/README.md#try-a-queue-workflow). |
| [`event_publisher`](examples/event_publisher.rs) | An HTTP guest that publishes its POST body as a named event and returns the event ID. |
| [`event_workflow`](examples/event_workflow.rs) | An event subscriber that writes the payload to a file named by event ID. See the [fiberd event demo](../fiberd/README.md#try-a-durable-event-workflow). |

The demo CLI runs only `trap`. To try the others, load their components
through [`fiber-runtime`](../fiber-runtime/README.md) with the relevant
execution settings.
