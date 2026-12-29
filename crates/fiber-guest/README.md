# fiber-guest

`fiber-guest` contains small WASI Preview 2 command components that exercise
the runtime from the guest side. They give hosts concrete examples for checking
what a guest sees and how it interacts with WASI.

The workflow examples use [`fiber-sdk`](../fiber-sdk/README.md) for Rust
types, functions, and handler exports.

Build the components with `make guests` from the workspace root. Cargo places the `.wasm` files
under `target/wasm32-wasip2/release/`.

| Binary | What it demonstrates |
| --- | --- |
| [`fs_read`](src/bin/fs_read.rs) | Reads a mounted file and optionally checks it against expected text. |
| [`fs_write`](src/bin/fs_write.rs) | Writes supplied text to a path on a writable mount. |
| [`exit_code`](src/bin/exit_code.rs) | Exercises explicit guest exit through Rust's WASI adapter. |
| [`trap`](src/bin/trap.rs) | A minimal command component that returns normally. |
| [`http_workflow`](src/http_workflow.rs) | A standard WASI HTTP component that reads the namespace's `LABEL` and `/message.txt` and includes the incoming method, target, and body in its response. Build it with `make guests` and run it through the [fiberd prototype](../fiberd/README.md#run-the-http-prototype). |
| [`sqlite_workflow`](examples/sqlite_workflow.rs) | A WASI HTTP counter using the Fiber SQLite WIT interface. Build it with `make guests` and run it with a [deployed workflow database](../fiberd/README.md#try-the-sqlite-workflow). |
| [`kv_workflow`](examples/kv_workflow.rs) | A WASI HTTP guest that writes, reads, and deletes a value through the Fiber KV WIT interface. Build it with `make guests` and run it on a [KV-enabled workflow](../fiberd/README.md#try-the-kv-workflow). |
| [`cron_workflow`](examples/cron_workflow.rs) | A scheduled guest that records its workflow identity, scheduled timestamp, and namespace label in `/ticks.txt`. See the [fiberd cron demo](../fiberd/README.md#try-a-cron-workflow). |
| [`queue_producer`](examples/queue_producer.rs) | An HTTP guest that enqueues a request body and returns the job ID. |
| [`queue_workflow`](examples/queue_workflow.rs) | A queue guest that writes a file named by job ID, then explicitly acknowledges the delivery. Run both queue guests with the [fiberd queue demo](../fiberd/README.md#try-a-queue-workflow). |
| [`event_publisher`](examples/event_publisher.rs) | An HTTP guest that publishes its POST body as a named event and returns the event ID. |
| [`event_workflow`](examples/event_workflow.rs) | An event subscriber that writes the payload to a file named by event ID. See the [fiberd event demo](../fiberd/README.md#try-a-durable-event-workflow). |
| [`http_logging`](examples/http_logging.rs) | An HTTP guest that writes to stdout and stderr. Routes `/trap`, `/timeout`, and `/noisy` exercise failure and output limits when deployed at those paths. |
| [`inspect_request`](examples/inspect_request.rs) | Reads decoded query parameters, repeated headers, and typed JSON or form data through the HTTP SDK. |

Run the KV guest through the [`fiber dev` quickstart](../fiber-cli/README.md#try-it-with-curl)
or load the command components through [`fiber-runtime`](../fiber-runtime/README.md).
