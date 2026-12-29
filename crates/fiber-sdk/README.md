# fiber-sdk

`fiber-sdk` is the Rust guest library for Fiber. It exposes workflow handler
traits, guest types, and host functions as Rust imports. The SDK generates the
bindings from the repository's [WIT interfaces](../../wit/) when Cargo builds
it. A workflow project doesn't need its own WIT files or binding generator.

## Write a workflow

Create a Rust library crate with the following `Cargo.toml`. Point the
dependency at your Fiber checkout; the SDK is not published on crates.io yet.

```toml
[package]
name = "my-workflow"
version = "0.1.0"
edition = "2024"

[lib]
crate-type = ["cdylib"]

[dependencies]
fiber-sdk = { path = "/path/to/fiber/crates/fiber-sdk" }
```

In `src/lib.rs`:

```rust
use fiber_sdk::http::{self, IncomingRequest, ResponseOutparam};

struct Hello;

impl http::Guest for Hello {
    fn handle(_: IncomingRequest, out: ResponseOutparam) {
        http::respond(out, 200, b"Hello from Fiber!\n");
    }
}

http::export!(Hello);
```

In `fiber.toml`:

```toml
schema_version = 1
id = "hello"
revision = "dev"
component = "target/wasm32-wasip2/release/my_workflow.wasm"

[trigger]
type = "http"
path = "/hello"
```

If you don't have `fiber` on your `PATH`, run
`cargo install --locked --path crates/fiber-cli` from the Fiber checkout.
Then, from your workflow directory:

```sh
rustup target add wasm32-wasip2
cargo build --release --target wasm32-wasip2 --target-dir target
fiber dev
```

From another terminal, `curl -fsS http://127.0.0.1:3000/hello` returns
`Hello from Fiber!`. Rebuild and restart `fiber dev` after editing the handler.

## Guest APIs

| Module | What it provides | Example |
| --- | --- | --- |
| `http` | `Guest`, `export!`, WASI HTTP types, and `respond` | [HTTP workflow](../fiber-guest/src/http_workflow.rs) |
| `kv` | `get`, `set`, `delete` | [KV workflow](../fiber-guest/examples/kv_workflow.rs) |
| `sqlite` | `execute`, `query`, `Value`, `QueryResult` | [SQLite workflow](../fiber-guest/examples/sqlite_workflow.rs) |
| `queue` | `enqueue`, `Job`, `Guest`, `export!` | [Producer](../fiber-guest/examples/queue_producer.rs), [worker](../fiber-guest/examples/queue_workflow.rs) |
| `events` | `publish`, `Event`, `Guest`, `export!` | [Publisher](../fiber-guest/examples/event_publisher.rs), [subscriber](../fiber-guest/examples/event_workflow.rs) |
| `cron` | `Context`, `Guest`, `export!` | [Cron workflow](../fiber-guest/examples/cron_workflow.rs) |

Export the handler for your manifest's trigger. For instance, an HTTP workflow
that calls `queue::enqueue` still uses `http::export!`; a queue worker uses
`queue::export!`. Set the relevant [permissions](../fiber-cli/README.md#workflow-manifest)
in `fiber.toml` when calling host functions.
