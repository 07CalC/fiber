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
use fiber_sdk::http;

struct Hello;

impl http::Handler for Hello {
    fn handle(req: http::Request) -> Result<http::Response, http::RequestError> {
        let name = req.query_param("name").unwrap_or("Fiber");
        Ok(http::text(http::StatusCode::OK, format!("Hello from {name}!\n")))
    }
}

http::serve!(Hello);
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

## Read an HTTP request

| Use | Request API |
| --- | --- |
| Request target | `req.method()`, `req.path()`, `req.path_with_query()`, `req.scheme()`, `req.authority()` |
| Query | `req.query_param("name")`, `req.query_values("tag")`, `req.query_params()`, or `req.query::<Filter>()?` |
| Headers | `req.header("authorization")`, `req.header_bytes("x-token")`, `req.header_values("accept")`, `req.headers()`, `req.content_type()` |
| Body | `req.body_bytes()?`, `req.body_bytes_with_limit(64 * 1024)?`, `req.text()?`, `req.json::<Input>()?`, `req.form::<Input>()?` |

Use `#[derive(serde::Deserialize)]` on your own types for typed query,
JSON, or form data. Add Serde with its `derive` feature to your workflow crate.
Query parameters are URL-decoded, and `query_values` preserves repeated keys.
Header names are case-insensitive; use `header_bytes` for values that aren't UTF-8.

Body helpers share the same buffered bytes, so you can read or decode the body
more than once without consuming the stream again. `http::serve!` turns a
returned `RequestError` into a 400 response, or 413 if a body limit is exceeded.
Use the original `http::Guest` and `http::export!` if you need direct WASI
streams and response resources, or convert an `IncomingRequest` using
`http::Request::try_from`.

## Guest APIs

| Module | What it provides | Example |
| --- | --- | --- |
| `http` | `Handler`, `serve!`, request helpers, and low-level WASI HTTP types | [Inspect request](../fiber-guest/examples/inspect_request.rs) |
| `kv` | `get`, `set`, `delete` | [KV workflow](../fiber-guest/examples/kv_workflow.rs) |
| `sqlite` | `execute`, `query`, `Value`, `QueryResult` | [SQLite workflow](../fiber-guest/examples/sqlite_workflow.rs) |
| `queue` | `enqueue`, `Job`, `Guest`, `export!` | [Producer](../fiber-guest/examples/queue_producer.rs), [worker](../fiber-guest/examples/queue_workflow.rs) |
| `events` | `publish`, `Event`, `Guest`, `export!` | [Publisher](../fiber-guest/examples/event_publisher.rs), [subscriber](../fiber-guest/examples/event_workflow.rs) |
| `cron` | `Context`, `Guest`, `export!` | [Cron workflow](../fiber-guest/examples/cron_workflow.rs) |

Export the handler for your manifest's trigger. For instance, an HTTP workflow
that calls `queue::enqueue` uses `http::serve!`; a queue worker uses
`queue::export!`. Set the relevant [permissions](../fiber-cli/README.md#workflow-manifest)
in `fiber.toml` when calling host functions.
