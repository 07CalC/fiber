# Fiber

Fiber is an early-stage Rust project for running WebAssembly components as
WASI Preview 2 commands. A host application can configure each guest run
independently: what arguments and environment it sees, which directories it
can access, and how its input and output are connected.

The workspace currently provides a Wasmtime-based runtime, a demo CLI, and
example guests. It also has an initial workflow data type; workflow execution
is not implemented yet.

[`fiberd`](docs/fiberd.md) is the planned service above the runtime. It will
route requests to workflows within namespaces, schedule runs, and manage
workflow storage and messaging.

## Get started

From the repository root, use a current Rust toolchain with the `wasm32-wasip2`
target:

```sh
rustup target add wasm32-wasip2
cargo build --locked -p fiber-guest --target wasm32-wasip2 --release --bins
cargo run --locked -p fiber-cli
```

This builds the example guests and runs the CLI demo. See the
[CLI README](crates/fiber-cli/README.md) for what to expect.

## Crates

| Crate | Start here if you want to… |
| --- | --- |
| [`fiber-runtime`](crates/fiber-runtime/README.md) | Embed Fiber in a Rust application or configure what a guest can access. |
| [`fiber-cli`](crates/fiber-cli/README.md) | Run the demo or see how a host calls the runtime. |
| [`fiber-guest`](crates/fiber-guest/README.md) | Build example components that exercise WASI capabilities. |
| [`fiber-core`](crates/fiber-core/README.md) | See the workflow data model and what it currently represents. |
| [`fiber-log`](crates/fiber-log/README.md) | See the experimental binary log storage. |
