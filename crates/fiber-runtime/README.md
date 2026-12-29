# fiber-runtime

`fiber-runtime` is the library that runs guests in Fiber. It uses Wasmtime
52.0.1 to load WebAssembly components from disk and invoke their WASI Preview 2
command entry point. Each run gets a fresh Wasmtime store, WASI context, and
resource table, so the host can configure capabilities separately for each guest.

## Run a component

```rust
use fiber_runtime::{ExecutionConfig, Runtime, RuntimeError};

fn main() -> Result<(), RuntimeError> {
    let runtime = Runtime::new()?;
    let component = runtime.compile("guest.wasm")?;
    let result = runtime.execute(&component, ExecutionConfig::default())?;
    println!("{:?}", result.status);
    Ok(())
}
```

`compile` loads a file, and `compile_bytes` accepts WebAssembly bytes or
component text in memory. Both return an opaque `CompiledComponent`. Borrow
it in `execute` to reuse it with different configurations on the runtime that
compiled it. Guest returns, exits, traps, and resource-limit outcomes are
reported in `ExecutionResult`; host failures return a `RuntimeError` with a
stage and an error source.

The public types are available directly under `fiber_runtime`. The private
[`backend`](src/backend/mod.rs) handles the Wasmtime store, WASI setup, and
the epoch worker, which stops when the runtime is dropped.

## Run an HTTP component

`WorkflowRuntime` links the standard WASI Preview 2 HTTP interfaces asynchronously.
It validates a component's HTTP handler at compile time and opens a fresh
store per request. Its prototype API accepts and returns buffered HTTP bodies;
outgoing HTTP requests from the guest are denied. See the
[`fiberd` prototype](../fiberd/README.md#run-the-http-prototype) for a working
guest and listener.

An embedding can attach a host-selected `fiber_sqlite::Database` through
`WorkflowExecutionConfig`. Components may import `fiber:sqlite/database@0.1.0`;
operations return `not-enabled` if the embedding supplies no database.

An embedding can also attach a host-selected `fiber_kv::Keyspace`. Components
may import `fiber:kv/keyspace@0.1.0` and use `get`, `set`, and `delete` without
supplying a namespace or workflow ID. Calls likewise return `not-enabled`
when no keyspace is attached.

## Run a cron component

`WorkflowRuntime::compile_cron` validates a component that exports
[`fiber:cron/handler@0.1.0`](../../wit/fiber-cron/workflow.wit).
`execute_cron` takes the scheduled context and reports an `ExecutionStatus`.
It uses the same per-invocation WASI store and host capabilities as HTTP.
The daemon owns scheduling and overlap policy.

## Run a queue component

`WorkflowRuntime::compile_queue` validates a component that exports the
[`fiber:queue` handler](../../wit/fiber-queue/workflow.wit). `execute_queue`
passes it a host-owned job resource for one delivery attempt. Dropping the
handle or returning from the handler does not acknowledge the job. The daemon
can also attach a namespace queue through `WorkflowExecutionConfig` for guests
allowed to enqueue.

## Run an event component

`WorkflowRuntime::compile_event` validates the
[`fiber:events` handler](../../wit/fiber-events/workflow.wit). `execute_event`
passes the guest immutable event data and signals the daemon when Wasmtime
enters the handler, after instantiation succeeds. The daemon owns durable
acknowledgement and pre-start retries. An embedding can attach a
namespace-scoped event publisher through `WorkflowExecutionConfig`.

## Per-execution configuration

[`ExecutionConfig`](src/config.rs) controls what the guest receives and can
access:

| Setting | Current behavior |
| --- | --- |
| Arguments and environment | Supply explicit values; both start empty. |
| Filesystem | Preopen host directories at guest paths as read-only or read-write. No directories are mounted by default. |
| Network | Host network access is disabled by default and can be enabled as a whole. |
| Standard input | Empty by default; can inherit host stdin or read from supplied bytes. |
| Standard output and error | Discarded by default. Set `stdio.output` to a [`fiber-log`](../fiber-log/README.md) invocation output to capture both streams. |
| Fuel | Uses the configured Wasmtime fuel budget, or `u64::MAX` when unset. |
| Timeout | Sets an approximate deadline in milliseconds. No practical deadline is imposed when unset. |
| Memory | `memory_limit` caps the initial size and growth of each guest linear memory independently. A request rejected by the cap returns `MemoryExceeded`. An out-of-bounds access is reported as `Trapped`. The cap does not cover total host memory. |

The runtime ticks the Wasmtime engine approximately once per millisecond.
Epoch interruption applies while Wasm is executing and does not interrupt
blocking synchronous WASI calls.
