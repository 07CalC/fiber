# fiber-runtime

`fiber-runtime` is the library that runs guests in Fiber. It uses Wasmtime
52.0.1 to load WebAssembly components from disk and invoke their WASI Preview 2
command entry point. Each run gets a fresh Wasmtime store, WASI context, and
resource table, so the host can configure capabilities separately for each guest.

## Run a component

Create a runtime with `Runtime::new`, load a component with `Runtime::compile`,
and pass it to `Runtime::execute` with an `ExecutionConfig`. The
[`fiber-cli` demo](../fiber-cli/src/main.rs) shows the complete sequence.

## Per-execution configuration

[`ExecutionConfig`](src/config.rs) controls what the guest receives and can
access:

| Setting | Current behavior |
| --- | --- |
| Arguments and environment | Supply explicit values; both start empty. |
| Filesystem | Preopen host directories at guest paths as read-only or read-write. No directories are mounted by default. |
| Network | Host network access is disabled by default and can be enabled as a whole. |
| Standard input | Empty by default; can inherit host stdin or read from supplied bytes. |
| Standard output and error | Both inherit the host streams by default and can be discarded. `Capture` is declared but does not capture output yet. |
| Fuel | Uses the configured Wasmtime fuel budget, or `u64::MAX` when unset. |
| Timeout | Sets a Wasmtime epoch deadline. The runtime enables epoch interruption, so set a timeout explicitly: a store without an initial deadline can trap as soon as Wasm starts. |
| Memory | `memory_limit` caps the initial size and growth of each guest linear memory independently. A request rejected by the cap returns `MemoryExceeded`. An out-of-bounds access is reported as `Trapped`. The cap does not cover total host memory. |

The timeout value is measured in epoch ticks. A background thread sleeps for
one millisecond between increments, making the deadline approximate. Epoch
interruption applies while Wasm is executing and does not interrupt blocking
synchronous WASI calls.
