# fiber-cli

`fiber-cli` is the runnable demo for Fiber. It shows how a host creates a
[`fiber-runtime`](../fiber-runtime/README.md) instance, loads a component, and
executes it with a per-run configuration.

Follow the [root quickstart](../../README.md#get-started) to build the guests
and run the demo from the repository root. The CLI loads
`target/wasm32-wasip2/release/trap.wasm` relative to the current directory.
The guest currently returns immediately. The CLI prints the execution status
and timings, and reports setup failures as errors.

The component path is hard-coded in [`src/main.rs`](src/main.rs), which uses
the default execution configuration.
