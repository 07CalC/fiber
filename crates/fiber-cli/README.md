# fiber-cli

`fiber-cli` is the runnable demo for Fiber. It shows how a host creates a
[`fiber-runtime`](../fiber-runtime/README.md) instance, loads a component, and
executes it with a per-run configuration.

Follow the [root quickstart](../../README.md#get-started) to build the guests
and run the demo from the repository root. The CLI loads
`target/wasm32-wasip2/release/timeout.wasm` relative to the current directory
and sets a deadline of 950 epoch ticks. The guest sleeps for one second and can
still print `Done sleeping!`: the deadline does not wake a guest blocked in a
synchronous WASI host call.

The component path and deadline are hard-coded in [`src/main.rs`](src/main.rs).
The CLI does not accept a component path or runtime settings as arguments.
