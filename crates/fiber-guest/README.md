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

The demo CLI runs only `trap`. To try the others, load their components
through [`fiber-runtime`](../fiber-runtime/README.md) with the relevant
execution settings.
