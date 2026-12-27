# fiber-guest

`fiber-guest` contains small WASI Preview 2 command components that exercise
the runtime from the guest side. They give hosts concrete examples for checking
what a guest sees and how it interacts with WASI.

Build the binaries using the guest build command in the
[root quickstart](../../README.md#get-started). Cargo places the `.wasm` files
under `target/wasm32-wasip2/release/`.

| Binary | What it demonstrates |
| --- | --- |
| [`hello`](src/bin/hello.rs) | Writes to both stdout and stderr. |
| [`env`](src/bin/env.rs) | Prints the arguments and environment variables visible to the guest. |
| [`fs`](src/bin/fs.rs) | Attempts reads under `/input` and outside it, then attempts a write to `/output/result.txt`. For a successful input read, provide `/input/data.txt` through a mount; the output write needs a writable `/output` mount. |
| [`input`](src/bin/input.rs) | Reads stdin to EOF, trims it, and prints it in uppercase. |
| [`timeout`](src/bin/timeout.rs) | Sleeps for one second in the CLI demo. |

The demo CLI runs only `timeout`. To try the others, load their components
through [`fiber-runtime`](../fiber-runtime/README.md) with the relevant
execution settings.
