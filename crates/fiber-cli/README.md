# fiber-cli

`fiber dev` reads `./fiber.toml` and starts the `fiberd` service in the same
process. It listens on `127.0.0.1:3000` by default; override the address with
`--listen 127.0.0.1:8080`. Press Ctrl-C to stop it.

HTTP requests get one console line, such as `GET /message 4ms`. In a terminal
the method and duration are colored by response status. The startup URL is
printed on stdout; request summaries go to stderr. Detailed HTTP invocation
records and guest output are available in the [production logs](../fiber-log/README.md).

## Try it with curl

From the repository root:

```sh
rustup target add wasm32-wasip2
make guests cli
target_dir=$(cd "${CARGO_TARGET_DIR:-target}" && pwd)
demo=$(mktemp -d)
cp examples/http/fiber.toml "$demo/"
cp "$target_dir/wasm32-wasip2/release/examples/kv_workflow.wasm" "$demo/"
cd "$demo"
"$target_dir/debug/fiber" dev
```

From another terminal:

```sh
curl -fsS -X PUT --data 'hello from Fiber' http://127.0.0.1:3000/message
curl -fsS http://127.0.0.1:3000/message
```

The first request stores the message; the second returns `hello from Fiber`.
Restart `fiber dev` in the same directory and the message is still there.

## Project manifest

The [example manifest](../../examples/http/fiber.toml) declares one workflow.
Set `schema_version = 1`, `id`, `revision`, and `component`. IDs can contain
lowercase ASCII letters, digits, hyphens, and underscores. Build the component
separately and reference its path relative to `fiber.toml`. Restart `fiber dev`
to pick up a rebuilt component or a manifest change.

Select one `[trigger]`:

| `type` | Required field |
| --- | --- |
| `http` | `path`, such as `/message` |
| `cron` | `expression`, such as `*/5 * * * * *` |
| `queue` | `key`, the exact delivery key |
| `event` | `name`, the exact event name |

Optional `[permissions]` flags are `sqlite`, `kv`, `queue` (enqueue), and
`events` (publish). They default to `false`.

## Local state

`fiber dev` applies master database migrations and registers the workflow in a
local `dev` namespace. It creates these paths as needed:

```text
.fiber/
  service/
    master.sqlite
    resources.sqlite
  workflows/
    <id>/
      files/
      workflow.sqlite
```

Only `files/` is mounted at `/` in the guest. Keep the workflow ID stable to
reuse its files, SQLite database, and KV data across revisions. Keep `.fiber/`
out of version control.
