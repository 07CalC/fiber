# fiberd

`fiberd` can serve a deployed WASI Preview 2 HTTP component over HTTP/1. It
loads a read-only snapshot of the master SQLite database through Tokio, checks
and compiles the components at startup, and uses the in-memory snapshot for
exact-path routing. Each request runs in a fresh store with its namespace's
environment variables and its workflow directory mounted at `/`.

[`migrations/0001_http_registry.sql`](migrations/0001_http_registry.sql) defines
the initial schema for namespace IDs, plain environment variables, and active
HTTP deployments. [`0002_namespace_names.sql`](migrations/0002_namespace_names.sql)
adds required display names and uses each existing namespace's ID as its
initial name. Display names can change; routes and resource scope still use
the stable ID. Each deployment records its revision and provisioned
component, working directory, and database paths. Store absolute paths in
deployment records. The registry loader neither provisions nor opens those
resources; the daemon loads the component and opens the guest mount when needed.
Secret values must not be stored in `namespace_environment`; secret
resolution and guest SQLite access are not part of the HTTP prototype.

For an existing version-1 database, apply only `0002_namespace_names.sql`
before loading it with `fiberd`. The registry loader does not run migrations.

## Run the HTTP prototype

From the workspace root, build the guest and seed a temporary deployment with
`sqlite3`:

```sh
rustup target add wasm32-wasip2
make guests
demo=$(mktemp -d)
db="$demo/master.sqlite"
mkdir "$demo/alpha" "$demo/beta"
printf 'Alpha workspace\n' > "$demo/alpha/message.txt"
printf 'Beta workspace\n' > "$demo/beta/message.txt"
cp "${CARGO_TARGET_DIR:-target}/wasm32-wasip2/release/http_workflow.wasm" "$demo/workflow.wasm"
sqlite3 -bail "$db" < crates/fiberd/migrations/0001_http_registry.sql
sqlite3 -bail "$db" < crates/fiberd/migrations/0002_namespace_names.sql
sqlite3 -bail "$db" < crates/fiberd/tests/fixtures/deployed_http.sql
sqlite3 -bail "$db" <<SQL
UPDATE http_workflows
SET component_path = '$demo/workflow.wasm',
    working_directory = '$demo/' || namespace_id,
    database_path = '$demo/' || namespace_id || '.sqlite';
SQL
cargo run --locked -p fiberd -- "$db" 127.0.0.1:3000
```

From another terminal:

```sh
curl -fsS http://127.0.0.1:3000/alpha
curl -fsS --data 'sample' 'http://127.0.0.1:3000/beta?q=1'
curl -i http://127.0.0.1:3000/unknown
```

The first two requests use the same guest binary but print different
namespace labels and workspace contents. The guest also sees the original
method, query, and body. The last request returns `404` without running a
guest. The prototype buffers up to 1 MiB per request or response and limits
requests to five seconds. Press Ctrl-C to stop the daemon.

## Registry API and tests

Call `HttpRegistry::load` inside a Tokio runtime at startup or when refreshing
the registry. Pass the request URI's path to `resolve`. It returns the active
workflow, its named namespace, and that namespace's environment, or `None` for
an unmatched path. Use `namespace(id)` to look up a namespace that has no
HTTP route yet.
Run `make test` to build the guest and run the integration tests, including
real HTTP requests to the WASI guest. When writing deployments, enable SQLite
foreign keys on each writer connection and publish active records in a
transaction.
