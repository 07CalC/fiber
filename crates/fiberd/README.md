# fiberd

The first piece of the Fiber daemon is the deployed HTTP registry. It loads a
read-only snapshot of the master SQLite database through Tokio. Route lookups
use the in-memory snapshot; they do not read SQLite or deployment manifests.

[`migrations/0001_http_registry.sql`](migrations/0001_http_registry.sql) defines
the initial schema for namespace IDs, plain environment variables, and active
HTTP deployments. Each deployment records its revision and provisioned
component, working directory, and database paths. Store absolute paths in
deployment records. The loader neither provisions nor opens those resources.
Secret values must not be stored in `namespace_environment`; secret
references and resolution are outside this first slice.

## Reference fixture

From the workspace root, create a fresh example database with `sqlite3`:

```sh
db=$(mktemp)
sqlite3 -bail "$db" < crates/fiberd/migrations/0001_http_registry.sql
sqlite3 -bail "$db" < crates/fiberd/tests/fixtures/deployed_http.sql
```

The fixture gives two namespaces the same workflow ID, with distinct routes,
environment variables, and resource paths. The paths are illustrative; the
fixture does not require components or workflow databases to exist.

Call `HttpRegistry::load` inside a Tokio runtime at startup or when refreshing
the registry. Pass the request URI's path to `resolve`. It returns the active
workflow with that namespace's environment, or `None` for an unmatched path.
There is no HTTP listener yet.

Run `cargo test -p fiberd` to exercise the schema and loader against real
temporary SQLite databases. When writing deployments, enable SQLite foreign
keys on each writer connection and publish the active records in a transaction.
