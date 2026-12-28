# fiber-kv

`fiber-kv` stores workflow keys in the daemon's service SQLite database. The
daemon chooses the namespace and workflow when it creates a `Keyspace`; callers
can only supply keys and values. Reads, replacements, and deletions run off
Tokio's async workers.

Keys are nonempty UTF-8 strings of at most 1024 bytes. Values are byte strings
of at most 64 KiB. An empty value differs from a missing key. `delete` reports
whether a key existed. Each `set` or `delete` is a single atomic statement.

The guest interface is [`fiber:kv@0.1.0`](../../wit/fiber-kv/workflow.wit).
