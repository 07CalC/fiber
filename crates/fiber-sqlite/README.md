# fiber-sqlite

`fiber-sqlite` runs one parameterized statement at a time against an existing
SQLite database selected by the host. SQLite work runs on Tokio's blocking
pool. The host chooses which workflow can access a database. Hosts can call
`fiber_sqlite::migrate` during deployment to create or upgrade that database
from numbered SQL files.

Queries are read-only. Writes can insert, update, or delete rows; the schema
must already exist. The guest cannot attach another database, run schema or
transaction commands, or load extensions. Queries can use basic SQLite
aggregates and string or numeric functions. The connection bounds statement
size, query results, and time spent executing SQLite instructions.

The guest contract is [`fiber:sqlite@0.1.0`](../../wit/fiber-sqlite/workflow.wit).
