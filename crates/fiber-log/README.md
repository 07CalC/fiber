# fiber-log

`fiber-log` sends structured service and invocation records to a console or
to JSON Lines files. `fiber dev` sends runtime summaries and guest stdout and
stderr to the terminal's stderr. `[fiber]:` labels runtime messages, and
`[workflow-id]:` labels guest output. `fiber dev --verbose` adds detailed
invocation records. The `fiberd` binary writes `logs/service.jsonl` and
`logs/invocations/<invocation-id>.jsonl` beside its master database.

Each invocation file starts with `invocation_started`. It identifies the
namespace, workflow, revision, and trigger, with trigger-specific context:

| Trigger | Context |
| --- | --- |
| HTTP | Method, request path, matched route, and body size |
| Cron | Expression and scheduled time |
| Queue | Delivery key, job ID, attempt, and payload size |
| Event | Event name and ID, publication time, attempt, and payload size |

The daemon does not copy HTTP queries, headers, request bodies, message
payloads, or environment values into trigger records. Guest stdout and
stderr are captured separately as written; they can contain whatever the
guest chooses to print. Output chunks are stored as `fields.text`, or as
`fields.bytes` when a chunk is not valid UTF-8.

`invocation_finished` records the duration, outcome, and HTTP status where
applicable. Output is capped at 64 KiB and 256 records per invocation. The
writer also drops guest output when its queue is full. Completion records
report the total in `dropped_guest_bytes`. Previously written records stay
readable if an invocation traps or times out. An abrupt daemon exit may leave
an invocation file without a completion record.
