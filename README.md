# Fiber

Fiber runs WASI Preview 2 components as workflows. [`fiberd`](docs/fiberd.md)
serves HTTP workflows, schedules cron runs, and delivers durable queue jobs
and events within namespaces. `fiber dev` starts a local instance for a
project, with its state in `./.fiber/`.

## Get started

Use [`fiber init`](crates/fiber-cli/README.md#start-a-project) to create a
namespace with an HTTP producer and queue worker. To write a standalone
workflow, see the [Rust SDK quickstart](crates/fiber-sdk/README.md#write-a-workflow).

## Crates

| Crate | Start here if you want to… |
| --- | --- |
| [`fiber-sdk`](crates/fiber-sdk/README.md) | Write a Rust workflow using Fiber's guest types and functions. |
| [`fiber-runtime`](crates/fiber-runtime/README.md) | Embed Fiber in a Rust application or configure what a guest can access. |
| [`fiber-cli`](crates/fiber-cli/README.md) | Create a project with `fiber init` and run it with `fiber dev`. |
| [`fiberd`](crates/fiberd/README.md) | Serve deployed workflows from a master database. |
| [`fiber-guest`](crates/fiber-guest/README.md) | Build example components that exercise WASI capabilities. |
| [`fiber-core`](crates/fiber-core/README.md) | See the workflow data model and what it currently represents. |
| [`fiber-log`](crates/fiber-log/README.md) | See how service and per-invocation logs are recorded. |
