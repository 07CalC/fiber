# fiber-core

`fiber-core` is where Fiber defines its workflow data model. Its only public
type today is [`fiber_core::Workflow`](src/workflow.rs), which has two `String`
fields: `id` and `name`.

The type represents a workflow's identity and display name. It does not define
steps or execute them, and the current CLI demo calls
[`fiber-runtime`](../fiber-runtime/README.md) directly.
