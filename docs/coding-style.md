# Fiber coding style

Use Rust 2024, standard `rustfmt`, and concrete types. Keep the normal
execution path readable from top to bottom: resolve the workflow, prepare the
run, invoke the guest, and handle the result. Give a function or module a name
when it owns a distinct responsibility.

## Where code belongs

| Area | Responsibility |
| --- | --- |
| `fiber-runtime` | Embed Wasmtime, configure WASI, invoke components, and report runtime outcomes. Keep Wasmtime and generated host bindings behind the runtime boundary. |
| `fiber-core` | Define domain types shared by multiple crates. Types used by only `fiberd` can stay there. |
| `fiberd` | Read deployed state, route HTTP, schedule triggers, enforce workflow policy, and own the service's resource implementations. |
| WIT | Define the versioned guest contract. Generate bindings from WIT and keep generated code out of hand-written workflow logic. |

Keep `fiberd`'s `main.rs` thin: configuration, startup, and shutdown. The daemon
owns the deployed-workflow registry, invocation policy, and wiring between
services. Put a subsystem in a separate crate when it has a natural API and
can be tested without starting the daemon. Keep code that only coordinates
those subsystems in `fiberd`, where the policy is visible.

| Likely crate | Boundary |
| --- | --- |
| `fiber-http` | HTTP serving and adaptation to WASI HTTP requests and responses. `fiberd` supplies route lookup and workflow dispatch policy; `fiber-runtime` owns the Wasmtime bindings and guest call. |
| `fiber-queue` | Durable jobs, delivery leases, renewal, and acknowledgement. `fiberd` supplies namespace scope and invokes the receiving workflow. |

These are library boundaries within one process. Add each crate when its
functionality lands, and split other subsystems when they have similarly clear
boundaries. Libraries should not depend on `fiberd`. Keep shared types in the
crate that owns them; move a type to `fiber-core` when it genuinely belongs to
the shared domain model.

## Rust conventions

- **Model distinctions in types.** Use enums for trigger kinds, execution
  outcomes, and other closed sets of cases. Use newtypes for identifiers that
  can be mixed up, such as namespace and workflow IDs. Keep parsed records
  separate from validated, active workflows.
- **Keep APIs small.** Modules and fields are private by default. Export
  concrete structs and functions first. Introduce a trait when there is a real
  boundary, such as the host capabilities a component can call. Don't define
  a trait for every storage operation just to mock it.
- **Pass dependencies explicitly.** Give the HTTP handler the route index
  and dispatcher it uses. Give a managed resource operation the resolved
  invocation scope. Use `Arc` for shared ownership where needed; release
  locks before awaiting or calling a guest.
- **Return errors at fallible boundaries.** Use `Result` and add enough
  context to identify the failed operation. Reserve `unwrap` and `expect` for
  tests or documented invariants. Handle guest exits and traps as execution
  outcomes. A missing route, a host failure, and a guest's HTTP response are
  different results.
- **Use Tokio for async execution.** Run HTTP, scheduling, and delivery loops
  as async tasks. Use Wasmtime's async hosting APIs for WASI HTTP. Move
  synchronous SQLite work and component compilation off Tokio's async workers
  into bounded blocking work. Bound in-flight invocations, and track spawned
  tasks so the daemon can shut down cleanly.
- **Make commit points visible.** Publishing an active revision, claiming or
  acknowledging a queue job, and persisting an event with its deliveries
  should use explicit SQLite transactions.
- **Log structured context.** Use invocation, workflow, namespace, and
  delivery IDs where relevant. Keep secrets, environment values, request
  bodies, and message payloads out of routine logs.

## What an HTTP handler should look like

This is an illustration of the control flow, not an API signature:

```rust
async fn handle_request(state: &HttpState, request: Request) -> Result<Response, HttpError> {
    let Some(workflow) = state.routes.resolve(request.uri().path()) else {
        return Ok(not_found());
    };

    state.dispatcher.run_http(workflow, request).await
}
```

The route lookup returns the resolved workflow. The dispatcher prepares the
run with that workflow's environment, mounts, and permissions. The guest gets
the original HTTP request and returns a response through standard WASI HTTP.
The handler does not parse a manifest or open a workflow database.

Guest entry points should be similarly small: receive the WIT request or
trigger context, call ordinary workflow functions, and translate their result
back to WIT. A queue-triggered guest calls `job.ack()` at the point where its
own work is complete.

## Verification

Run `cargo fmt --all -- --check`, Clippy for the affected crates, and the
relevant tests. Check Rustdoc with
`RUSTDOCFLAGS="-D missing-docs -D rustdoc::broken-intra-doc-links" cargo doc --workspace --no-deps`.
Use a temporary data directory and real SQLite databases for
storage tests. Exercise important boundaries through their normal entry points:
an unmatched HTTP path never starts a guest, workflows in different
namespaces cannot see each other's resources, and a stale queue delivery
cannot acknowledge a newer attempt.
