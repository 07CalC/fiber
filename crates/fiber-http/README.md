# fiber-http

`fiber-http` is the Tokio/Hyper listener used by `fiberd`. It accepts HTTP/1
connections, bounds concurrent connections and request time, and lets the
caller buffer a request body with a size limit.

The listener delegates routing and workflow selection to `fiberd`. It does not
load deployments or invoke Wasmtime. See the
[fiberd prototype](../fiberd/README.md#run-the-http-prototype) for the complete
request path.
