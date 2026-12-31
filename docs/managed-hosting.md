# Host Fiber with the control plane

`fiber-control` runs the dashboard, management HTTP API, and workflow runtime
in one process. The dashboard and API default to `127.0.0.1:8080`. Workflows
default to `127.0.0.1:3000`. The control plane initializes its data directory
on first start and accepts the first deploy as soon as both listeners are ready.

## Start a local host

From the Fiber checkout, install the CLI and combined host.

```sh
make install-control
fiber-control ./managed-data --allow queue
```

Use a dedicated data directory owned by the service user. With the default
Cargo install root, both commands are under `~/.cargo/bin`. Open
`http://127.0.0.1:8080/` and sign in with the bootstrap key in
`managed-data/credentials/admin.key`. The host prints the path to the key.
Treat it like a password.

The bootstrap administrator can create users and issue or revoke API keys
from the dashboard. An administrator can manage any namespace. A deployer
key can plan, apply, and read deployment status for its assigned namespace.
`--allow` sets the host's resource grants. The scaffolded reports namespace
needs `queue`. Other supported grants are `sqlite`, `kv`, and `events`.

## Deploy from the CLI

In another shell, point the CLI at the management API. Set
`FIBER_API_KEY_FILE` to the absolute path printed by the host or to a
private file containing a deployer key.

```sh
export FIBER_SERVER=http://127.0.0.1:8080
export FIBER_API_KEY_FILE="$PWD/managed-data/credentials/admin.key"
rustup target add wasm32-wasip2
fiber init reports
cd reports
cargo build --release
fiber deploy plan
fiber deploy apply --wait
fiber deploy history --namespace reports
curl -fsS --data 'weekly report' http://127.0.0.1:3000/reports
```

The request returns a job ID. The report appears under
`managed-data/namespaces/reports/workflows/report-worker/files/`.
For subsequent releases, rebuild and run `fiber deploy apply --wait`.
The workflow listener stays open. Pass `--idempotency-key` with a stable
CI operation ID when retrying the same bundle. Use
`fiber deploy status <deployment-id>` to check an earlier operation.

For a dashboard upload, build the WASM and run
`fiber deploy bundle --output reports.fiber.json` from the namespace
directory. Upload that file in the dashboard. The bundle includes manifests
and may contain environment values. The CLI creates a private output file
and requires a new filename if the output already exists.

## Run under systemd

Create the unprivileged `fiber` account as shown in the
[Linux service account setup](self-hosting.md#create-the-service-account-and-state-directory).
Install the binaries and the
[`fiber-control.service` unit](../deploy/systemd/fiber-control.service).
These commands run from the Fiber checkout.

```sh
install_root=$(mktemp -d)
CARGO_INSTALL_ROOT="$install_root" make install-control &&
    sudo install -o root -g root -m 0755 \
        "$install_root/bin/fiber" "$install_root/bin/fiber-control" /usr/local/bin/
sudo install -o root -g root -m 0644 \
    deploy/systemd/fiber-control.service /etc/systemd/system/fiber-control.service
sudo systemctl daemon-reload
sudo systemctl enable --now fiber-control
```

The service keeps everything under `/var/lib/fiber-control`. Change the
unit's `--allow` grants to match your applications. Free up its ports before
starting the combined host. To reuse an existing standalone daemon's
state, stop the standalone service, back up its data directory, and point
`fiber-control` at that same absolute path.

Use a TLS reverse proxy in front of the loopback management listener for
access from other machines. Give workflow traffic its own hostname or
listener rules. API clients can set `FIBER_SERVER=https://deploy.example.com`.
The same-origin dashboard calls the same management API.

For backups, stop the service and archive the entire data directory with
restricted permissions. Restore it to the same absolute path because
release snapshots contain on-disk paths. Both `master.sqlite` and
`control.sqlite` are part of the backup, along with the releases, resources,
and workflow directories.
