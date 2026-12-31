# Self-hosting Fiber on one Linux host

This walkthrough runs the `reports` namespace from `fiber init reports` as a
systemd service on a single Linux host. It uses fixed paths and runs the CLI
and the daemon as the same unprivileged `fiber` account.

| Path | Purpose |
| --- | --- |
| `/usr/local/bin/fiber`, `/usr/local/bin/fiberd` | Root-owned binaries. |
| `/srv/fiber/reports` | Promoted manifests and Wasm components, read by the deploy CLI. |
| `/var/lib/fiber` | The registry, releases, workflow files, SQLite databases, and logs. |
| `/etc/systemd/system/fiberd.service` | Service unit. |

Keep these absolute paths. Release snapshots and workflow records store
absolute paths under `/var/lib/fiber`, so a backup must be restored to the same
location. The daemon listens only on `127.0.0.1:3000`; see
[Optional public HTTPS](#optional-public-https-with-caddy) if you choose to
expose a route.

The host needs systemd, Git, make, curl, a C compiler, and a current
[Rust toolchain](https://rustup.rs/) with the `wasm32-wasip2` target. Build and
install as an unprivileged operator account with `sudo` available.

## Install the binaries

`make install-host` builds and installs both binaries. From the root of the
Fiber checkout, install into a temporary Cargo directory and copy the
binaries to `/usr/local/bin`. Use the same shell for the commands below.

```sh
fiber_src=$(pwd -P)
install_root=$(mktemp -d)
CARGO_INSTALL_ROOT="$install_root" make install-host &&
    sudo install -o root -g root -m 0755 \
        "$install_root/bin/fiber" "$install_root/bin/fiberd" /usr/local/bin/
cd ..
```

## Create the service account and state directory

Create the `fiber` system user and group if they do not exist. Create
`/var/lib/fiber` now so the first deploy can write to it before the service
starts. The unit's `StateDirectory=fiber` uses the same owner and mode.

```sh
getent group fiber >/dev/null || sudo groupadd --system fiber
id -u fiber >/dev/null 2>&1 || sudo useradd --system --gid fiber \
    --home-dir /var/lib/fiber --no-create-home --shell /usr/sbin/nologin fiber
sudo install -d -o fiber -g fiber -m 0750 /var/lib/fiber
```

## Build the reports namespace

As the operator, create the project and build its two components. The generated
workflow manifests refer to `../../target/wasm32-wasip2/release/submit_report.wasm`
and `../../target/wasm32-wasip2/release/report_worker.wasm`.

```sh
/usr/local/bin/fiber init reports
cd reports
rustup target add wasm32-wasip2
cargo build --release
```

## Promote the artifacts

The deploy CLI needs only the namespace manifest, the two workflow manifests,
and the two Wasm components. Copy only those five files into
`/srv/fiber/reports`, keeping their paths relative to the project root.
The `fiber` group can read the files and traverse the staging directories.

```sh
sudo install -d -o root -g fiber -m 0750 \
    /srv/fiber/reports \
    /srv/fiber/reports/workflows/submit-report \
    /srv/fiber/reports/workflows/report-worker \
    /srv/fiber/reports/target/wasm32-wasip2/release

for file in \
    fiber.toml \
    workflows/submit-report/fiber.toml \
    workflows/report-worker/fiber.toml \
    target/wasm32-wasip2/release/submit_report.wasm \
    target/wasm32-wasip2/release/report_worker.wasm
do
    sudo install -o root -g fiber -m 0640 \
        "$file" "/srv/fiber/reports/$file"
done
```

To build on another machine, run the same `cargo build --release` there and
copy the same five files into `/srv/fiber/reports` with the same relative
layout. For your own namespace, include each workflow manifest, its component,
and any configured SQLite migration files. The paths in the manifests
determine where those files belong.

## Publish the first release

Run the deploy CLI as `fiber` so everything it creates under `/var/lib/fiber`
belongs to the service account. The generated `submit-report` workflow
requests the namespace queue, so approve it with `--allow queue`. The first
apply queues the release for activation when the daemon starts.

```sh
sudo -u fiber /usr/local/bin/fiber deploy plan /srv/fiber/reports \
    --database /var/lib/fiber/master.sqlite --allow queue
sudo -u fiber /usr/local/bin/fiber deploy apply /srv/fiber/reports \
    --database /var/lib/fiber/master.sqlite --allow queue
```

The apply creates `master.sqlite`, a release snapshot, and the stable workflow
state directory `/var/lib/fiber/namespaces/reports/workflows/report-worker/files`.

## Install and start the service

Install and start the repository's
[`fiberd.service`](../deploy/systemd/fiberd.service). Free up port `3000`
first if a development instance is using it.

```sh
sudo install -o root -g root -m 0644 \
    "$fiber_src/deploy/systemd/fiberd.service" /etc/systemd/system/fiberd.service
sudo systemctl daemon-reload
sudo systemctl start fiberd
```

The unit runs `fiberd /var/lib/fiber/master.sqlite 127.0.0.1:3000` as `fiber`,
creates or adopts `/var/lib/fiber` in mode `0750`, restarts on failure, and
gives the daemon write access to its state directory. To start it
automatically on boot, enable it.

```sh
sudo systemctl enable fiberd
```

## Send a request and verify the output

Wait for `fiber deploy status` to show `Activation: active` before sending a
request.

```sh
sudo -u fiber /usr/local/bin/fiber deploy status \
    --database /var/lib/fiber/master.sqlite
```

```sh
job_id=$(curl -fsS --data 'weekly report' http://127.0.0.1:3000/reports)
echo "$job_id"
report="/var/lib/fiber/namespaces/reports/workflows/report-worker/files/$job_id.txt"
for attempt in 1 2 3 4 5; do
    sudo -u fiber test -s "$report" && break
    sleep 1
done
sudo -u fiber cat "$report"
```

`curl` returns the job ID immediately. The `report-worker` component writes the
payload to `<job-id>.txt` under the stable workflow `files` path and then
acknowledges the job. The final command prints `weekly report` once the file is
present. Files under `/var/lib/fiber` are owned by `fiber` with a restrictive
umask, so read them as `fiber` or root.

Check deployment state, release history, and logs. When logging is enabled,
`logs/service.jsonl` contains daemon events and
`logs/invocations/<invocation-id>.jsonl` contains per-invocation logs.
`journalctl` shows systemd diagnostics and daemon startup errors.

```sh
sudo -u fiber /usr/local/bin/fiber deploy status \
    --database /var/lib/fiber/master.sqlite
sudo -u fiber /usr/local/bin/fiber deploy history \
    --database /var/lib/fiber/master.sqlite --namespace reports
sudo -u fiber tail -n 30 /var/lib/fiber/logs/service.jsonl
sudo journalctl -u fiberd
```

## Update without restarting the daemon

Rebuild and promote the same five files as the operator, then apply with
`--wait` while `fiberd` is running. The daemon polls for the published release,
activates it, and drains the changed namespace's background work without a
service restart. A rejected release leaves the previous release serving and
records the error in `status` and `history`. If `--wait` times out, check
`status` to see whether activation is still pending. Keep the workflow IDs
`submit-report` and `report-worker` stable to reuse their files and databases.

```sh
cargo build --release
```

From the reports project directory, run the directory creation and copy loop
from [Promote the artifacts](#promote-the-artifacts) again, then:

```sh
sudo -u fiber /usr/local/bin/fiber deploy plan /srv/fiber/reports \
    --database /var/lib/fiber/master.sqlite --allow queue
sudo -u fiber /usr/local/bin/fiber deploy apply /srv/fiber/reports \
    --database /var/lib/fiber/master.sqlite --allow queue --wait
```

Use `--wait` on updates only while the daemon is running. If a release is
still pending because the daemon is stopped, start `fiberd` to resume
activation before applying another release.

## Back up and restore

Back up the whole `/var/lib/fiber` directory. It contains release snapshots,
workflow files, SQLite databases, and `resources.sqlite`. Pause deployment
commands and automation while the daemon is stopped and the backup is made.

```sh
backup=$(mktemp "$HOME/fiber-data.XXXXXX.tar")
sudo systemctl stop fiberd &&
    sudo tar -C /var/lib -cpf "$backup" fiber &&
    sudo systemctl start fiberd
printf '%s\n' "$backup"
```

Restore only to the same absolute path `/var/lib/fiber` on a host with the
same binaries, unit, and `fiber` account. Pause deploys and stop the daemon.
Move any existing directory aside before extracting the backup, then start
the daemon and verify it serves the expected release before resuming deploys.

```sh
(
    set -eu
    sudo tar -tf "$backup" >/dev/null
    sudo systemctl stop fiberd
    if sudo test -e /var/lib/fiber; then
        previous=$(sudo mktemp -d /var/lib/fiber-before-restore.XXXXXX)
        sudo mv /var/lib/fiber "$previous/data"
    fi
    sudo tar -C /var/lib -xpf "$backup"
    sudo chown -R fiber:fiber /var/lib/fiber
    sudo chmod 0750 /var/lib/fiber
    sudo systemctl start fiberd
)
```

## Upgrade the binaries

Install the new binaries with the same isolated-root steps from
[Install the binaries](#install-the-binaries), then restart the daemon before
applying a release with the new CLI:

```sh
sudo systemctl restart fiberd
sudo -u fiber /usr/local/bin/fiber deploy status \
    --database /var/lib/fiber/master.sqlite
```

Run the promotion and `deploy plan`/`apply --wait` steps from
[Update without restarting the daemon](#update-without-restarting-the-daemon)
after the new daemon is running. Start the new `fiberd` first: a newer CLI can
publish registry schemas and release snapshots that an older daemon cannot
read. Replacing the binary file does not change the running process until the
service restarts.

## Optional public HTTPS with Caddy

The setup above stays private on `127.0.0.1:3000`. To expose a route publicly,
put a reverse proxy in front of it. Caddy can obtain and renew certificates
automatically, which requires a real DNS name whose `A`/`AAAA` records point at
this host and reachable inbound TCP ports `80` and `443` (Caddy listens there
and redirects HTTP to HTTPS). Configure only the routes you intend to expose.
Replace `reports.example.com` with the real DNS name. This example publishes
only `/reports`. The scaffolded route accepts requests from anyone who can
reach it, so add your application's access controls before exposing it.

```caddyfile
reports.example.com {
    handle /reports {
        reverse_proxy 127.0.0.1:3000
    }
    respond 404
}
```

Add more explicit path blocks for other routes only when you choose to expose
them. See Caddy's [reverse proxy quick start](https://caddyserver.com/docs/quick-starts/reverse-proxy)
and [automatic HTTPS](https://caddyserver.com/docs/automatic-https) for
installation and configuration details.
