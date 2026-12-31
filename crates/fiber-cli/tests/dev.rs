use std::{
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};

use tempdir::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    time::{sleep, timeout},
};

const MANIFEST: &str = include_str!("../../../examples/http/fiber.toml");
const REPORTS: &str = include_str!("../../../examples/reports/fiber.toml");
const SUBMIT_REPORT: &str =
    include_str!("../../../examples/reports/workflows/submit-report/fiber.toml");
const REPORT_WORKER: &str =
    include_str!("../../../examples/reports/workflows/report-worker/fiber.toml");
const DEV_STARTUP_TIMEOUT: Duration = Duration::from_secs(60);

#[tokio::test]
async fn deploy_adopts_releases_on_the_same_listener_and_drains_queue_workers() {
    let temp = TempDir::new("fiber_live_deploy").unwrap();
    let root = temp.path();
    let project = root.join("project");
    fs::create_dir(&project).unwrap();
    let (_, worker) = reports_project(&project);
    let queue_limit = fiberd::MAX_QUEUE_CONCURRENCY;
    fs::write(
        worker.join("fiber.toml"),
        format!("{REPORT_WORKER}\nconcurrency = {queue_limit}\n"),
    )
    .unwrap();
    fs::copy(
        guest_component("queue_concurrency.wasm"),
        worker.join("queue_workflow.wasm"),
    )
    .unwrap();
    let counter = project.join("workflows/counter");
    fs::create_dir_all(counter.join("migrations")).unwrap();
    fs::copy(
        guest_component("sqlite_workflow.wasm"),
        counter.join("counter.wasm"),
    )
    .unwrap();
    let manifest = r#"
kind = "workflow"
schema_version = 1
id = "counter"
component = "counter.wasm"
[trigger.http]
path = "/count"
[resources.sqlite]
migrations = "migrations"
"#;
    fs::write(counter.join("fiber.toml"), manifest).unwrap();
    fs::write(
        counter.join("migrations/0001_create.sql"),
        "CREATE TABLE counters(name TEXT PRIMARY KEY, hits INTEGER NOT NULL);",
    )
    .unwrap();
    let master = root.join("master.sqlite");
    let denied = deploy_command(&project, &master, "plan", &[]).await;
    assert!(!denied.status.success());
    let preview = deploy_command(&project, &master, "plan", &["--allow", "queue,sqlite"]).await;
    assert!(preview.status.success(), "{preview:?}");
    assert!(String::from_utf8_lossy(&preview.stdout).contains("Pending SQL: 0001_create.sql"));
    assert!(!master.exists());

    let applied = deploy_command(&project, &master, "apply", &["--allow", "queue,sqlite"]).await;
    assert!(applied.status.success(), "{applied:?}");
    let first = fiberd::deployment::status(&master)
        .unwrap()
        .desired
        .unwrap();
    let mut daemon = TestDaemon::start(&master).await;
    wait_for_release(&master, &first.id).await;
    assert_eq!(
        request(daemon.address, "POST", "/count", "").await,
        (200, "1\n".into())
    );

    let other = root.join("other");
    let (other_producer, _) = reports_project(&other);
    fs::write(
        other.join("fiber.toml"),
        REPORTS.replace("id = \"reports\"", "id = \"other\""),
    )
    .unwrap();
    fs::write(
        other_producer.join("fiber.toml"),
        SUBMIT_REPORT.replace("/reports", "/other"),
    )
    .unwrap();
    let applied = deploy_command(&other, &master, "apply", &["--allow", "queue", "--wait"]).await;
    assert!(applied.status.success(), "{applied:?}");

    let files = root.join("namespaces/reports/workflows/report-worker/files");
    let mut jobs = Vec::new();
    for _ in 0..queue_limit {
        jobs.push(submit_report(daemon.address, "old revision").await);
    }
    for job in &jobs {
        assert_eq!(report_output(&files, job).await, "started");
    }
    fs::write(
        other_producer.join("fiber.toml"),
        SUBMIT_REPORT.replace("/reports", "/other-v2"),
    )
    .unwrap();
    let applied = timeout(
        Duration::from_secs(20),
        Command::new(env!("CARGO_BIN_EXE_fiber"))
            .current_dir(&other)
            .args(["deploy", "apply", "--wait", "--allow=queue", "--database"])
            .arg(&master)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("the unrelated namespace should activate while reports holds all queue slots")
    .unwrap();
    assert!(applied.status.success(), "{applied:?}");
    let other_release = fiberd::deployment::status(&master)
        .unwrap()
        .serving
        .unwrap();
    assert_eq!(other_release.namespace_id, "other");
    assert!(
        String::from_utf8_lossy(&applied.stdout)
            .contains(&format!("Active release: {}", other_release.id))
    );
    assert_eq!(request(daemon.address, "POST", "/other", "").await.0, 404);

    fs::copy(
        guest_component("queue_workflow.wasm"),
        worker.join("queue_workflow.wasm"),
    )
    .unwrap();
    fs::write(
        counter.join("fiber.toml"),
        manifest.replace("/count", "/count-v2"),
    )
    .unwrap();
    fs::write(
        counter.join("migrations/0002_hits.sql"),
        "UPDATE counters SET hits = hits + 10;",
    )
    .unwrap();

    let applied = deploy_command(&project, &master, "apply", &["--allow", "queue,sqlite"]).await;
    assert!(applied.status.success(), "{applied:?}");
    let status = fiberd::deployment::status(&master).unwrap();
    let second = status.desired.unwrap();
    assert_eq!(status.serving.unwrap().id, other_release.id);
    assert_eq!(request(daemon.address, "GET", "/count-v2", "").await.0, 404);
    let service_log = root.join("logs/service.jsonl");
    timeout(Duration::from_secs(15), async {
        loop {
            if fs::read_to_string(&service_log)
                .unwrap()
                .lines()
                .any(|line| {
                    line.contains("\"event\":\"deployment_draining\"") && line.contains(&second.id)
                })
            {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("daemon did not start draining the old release");
    let after = submit_report(daemon.address, "queued across deployment").await;
    for job in &jobs {
        release_queue_job(&files, job);
    }
    wait_for_release(&master, &second.id).await;
    assert_eq!(
        request(daemon.address, "GET", "/count-v2", "").await,
        (200, "11\n".into())
    );
    assert_eq!(request(daemon.address, "GET", "/count", "").await.0, 404);
    assert_eq!(
        report_output(&files, &after).await,
        "queued across deployment"
    );
    assert!(
        fiber_queue::inspect_job(&root.join("resources.sqlite"), "reports", &jobs[0])
            .unwrap()
            .is_none()
    );

    let bad = counter.join("migrations/0003_broken.sql");
    fs::write(
        &bad,
        "UPDATE counters SET hits = 0; SELECT missing_function();",
    )
    .unwrap();
    let failed = deploy_command(&project, &master, "apply", &["--allow", "queue,sqlite"]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("0003_broken.sql"));
    fs::remove_file(bad).unwrap();
    fs::write(counter.join("counter.wasm"), "broken component").unwrap();
    let failed = deploy_command(&project, &master, "apply", &["--allow", "queue,sqlite"]).await;
    assert!(!failed.status.success());
    assert_eq!(
        fiberd::deployment::status(&master)
            .unwrap()
            .desired
            .unwrap()
            .id,
        second.id
    );

    // A candidate can become unreadable after publication. Its failure must
    // not replace the serving snapshot, including after a daemon restart.
    let missing = fiberd::deployment::Release {
        id: "missing".into(),
        namespace_id: "reports".into(),
        registry_path: root.join("missing.sqlite"),
    };
    fiberd::deployment::publish(&master, &missing, Some(&second.id)).unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            if fiberd::deployment::status(&master)
                .unwrap()
                .activation_error
                .is_some()
            {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        request(daemon.address, "GET", "/count-v2", "").await,
        (200, "11\n".into())
    );
    daemon.stop().await;
    daemon = TestDaemon::start(&master).await;
    assert_eq!(
        request(daemon.address, "GET", "/count-v2", "").await,
        (200, "11\n".into())
    );
    daemon.stop().await;
}

#[tokio::test]
async fn silent_first_release_activates_without_a_production_log_directory() {
    let project = TempDir::new("fiber_quiet_release").unwrap();
    let root = project.path();
    reports_project(root);
    fs::write(
        root.join("fiber.toml"),
        format!("{REPORTS}\ndisable_logs = true\n"),
    )
    .unwrap();
    let master = root.join("master.sqlite");
    let applied = deploy_command(root, &master, "apply", &["--allow", "queue"]).await;
    assert!(applied.status.success(), "{applied:?}");
    let release = fiberd::deployment::status(&master)
        .unwrap()
        .desired
        .unwrap();
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let daemon_master = master.clone();
    let task = tokio::spawn(async move {
        fiberd::serve_deployments(&daemon_master, address, async {
            let _ = stopped.await;
        })
        .await
    });
    wait_for_release(&master, &release.id).await;
    let job = submit_report(address, "quiet release").await;
    let files = root.join("namespaces/reports/workflows/report-worker/files");
    assert_eq!(report_output(&files, &job).await, "quiet release");
    TestDaemon {
        address,
        shutdown: Some(shutdown),
        task,
    }
    .stop()
    .await;
    assert!(!root.join("logs").exists());
}

async fn deploy_command(project: &Path, master: &Path, command: &str, options: &[&str]) -> Output {
    timeout(
        Duration::from_secs(30),
        Command::new(env!("CARGO_BIN_EXE_fiber"))
            .args(["deploy", command])
            .arg(project)
            .arg("--database")
            .arg(master)
            .args(options)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("deployment command timed out")
    .unwrap()
}

async fn wait_for_release(master: &Path, id: &str) {
    timeout(Duration::from_secs(20), async {
        loop {
            let status = fiberd::deployment::status(master).unwrap();
            assert!(
                status.activation_error.is_none(),
                "{:?}",
                status.activation_error
            );
            if status.serving.is_some_and(|release| release.id == id) {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("deployment did not activate");
}

struct TestDaemon {
    address: SocketAddr,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl TestDaemon {
    async fn start(master: &Path) -> Self {
        let log = master.with_file_name("logs").join("service.jsonl");
        let offset = fs::metadata(&log).map_or(0, |metadata| metadata.len() as usize);
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let master = master.to_owned();
        let task = tokio::spawn(async move {
            fiberd::serve_deployments(&master, "127.0.0.1:0".parse().unwrap(), async {
                let _ = stopped.await;
            })
            .await
        });
        let address = timeout(Duration::from_secs(20), async {
            loop {
                assert!(!task.is_finished(), "daemon exited during startup");
                if let Ok(content) = fs::read_to_string(&log) {
                    for line in content.get(offset..).unwrap_or_default().lines() {
                        if let Some((_, rest)) = line.split_once("\"address\":\"")
                            && let Some((address, _)) = rest.split_once('"')
                        {
                            return address.parse().unwrap();
                        }
                    }
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("daemon did not start");
        Self {
            address,
            shutdown: Some(shutdown),
            task,
        }
    }

    async fn stop(&mut self) {
        self.shutdown.take().unwrap().send(()).unwrap();
        timeout(Duration::from_secs(10), &mut self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn init_creates_a_self_contained_namespace_that_builds_and_runs() {
    let parent = TempDir::new("fiber_init").unwrap();
    let root = parent.path().join("My-Reports");
    let output = Command::new(env!("CARGO_BIN_EXE_fiber"))
        .current_dir(parent.path())
        .args(["init", "My-Reports"])
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(root.join("README.md").is_file());
    assert!(root.join(".gitignore").is_file());
    assert!(!root.join(".fiber").exists());
    assert!(!root.join("target").exists());

    let output = timeout(
        Duration::from_secs(120),
        Command::new(env!("CARGO"))
            .current_dir(&root)
            .env_remove("CARGO_BUILD_TARGET")
            .env_remove("CARGO_TARGET_DIR")
            .args(["build", "--offline", "--release"])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("timed out building the generated project")
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let (_service, address) = start(&root).await;
    let id = submit_report(address, "generated report").await;
    let files = root.join(".fiber/namespaces/my-reports/workflows/report-worker/files");
    assert_eq!(report_output(&files, &id).await, "generated report");
}

#[tokio::test]
async fn init_in_the_current_directory_keeps_existing_files_and_refuses_collisions() {
    let project = TempDir::new("fiber_init_existing").unwrap();
    let root = project.path();
    let run_init = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_fiber"));
        command.current_dir(root).arg("init");
        command
    };

    let readme = root.join("README.md");
    fs::write(&readme, "existing README").unwrap();
    let failed = run_init().output().await.unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("README.md"));
    assert_eq!(fs::read_to_string(&readme).unwrap(), "existing README");
    assert!(!root.join("fiber.toml").exists());
    assert!(!root.join("workflows").exists());

    fs::rename(&readme, root.join("notes.txt")).unwrap();
    let initialized = run_init().output().await.unwrap();
    assert!(
        initialized.status.success(),
        "{}",
        String::from_utf8_lossy(&initialized.stderr)
    );
    assert!(readme.is_file());
    assert!(
        fs::read_to_string(root.join("fiber.toml"))
            .unwrap()
            .contains("kind = \"namespace\"")
    );
    assert_eq!(
        fs::read_to_string(root.join("notes.txt")).unwrap(),
        "existing README"
    );
}

#[tokio::test]
async fn expanded_manifests_resolve_settings_and_enforce_runtime_limits() {
    let project = TempDir::new("fiber_manifest_settings").unwrap();
    let root = project.path();
    let echo = root.join("workflows/echo");
    let slow = root.join("workflows/slow");
    let unused = root.join("workflows/unused");
    for directory in [&echo, &slow, &unused] {
        fs::create_dir_all(directory).unwrap();
    }
    fs::write(
        root.join("fiber.toml"),
        r#"
kind = "namespace"
schema_version = 1
id = "reports"
name = "Reports"
description = "Process reports"
workflows = ["workflows/echo", "workflows/slow"]

[defaults.runtime]
memory = "48 MiB"
timeout = "2s"

[env]
LABEL = "production"
SHARED = "shared"

[dev]
listen = "127.0.0.2:0"

[dev.env]
LABEL = "local"
"#,
    )
    .unwrap();
    fs::write(
        echo.join("fiber.toml"),
        r#"
kind = "workflow"
schema_version = 1
id = "echo"
name = "Report echo"
component = "echo.wasm"

[trigger.http]
path = "/echo"

[resources]
queue = true
events = true

[env]
LABEL = "workflow"

[dev.env]
LABEL = "workflow-local"
"#,
    )
    .unwrap();
    fs::write(
        slow.join("fiber.toml"),
        r#"
kind = "workflow"
schema_version = 1
id = "slow"
component = "slow.wasm"

[trigger.http]
path = "/timeout"

[runtime]
timeout = "100ms"
memory = "128 MiB"

[logging]
enabled = false
"#,
    )
    .unwrap();
    fs::write(unused.join("fiber.toml"), "a deliberately invalid manifest").unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_fiber"))
        .current_dir(root)
        .arg("check")
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let check = String::from_utf8(output.stdout).unwrap();
    for expected in [
        "Dev listen: 127.0.0.2:0",
        "Resources: queue, events",
        "Memory: 50331648 B (namespace default)",
        "Timeout: 100 ms (workflow)",
        "Memory: 67108864 B (workflow, capped by daemon)",
        "\"LABEL\" = \"workflow-local\" (workflow [dev.env])",
        "\"LABEL\" = \"local\" (namespace [dev.env])",
        "Logging: disabled (workflow)",
    ] {
        assert!(check.contains(expected), "{expected} missing from {check}");
    }
    assert!(!root.join(".fiber").exists());

    fs::copy(
        guest_component("../http_workflow.wasm"),
        echo.join("echo.wasm"),
    )
    .unwrap();
    fs::copy(guest_component("http_logging.wasm"), slow.join("slow.wasm")).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_fiber"));
    command.current_dir(root).arg("dev").kill_on_drop(true);
    let (mut service, address) = start_command(command).await;
    assert_eq!(address.ip().to_string(), "127.0.0.2");
    fs::write(
        root.join(".fiber/namespaces/reports/workflows/echo/files/message.txt"),
        "Mounted",
    )
    .unwrap();
    assert_eq!(
        request(address, "GET", "/echo", "").await,
        (200, "workflow-local: Mounted\nMethod::Get /echo\n".into()),
    );
    assert_eq!(
        timeout(
            Duration::from_secs(3),
            request(address, "GET", "/timeout", "")
        )
        .await
        .expect("configured workflow timeout should precede the HTTP deadline"),
        (504, "Request timed out\n".into()),
    );
    let inspect = inspect_stdout(root, &[]).await;
    assert!(inspect.contains("Name: Report echo"), "{inspect}");
    assert!(
        inspect.contains("Runtime: 50331648 B, 2000 ms"),
        "{inspect}"
    );
    service.kill().await.unwrap();

    let (_service, address) = start(root).await;
    assert!(address.ip().is_loopback());
    assert_eq!(address.ip().to_string(), "127.0.0.1");
}

#[tokio::test]
async fn check_reports_invalid_expanded_fields_at_the_manifest() {
    let project = TempDir::new("fiber_manifest_errors").unwrap();
    let path = project.path().join("fiber.toml");
    let manifest = "kind = 'workflow'\nschema_version = 1\nid = 'test'\ncomponent = 'test.wasm'\n[trigger.http]\npath = '/test'\n";
    for (contents, expected) in [
        (
            format!("{manifest}\n[runtime]\nmemory = 'large'\n"),
            "memory must be a positive size",
        ),
        (
            format!("{manifest}\n[trigger.queue]\nkey = 'reports'\n"),
            "trigger",
        ),
        (
            manifest.replace("schema_version = 1", "schema_version = 2"),
            "expected 1",
        ),
    ] {
        fs::write(&path, contents).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_fiber"))
            .current_dir(project.path())
            .arg("check")
            .output()
            .await
            .unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("fiber.toml") && error.contains(expected),
            "{error}"
        );
    }
    assert!(!project.path().join(".fiber").exists());
}

#[tokio::test]
async fn dev_serves_the_project_and_keeps_state_when_the_manifest_changes() {
    let project = TempDir::new("fiber_dev").unwrap();
    let dir = project.path();
    fs::write(dir.join("fiber.toml"), MANIFEST).unwrap();
    fs::copy(
        guest_component("kv_workflow.wasm"),
        dir.join("kv_workflow.wasm"),
    )
    .unwrap();

    let (mut service, address, banner) = start_with_banner(dev_command(dir)).await;
    assert!(banner.contains("Namespace: Development (dev)"), "{banner}");
    assert!(
        banner.lines().any(|line| line
            .split_whitespace()
            .eq(["message", "kv", "HTTP", "/message"])),
        "{banner}"
    );
    assert_eq!(
        request(address, "PUT", "/message", "hello").await,
        (200, "Stored\n".into())
    );
    assert!(dir.join(".fiber/workflows/message/files").is_dir());
    assert!(dir.join(".fiber/service/master.sqlite").is_file());
    assert!(dir.join(".fiber/service/resources.sqlite").is_file());

    let second = timeout(Duration::from_secs(5), dev_command(dir).output())
        .await
        .unwrap()
        .unwrap();
    assert!(!second.status.success());
    assert!(String::from_utf8_lossy(&second.stderr).contains("already running"));
    service.kill().await.unwrap();

    fs::write(
        dir.join("fiber.toml"),
        MANIFEST
            .replace("/message", "/updated")
            .replace("\"dev\"", "\"v2\""),
    )
    .unwrap();
    let (_service, address) = start(dir).await;
    assert_eq!(
        request(address, "GET", "/updated", "").await,
        (200, "hello".into())
    );
    assert_eq!(request(address, "GET", "/message", "").await.0, 404);
}

#[tokio::test]
async fn migrate_applies_local_sqlite_changes_only_when_requested() {
    let project = TempDir::new("fiber_dev_sqlite_migrations").unwrap();
    let root = project.path();
    let manifest = MANIFEST
        .replace("kv_workflow.wasm", "sqlite_workflow.wasm")
        .replace("kv = true", "sqlite = true");
    fs::write(
        root.join("fiber.toml"),
        format!("{manifest}\n[sqlite]\nmigrations = 'migrations'\n"),
    )
    .unwrap();
    let migrations = root.join("migrations");
    fs::create_dir(&migrations).unwrap();
    fs::write(
        migrations.join("0001_counters.sql"),
        "CREATE TABLE counters (name TEXT PRIMARY KEY, hits INTEGER NOT NULL);",
    )
    .unwrap();
    let output = migrate_command(root).await;
    assert!(output.status.success(), "{output:?}");
    assert!(!root.join(".fiber/service/master.sqlite").exists());

    fs::copy(
        guest_component("sqlite_workflow.wasm"),
        root.join("sqlite_workflow.wasm"),
    )
    .unwrap();
    let (mut child, address) = start(root).await;
    assert_eq!(
        request(address, "POST", "/message", "").await,
        (200, "1\n".into())
    );
    let path = root.join("fiber.toml");
    let manifest = fs::read_to_string(&path)
        .unwrap()
        .replace("revision = \"dev\"", "revision = \"v2\"");
    fs::write(path, manifest).unwrap();
    let update = migrations.join("0002_update_hits.sql");
    fs::write(
        &update,
        "UPDATE counters SET hits = hits + 10; SELECT no_such_function();",
    )
    .unwrap();
    let output = migrate_command(root).await;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("0002_update_hits.sql"), "{stderr}");
    assert!(inspect_stdout(root, &[]).await.contains("revision \"dev\""));
    assert_eq!(
        request(address, "GET", "/message", "").await,
        (200, "1\n".into())
    );
    child.kill().await.unwrap();

    fs::write(&update, "UPDATE counters SET hits = hits + 10;").unwrap();
    let (_child, address) = start(root).await;
    assert_eq!(
        request(address, "GET", "/message", "").await,
        (200, "1\n".into())
    );
    assert!(inspect_stdout(root, &[]).await.contains("revision \"v2\""));
    for _ in 0..2 {
        let output = migrate_command(root).await;
        assert!(output.status.success(), "{output:?}");
    }
    assert_eq!(
        request(address, "GET", "/message", "").await,
        (200, "11\n".into())
    );
}

#[tokio::test]
async fn migrate_uses_namespace_paths_without_starting_a_deployment() {
    let project = TempDir::new("fiber_dev_namespace_migrations").unwrap();
    let root = project.path();
    let (_, worker) = reports_project(root);
    fs::write(
        worker.join("fiber.toml"),
        "kind = 'workflow'\nschema_version = 1\nid = 'report-worker'\ncomponent = 'queue_workflow.wasm'\n\
         [trigger.queue]\nkey = 'reports'\n[resources.sqlite]\nmigrations = 'migrations'\n",
    )
    .unwrap();
    let migrations = worker.join("migrations");
    fs::create_dir(&migrations).unwrap();
    fs::write(
        migrations.join("0001_reports.sql"),
        "CREATE TABLE reports (id INTEGER PRIMARY KEY);",
    )
    .unwrap();
    let output = migrate_command(root).await;
    assert!(output.status.success(), "{output:?}");
    let workflows = root.join(".fiber/namespaces/reports/workflows");
    assert!(workflows.join("report-worker/workflow.sqlite").is_file());
    assert!(!workflows.join("submit-report").exists());
    assert!(!root.join(".fiber/service").exists());
}

#[tokio::test]
async fn dev_runs_the_same_manifest_in_a_namespace_and_on_its_own() {
    let project = TempDir::new("fiber_dev_namespace").unwrap();
    let root = project.path();
    let (producer, worker) = reports_project(root);
    let files = root.join(".fiber/namespaces/reports/workflows/report-worker/files");

    let (mut namespace, address) = start(root).await;
    let first_id = submit_report(address, "namespace report").await;
    assert_eq!(report_output(&files, &first_id).await, "namespace report");

    let (mut standalone, address) = start(&producer).await;
    let standalone_id = submit_report(address, "standalone report").await;
    assert_eq!(pending_namespace(&producer, &standalone_id), "dev");
    assert!(!files.join(format!("{standalone_id}.txt")).exists());
    let registry =
        rusqlite::Connection::open(producer.join(".fiber/service/master.sqlite")).unwrap();
    let workflow_count: u32 = registry
        .query_row("SELECT count(*) FROM workflows", [], |row| row.get(0))
        .unwrap();
    assert_eq!(workflow_count, 1);
    standalone.kill().await.unwrap();
    namespace.kill().await.unwrap();

    // Removing a manifest undeploys its worker, but does not remove its files.
    fs::remove_file(worker.join("fiber.toml")).unwrap();
    let (mut namespace, address) = start(root).await;
    let pending_id = submit_report(address, "report after restart").await;
    assert_eq!(pending_namespace(root, &pending_id), "reports");
    namespace.kill().await.unwrap();

    fs::write(worker.join("fiber.toml"), REPORT_WORKER).unwrap();
    let (_namespace, _) = start(root).await;
    assert_eq!(
        report_output(&files, &pending_id).await,
        "report after restart"
    );
    assert_eq!(report_output(&files, &first_id).await, "namespace report");
}

#[tokio::test]
async fn dev_rejects_conflicts_before_creating_namespace_state() {
    let project = TempDir::new("fiber_dev_namespace_conflicts").unwrap();
    let root = project.path();
    let _ = reports_project(root);
    let duplicate = root.join("workflows/duplicate");
    fs::create_dir(&duplicate).unwrap();
    fs::copy(
        guest_component("queue_producer.wasm"),
        duplicate.join("queue_producer.wasm"),
    )
    .unwrap();
    fs::copy(
        guest_component("queue_workflow.wasm"),
        duplicate.join("queue_workflow.wasm"),
    )
    .unwrap();

    for (manifest, kind, original_directory) in [
        (SUBMIT_REPORT.to_owned(), "workflow ID", "submit-report"),
        (
            SUBMIT_REPORT.replace("id = \"submit-report\"", "id = \"other\""),
            "HTTP path",
            "submit-report",
        ),
        (
            REPORT_WORKER.replace("id = \"report-worker\"", "id = \"other\""),
            "queue key",
            "report-worker",
        ),
    ] {
        fs::write(duplicate.join("fiber.toml"), manifest).unwrap();
        let error = dev_error(root).await;
        assert!(error.contains(&format!("Duplicate {kind}")), "{error}");
        for directory in ["duplicate", original_directory] {
            let path = Path::new(directory).join("fiber.toml");
            assert!(error.contains(path.to_str().unwrap()), "{error}");
        }
        assert!(!root.join(".fiber").exists());
    }
}

#[tokio::test]
async fn dev_preserves_the_previous_registry_when_a_namespace_cannot_start() {
    let project = TempDir::new("fiber_dev_namespace_invalid").unwrap();
    let root = project.path();
    let (producer, worker) = reports_project(root);
    let (mut namespace, _) = start(root).await;
    namespace.kill().await.unwrap();
    let service = root.join(".fiber/service");
    let master = service.join("master.sqlite");
    let previous = fs::read(&master).unwrap();

    fs::write(
        producer.join("fiber.toml"),
        SUBMIT_REPORT.replace("/reports", "/updated"),
    )
    .unwrap();
    // An HTTP component cannot serve as a queue handler.
    fs::copy(
        guest_component("queue_producer.wasm"),
        worker.join("queue_workflow.wasm"),
    )
    .unwrap();
    let error = dev_error(root).await;
    assert!(
        error.contains("Unable to prepare queue workflow 'reports/report-worker'"),
        "{error}"
    );
    assert_eq!(fs::read(master).unwrap(), previous);
    assert!(fs::read_dir(service).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".master-")
    }));
}

#[tokio::test]
async fn dev_labels_guest_output_and_keeps_http_access_lines_concise() {
    let project = TempDir::new("fiber_dev_logs").unwrap();
    let dir = project.path();
    logging_project(dir, "/message");
    let mut command = dev_command(dir);
    command.stderr(Stdio::piped());
    let (mut child, address) = start_command(command).await;
    assert_eq!(
        request(address, "GET", "/message?secret-query", "").await.0,
        200
    );
    assert_eq!(request(address, "GET", "/missing", "").await.0, 404);
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    for (prefix, timed) in [
        ("[fiber]: GET /message started", false),
        ("[message]: handling /message", false),
        ("[message]: diagnostic for /message", false),
        ("[message]: unfinished stderr line", false),
        ("[fiber]: GET /message ", true),
        ("[fiber]: GET /missing ", true),
    ] {
        let line = timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if timed {
            let duration = line
                .strip_prefix(prefix)
                .and_then(|value| value.strip_suffix("ms"))
                .unwrap_or_else(|| panic!("unexpected dev log line: {line}"));
            assert!(duration.parse::<u64>().is_ok(), "{line}");
        } else {
            assert_eq!(line, prefix);
        }
    }
    assert!(!dir.join(".fiber/service/logs").exists());
}

#[tokio::test]
async fn dev_manifest_mutes_workflow_and_namespace_logs_even_in_verbose_mode() {
    let project = TempDir::new("fiber_dev_disabled_logs").unwrap();
    let dir = project.path();
    let workflows = dir.join("workflows");
    for name in ["private", "public"] {
        let workflow = workflows.join(name);
        fs::create_dir_all(&workflow).unwrap();
        logging_project(&workflow, &format!("/{name}"));
        let path = workflow.join("fiber.toml");
        let manifest = fs::read_to_string(&path)
            .unwrap()
            .replace("id = \"message\"", &format!("id = \"{name}\""));
        let setting = if name == "private" {
            "disable_logs = true\n"
        } else {
            ""
        };
        fs::write(path, format!("{setting}{manifest}")).unwrap();
    }
    let namespace = dir.join("fiber.toml");
    fs::write(&namespace, REPORTS).unwrap();

    let mut command = dev_command(dir);
    command.arg("--verbose").stderr(Stdio::piped());
    let (mut child, address) = start_command(command).await;
    assert_eq!(request(address, "GET", "/private", "").await.0, 200);
    assert_eq!(request(address, "GET", "/public", "").await.0, 200);
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let logs = timeout(Duration::from_secs(5), async {
        let mut logs = String::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            logs.push_str(&line);
            logs.push('\n');
            if line.starts_with("[fiber]: GET /public ") && line.ends_with("ms") {
                return logs;
            }
        }
        panic!("dev logging closed early: {logs}");
    })
    .await
    .unwrap();
    assert!(logs.contains("invocation_started"), "{logs}");
    assert!(logs.contains("[public]: handling /public"), "{logs}");
    assert!(!logs.contains("/private"), "{logs}");
    child.kill().await.unwrap();

    fs::write(&namespace, format!("{REPORTS}\ndisable_logs = true\n")).unwrap();
    let mut command = dev_command(dir);
    command.arg("--verbose").stderr(Stdio::piped());
    let (mut child, address) = start_command(command).await;
    assert_eq!(request(address, "GET", "/public", "").await.0, 200);
    assert_eq!(request(address, "GET", "/missing", "").await.0, 404);
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    assert!(
        timeout(Duration::from_millis(250), lines.next_line())
            .await
            .is_err(),
        "the muted namespace wrote to stderr or exited"
    );
}

#[tokio::test]
async fn dev_summarizes_queue_cron_and_event_runs() {
    let project = TempDir::new("fiber_dev_background_logs").unwrap();
    let root = project.path();
    reports_project(root);
    for (id, component, trigger) in [
        (
            "heartbeat",
            "cron_workflow.wasm",
            "type = \"cron\"\nexpression = \"*/1 * * * * *\"\n",
        ),
        (
            "publish-report",
            "event_publisher.wasm",
            "type = \"http\"\npath = \"/publish\"\n\n[permissions]\nevents = true\n",
        ),
        (
            "event-worker",
            "event_workflow.wasm",
            "type = \"event\"\nname = \"report\"\n",
        ),
    ] {
        let directory = root.join("workflows").join(id);
        fs::create_dir(&directory).unwrap();
        fs::copy(guest_component(component), directory.join(component)).unwrap();
        fs::write(
            directory.join("fiber.toml"),
            format!(
                "schema_version = 1\nid = \"{id}\"\nrevision = \"dev\"\ncomponent = \"{component}\"\n\n[trigger]\n{trigger}"
            ),
        )
        .unwrap();
    }

    let mut command = dev_command(root);
    command.stderr(Stdio::piped());
    let (mut child, address, banner) = start_with_banner(command).await;
    assert!(banner.contains("◆ fiber dev"), "{banner}");
    assert!(banner.contains("Namespace: Reports (reports)"), "{banner}");
    assert!(
        banner.contains(&format!("Local: http://{address}")),
        "{banner}"
    );
    assert!(!banner.contains('\x1b'), "{banner}");
    assert!(!banner.contains("State:"), "{banner}");
    for row in [
        &["event-worker", "none", "Event", "\"report\""][..],
        &[
            "heartbeat",
            "none",
            "Cron",
            "\"*/1",
            "*",
            "*",
            "*",
            "*",
            "*\"",
        ],
        &["publish-report", "events", "HTTP", "/publish"],
        &[
            "report-worker",
            "none",
            "Queue",
            "\"reports\"",
            "(concurrency:",
            "1)",
        ],
        &["submit-report", "queue", "HTTP", "/reports"],
    ] {
        assert!(
            banner
                .lines()
                .any(|line| line.split_whitespace().eq(row.iter().copied())),
            "missing workflow row {row:?} in:\n{banner}"
        );
    }
    let job = submit_report(address, "private queue payload").await;
    let (status, event) = request(address, "POST", "/publish", "private event payload").await;
    assert_eq!(status, 202);
    let event = event.trim();
    let queue_summary = format!(
        "[fiber]: QUEUE reports/report-worker key=\"reports\" job={job} attempt=1 handler ok "
    );
    let queue_start =
        format!("[fiber]: QUEUE reports/report-worker key=\"reports\" job={job} attempt=1 started");
    let event_summary =
        format!("[fiber]: EVENT reports/event-worker name=\"report\" event={event} attempt=1 ok ");
    let saved = format!("[report-worker]: Saved report {job}");
    // The cron example requires LABEL, which is absent from the dev namespace.
    let expected = [
        ("[fiber]: POST /reports ", "ms"),
        ("[fiber]: POST /publish ", "ms"),
        (&queue_summary, "ms"),
        (&event_summary, "ms"),
        (
            "[fiber]: CRON reports/heartbeat failed ",
            "ms: guest returned an error",
        ),
    ];
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    timeout(Duration::from_secs(8), async {
        let mut seen = [false; 5];
        let mut worker_started = false;
        let mut worker_logged = false;
        while seen.contains(&false) || !worker_logged {
            let line = lines.next_line().await.unwrap().expect("dev stderr closed");
            if line == queue_start {
                worker_started = true;
                continue;
            }
            if line == saved {
                assert!(worker_started, "queue start must precede guest output");
                assert!(!seen[2], "guest output must precede the completion summary");
                worker_logged = true;
                continue;
            }
            let (index, duration) = expected
                .iter()
                .enumerate()
                .find_map(|(index, (prefix, suffix))| {
                    let duration = line.strip_prefix(*prefix)?.strip_suffix(*suffix)?;
                    Some((index, duration))
                })
                .unwrap_or_else(|| panic!("unexpected dev log line: {line}"));
            assert!(duration.parse::<u64>().is_ok(), "{line}");
            seen[index] = true;
        }
    })
    .await
    .expect("timed out waiting for background summaries");
}

#[tokio::test]
async fn dev_verbose_keeps_queue_invocation_records_and_summary() {
    let project = TempDir::new("fiber_dev_verbose_queue").unwrap();
    let root = project.path();
    reports_project(root);
    let mut command = dev_command(root);
    command.arg("--verbose").stderr(Stdio::piped());
    let (mut child, address) = start_command(command).await;
    let job = submit_report(address, "weekly report").await;
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let output = timeout(Duration::from_secs(5), async {
        let mut output = Vec::new();
        loop {
            let line = lines.next_line().await.unwrap().expect("dev stderr closed");
            let is_summary =
                line.starts_with("[fiber]: QUEUE reports/report-worker ") && line.ends_with("ms");
            output.push(line);
            if is_summary {
                break output.join("\n");
            }
        }
    })
    .await
    .expect("timed out waiting for the queue summary");
    let started = output
        .lines()
        .find(|line| line.contains(" invocation_started ") && line.contains(&job))
        .expect("missing queue invocation start");
    let invocation_id = started.split_whitespace().nth(2).unwrap();
    assert!(
        output
            .lines()
            .any(|line| line.contains(" invocation_finished ") && line.contains(invocation_id)),
        "{output}"
    );
    assert!(
        output.contains(&format!("job={job} attempt=1 handler ok ")),
        "{output}"
    );
}

#[tokio::test]
async fn dev_verbose_explains_a_guest_trap_and_keeps_the_access_line() {
    let project = TempDir::new("fiber_dev_verbose").unwrap();
    let dir = project.path();
    logging_project(dir, "/trap");
    let mut command = dev_command(dir);
    command.arg("--verbose").stderr(Stdio::piped());
    let (mut child, address) = start_command(command).await;
    assert_eq!(
        request(address, "GET", "/trap?secret-query", "").await,
        (502, "Guest workflow failed\n".into())
    );
    assert_eq!(request(address, "GET", "/missing", "").await.0, 404);

    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let output = timeout(Duration::from_secs(5), async {
        let mut output = String::new();
        loop {
            let line = lines.next_line().await.unwrap().expect("dev stderr closed");
            output.push_str(&line);
            output.push('\n');
            if line.starts_with("[fiber]: GET /missing ") {
                break output;
            }
        }
    })
    .await
    .expect("timed out waiting for verbose logs");

    let started = output
        .lines()
        .find(|line| line.contains(" invocation_started "))
        .expect("missing invocation start");
    let invocation_id = started.split_whitespace().nth(2).unwrap();
    assert!(started.contains(r#""dev"/"message"@"dev""#), "{started}");
    let access = output
        .lines()
        .position(|line| line == "[fiber]: GET /trap started")
        .unwrap();
    let guest = output
        .lines()
        .position(|line| line == "[message]: handling /trap")
        .unwrap();
    assert!(access < guest, "{output}");
    assert!(
        output
            .lines()
            .any(|line| line == "[message]: diagnostic for /trap"),
        "{output}"
    );
    assert!(
        output.lines().any(|line| line.starts_with("[fiber]: ")
            && line.contains(invocation_id)
            && line.contains(" invocation_finished ")),
        "{output}"
    );
    assert!(output.contains(r#""kind":"runtime_error""#), "{output}");
    assert!(output.contains(r#""cause":"wasm trap:"#), "{output}");
    assert!(!output.contains("secret-query"), "{output}");
    assert!(!dir.join(".fiber/service/logs").exists());
}

#[tokio::test]
async fn dev_streams_guest_output_between_start_and_timeout() {
    let project = TempDir::new("fiber_dev_timeout_logs").unwrap();
    let dir = project.path();
    logging_project(dir, "/timeout");
    let mut command = dev_command(dir);
    command.stderr(Stdio::piped());
    let (mut child, address) = start_command(command).await;
    let response = tokio::spawn(request(address, "GET", "/timeout", ""));
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    timeout(Duration::from_secs(4), async {
        for expected in [
            "[fiber]: GET /timeout started",
            "[message]: handling /timeout",
            "[message]: diagnostic for /timeout",
        ] {
            assert_eq!(lines.next_line().await.unwrap().unwrap(), expected);
        }
    })
    .await
    .expect("guest output should be visible before the request times out");
    assert_eq!(response.await.unwrap().0, 504);
    assert_eq!(request(address, "GET", "/missing", "").await.0, 404);
    let output = timeout(Duration::from_secs(5), async {
        let mut output = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            let done = line.starts_with("[fiber]: GET /missing ");
            output.push(line);
            if done {
                break;
            }
        }
        output
    })
    .await
    .expect("timed out waiting for access lines");
    assert_eq!(output.len(), 2, "{output:?}");
    let duration = output[0]
        .strip_prefix("[fiber]: GET /timeout ")
        .and_then(|value| value.strip_suffix("ms"))
        .and_then(|value| value.parse::<u64>().ok())
        .expect("expected a timed completion line");
    assert!(duration >= 5_000, "{output:?}");
    assert!(
        output[1].starts_with("[fiber]: GET /missing "),
        "{output:?}"
    );
}

#[tokio::test]
async fn dev_reports_a_missing_component_before_provisioning_state() {
    let project = TempDir::new("fiber_dev_missing_component").unwrap();
    fs::write(project.path().join("fiber.toml"), MANIFEST).unwrap();

    let error = dev_error(project.path()).await;
    assert!(error.contains("kv_workflow.wasm"), "{error}");
    assert!(error.contains("build it first"), "{error}");
    assert!(!project.path().join(".fiber").exists());
}

#[tokio::test]
async fn dev_rejects_invalid_queue_concurrency_before_provisioning_state() {
    let project = TempDir::new("fiber_dev_invalid_queue_concurrency").unwrap();
    let root = project.path();
    let (_, worker) = reports_project(root);
    for invalid in [0, fiberd::MAX_QUEUE_CONCURRENCY + 1] {
        fs::write(
            worker.join("fiber.toml"),
            format!("{REPORT_WORKER}\nconcurrency = {invalid}\n"),
        )
        .unwrap();
        let error = dev_error(root).await;
        assert!(
            error.contains("Queue trigger concurrency must be between"),
            "{error}"
        );
        assert!(!root.join(".fiber").exists());
    }
}

#[tokio::test]
async fn dev_queue_respects_the_default_and_configured_subscription_limits() {
    for concurrency in [None, Some(2)] {
        let project = TempDir::new("fiber_dev_queue_workers").unwrap();
        let root = project.path();
        let (_, worker) = reports_project(root);
        fs::copy(
            guest_component("queue_concurrency.wasm"),
            worker.join("queue_workflow.wasm"),
        )
        .unwrap();
        if let Some(limit) = concurrency {
            fs::write(
                worker.join("fiber.toml"),
                format!("{REPORT_WORKER}\nconcurrency = {limit}\n"),
            )
            .unwrap();
        }
        let limit = concurrency.unwrap_or(1);
        let (_service, address, banner) = start_with_banner(dev_command(root)).await;
        assert!(
            banner.contains(&format!("Queue \"reports\" (concurrency: {limit})")),
            "{banner}"
        );
        assert!(
            inspect_stdout(root, &[])
                .await
                .contains(&format!("Concurrency: {limit}"))
        );

        let files = root.join(".fiber/namespaces/reports/workflows/report-worker/files");
        let mut jobs = Vec::new();
        for _ in 0..=limit {
            jobs.push(submit_report(address, "gated report").await);
        }
        for job in &jobs[..limit] {
            assert_eq!(report_output(&files, job).await, "started");
        }
        let waiting = &jobs[limit];
        assert_queue_job_waits(root, &files, waiting).await;
        release_queue_job(&files, &jobs[0]);
        assert_eq!(report_output(&files, waiting).await, "started");
        for job in &jobs[1..] {
            release_queue_job(&files, job);
        }
        assert_queue_drained(root).await;
    }
}

#[tokio::test]
async fn dev_queue_subscriptions_share_the_daemon_limit() {
    let project = TempDir::new("fiber_dev_queue_capacity").unwrap();
    let root = project.path();
    let (_, first_worker) = reports_project(root);
    let second_worker = root.join("workflows/second-worker");
    fs::create_dir(&second_worker).unwrap();
    let first = REPORT_WORKER.to_owned();
    let second = REPORT_WORKER
        .replace("id = \"report-worker\"", "id = \"second-worker\"")
        .replace("key = \"reports\"", "key = \"second\"");
    let limit = fiberd::MAX_QUEUE_CONCURRENCY;
    for (directory, manifest) in [(&first_worker, first), (&second_worker, second)] {
        fs::write(
            directory.join("fiber.toml"),
            format!("{manifest}\nconcurrency = {limit}\n"),
        )
        .unwrap();
        fs::copy(
            guest_component("queue_concurrency.wasm"),
            directory.join("queue_workflow.wasm"),
        )
        .unwrap();
    }

    let (_service, _) = start(root).await;
    let queue = fiber_queue::Store::open(root.join(".fiber/service/resources.sqlite"))
        .unwrap()
        .namespace("reports");
    let mut jobs = Vec::new();
    for _ in 0..limit {
        jobs.push(queue.enqueue("reports".into(), vec![]).await.unwrap());
    }
    let first_files = root.join(".fiber/namespaces/reports/workflows/report-worker/files");
    for job in &jobs {
        assert_eq!(report_output(&first_files, job).await, "started");
    }

    let second_files = root.join(".fiber/namespaces/reports/workflows/second-worker/files");
    let waiting = queue.enqueue("second".into(), vec![]).await.unwrap();
    assert_queue_job_waits(root, &second_files, &waiting).await;
    release_queue_job(&first_files, &jobs[0]);
    assert_eq!(report_output(&second_files, &waiting).await, "started");
    release_queue_job(&second_files, &waiting);
    for job in &jobs[1..] {
        release_queue_job(&first_files, job);
    }
    assert_queue_drained(root).await;
}

async fn assert_queue_job_waits(root: &Path, files: &Path, id: &str) {
    assert!(
        timeout(Duration::from_millis(400), report_output(files, id))
            .await
            .is_err(),
        "job {id} started before there was capacity"
    );
    let path = root.join(".fiber/service/resources.sqlite");
    let job = fiber_queue::inspect_job(&path, "reports", id)
        .unwrap()
        .unwrap();
    assert_eq!(job.state, fiber_queue::JobState::Pending);
    assert_eq!(job.attempt, 0);
}

fn release_queue_job(files: &Path, id: &str) {
    fs::write(files.join(format!("release-{id}")), "").unwrap();
}

async fn assert_queue_drained(root: &Path) {
    let connection =
        rusqlite::Connection::open(root.join(".fiber/service/resources.sqlite")).unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let remaining: u32 = connection
                .query_row("SELECT count(*) FROM queue_jobs", [], |row| row.get(0))
                .unwrap();
            if remaining == 0 {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out waiting for the queue jobs to be acknowledged");
}

#[tokio::test]
async fn inspect_lists_the_last_successful_local_deployment() {
    let project = TempDir::new("fiber_inspect_workflows").unwrap();
    let root = project.path();
    let missing = inspect_command(root, &[]).await;
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("run `fiber dev` here first"));
    assert!(!root.join(".fiber").exists());

    let (producer, _) = reports_project(root);
    let (mut service, _) = start(root).await;
    let output = inspect_stdout(root, &[]).await;
    assert!(output.contains("Namespace: reports"), "{output}");
    assert!(
        output.contains("report-worker (revision \"dev\")\n    Trigger: queue \"reports\"\n    Permissions: none\n    Concurrency: 1"),
        "{output}"
    );
    assert!(
        output.contains("submit-report (revision \"dev\")\n    Trigger: http \"/reports\"\n    Permissions: queue"),
        "{output}"
    );
    let files = Path::new("report-worker").join("files");
    assert!(output.contains(files.to_str().unwrap()), "{output}");

    service.kill().await.unwrap();
    fs::remove_file(producer.join("fiber.toml")).unwrap();
    assert_eq!(inspect_stdout(root, &[]).await, output);
}

#[tokio::test]
async fn inspect_job_reports_pending_leased_and_retry_states() {
    let project = TempDir::new("fiber_inspect_job").unwrap();
    let (producer, _) = reports_project(project.path());
    let (_service, address) = start(&producer).await;
    let id = submit_report(address, "payload not shown by inspect").await;
    let args = ["job", &id];
    let pending = inspect_stdout(&producer, &args).await;
    for line in [
        "Namespace: dev",
        "Delivery key: \"reports\"",
        "Attempts: 0",
        "Status: pending",
        "Consumer: none deployed for this delivery key",
    ] {
        assert!(pending.contains(line), "{pending}");
    }
    assert!(!pending.contains("payload not shown"), "{pending}");

    let path = producer.join(".fiber/service/resources.sqlite");
    let store = fiber_queue::Store::open(path.clone()).unwrap();
    let consumer = store
        .namespace("dev")
        .subscribe("reports", Duration::from_secs(60))
        .unwrap();
    let delivery = consumer.claim().await.unwrap().unwrap();
    let leased = inspect_stdout(&producer, &args).await;
    assert!(leased.contains("Status: leased"), "{leased}");
    assert!(leased.contains("Attempts: 1"), "{leased}");

    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE queue_jobs SET lease_until_ms = 0 WHERE id = ?1",
            [&id],
        )
        .unwrap();
    let retry = inspect_stdout(&producer, &args).await;
    assert!(retry.contains("Status: ready to retry"), "{retry}");
    assert!(retry.contains("Attempts: 1"), "{retry}");
    assert_eq!(delivery.ack().await, Err(fiber_queue::Error::LeaseLost));
    let retry_delivery = consumer.claim().await.unwrap().unwrap();
    assert_eq!(retry_delivery.attempt(), 2);
    retry_delivery.ack().await.unwrap();

    let foreign_id = store
        .namespace("other")
        .enqueue("reports".into(), vec![])
        .await
        .unwrap();
    for unknown in [&id, &foreign_id] {
        let missing = inspect_command(&producer, &["job", unknown]).await;
        assert!(!missing.status.success());
        let diagnostic = String::from_utf8_lossy(&missing.stderr);
        assert!(
            diagnostic.contains("No outstanding queue job"),
            "{diagnostic}"
        );
        assert!(
            diagnostic.contains("acknowledged jobs are removed"),
            "{diagnostic}"
        );
    }
}

async fn inspect_stdout(project: &Path, args: &[&str]) -> String {
    let output = inspect_command(project, args).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

async fn inspect_command(project: &Path, args: &[&str]) -> Output {
    timeout(
        Duration::from_secs(5),
        Command::new(env!("CARGO_BIN_EXE_fiber"))
            .current_dir(project)
            .arg("inspect")
            .args(args)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("timed out inspecting the local deployment")
    .unwrap()
}

async fn migrate_command(project: &Path) -> Output {
    timeout(
        Duration::from_secs(10),
        Command::new(env!("CARGO_BIN_EXE_fiber"))
            .current_dir(project)
            .arg("migrate")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("timed out applying workflow migrations")
    .unwrap()
}

fn logging_project(dir: &Path, path: &str) {
    fs::write(
        dir.join("fiber.toml"),
        MANIFEST
            .replace("kv_workflow.wasm", "http_logging.wasm")
            .replace("/message", path),
    )
    .unwrap();
    fs::copy(
        guest_component("http_logging.wasm"),
        dir.join("http_logging.wasm"),
    )
    .unwrap();
}

fn reports_project(root: &Path) -> (PathBuf, PathBuf) {
    let producer = root.join("workflows/submit-report");
    let worker = root.join("workflows/report-worker");
    fs::create_dir_all(&producer).unwrap();
    fs::create_dir(&worker).unwrap();
    fs::write(root.join("fiber.toml"), REPORTS).unwrap();
    fs::write(producer.join("fiber.toml"), SUBMIT_REPORT).unwrap();
    fs::write(worker.join("fiber.toml"), REPORT_WORKER).unwrap();
    fs::copy(
        guest_component("queue_producer.wasm"),
        producer.join("queue_producer.wasm"),
    )
    .unwrap();
    fs::copy(
        guest_component("queue_workflow.wasm"),
        worker.join("queue_workflow.wasm"),
    )
    .unwrap();
    (producer, worker)
}

async fn submit_report(address: SocketAddr, payload: &str) -> String {
    let (status, id) = request(address, "POST", "/reports", payload).await;
    assert_eq!(status, 202);
    id.trim().to_owned()
}

async fn report_output(files: &Path, id: &str) -> String {
    let path = files.join(format!("{id}.txt"));
    timeout(Duration::from_secs(10), async {
        loop {
            match fs::read_to_string(&path) {
                Ok(contents) if !contents.is_empty() => return contents,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("could not read '{}': {error}", path.display()),
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timed out waiting for the queued report")
}

fn pending_namespace(directory: &Path, job_id: &str) -> String {
    let path = directory.join(".fiber/service/resources.sqlite");
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT namespace_id FROM queue_jobs WHERE id = ?1",
            [job_id],
            |row| row.get(0),
        )
        .unwrap()
}

async fn dev_error(project: &Path) -> String {
    let command = timeout(DEV_STARTUP_TIMEOUT, dev_command(project).output())
        .await
        .expect("timed out waiting for the invalid deployment to exit")
        .unwrap();
    assert!(!command.status.success());
    String::from_utf8(command.stderr).unwrap()
}

fn dev_command(project: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_fiber"));
    command
        .current_dir(project)
        .args(["dev", "--listen", "127.0.0.1:0"])
        .kill_on_drop(true);
    command
}

async fn start(project: &Path) -> (Child, SocketAddr) {
    start_command(dev_command(project)).await
}

async fn start_command(command: Command) -> (Child, SocketAddr) {
    let (child, address, _) = start_with_banner(command).await;
    (child, address)
}

async fn start_with_banner(mut command: Command) -> (Child, SocketAddr, String) {
    let started = tokio::time::Instant::now();
    let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(child.stdout.as_mut().unwrap()).lines();
    let mut banner = String::new();
    let result = timeout(DEV_STARTUP_TIMEOUT, async {
        let mut in_workflows = false;
        while let Some(line) = lines.next_line().await? {
            if in_workflows && line.trim().is_empty() {
                return Ok(());
            }
            in_workflows |= line.trim_start().starts_with("Workflow ");
            banner.push_str(&line);
            banner.push('\n');
        }
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "fiber dev closed stdout during startup",
        ))
    })
    .await;
    if !matches!(result, Ok(Ok(()))) {
        let status = child.try_wait();
        let _ = child.start_kill();
        let output = child.wait_with_output().await.unwrap();
        panic!(
            "fiber dev startup failed after {:?}: {result:?}\n\
             Process status before cleanup: {status:?}\n\
             Startup stdout: {banner}{}\nStartup stderr: {}",
            started.elapsed(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }
    let address = banner
        .lines()
        .find_map(|line| line.trim_start().strip_prefix("Local: http://"))
        .expect("fiber dev did not report a listen address")
        .parse()
        .unwrap();
    (child, address, banner)
}

async fn request(address: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    timeout(Duration::from_secs(10), async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, body.into())
    })
    .await
    .expect("timed out waiting for the workflow response")
}

fn guest_component(name: &str) -> PathBuf {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target = std::env::var_os("CARGO_TARGET_DIR").unwrap_or_else(|| "target".into());
    let guest = workspace
        .join(target)
        .join("wasm32-wasip2/release/examples")
        .join(name);
    assert!(
        guest.exists(),
        "Build the WASI guests first with `make guests`"
    );
    guest
}
