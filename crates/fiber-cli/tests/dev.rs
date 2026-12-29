use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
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
async fn dev_serves_the_project_and_keeps_state_when_the_manifest_changes() {
    let project = TempDir::new("fiber_dev").unwrap();
    let dir = project.path();
    fs::write(dir.join("fiber.toml"), MANIFEST).unwrap();
    fs::copy(
        guest_component("kv_workflow.wasm"),
        dir.join("kv_workflow.wasm"),
    )
    .unwrap();

    let (mut service, address) = start(dir).await;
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
async fn dev_prints_only_the_method_path_and_duration_for_each_http_request() {
    let project = TempDir::new("fiber_dev_logs").unwrap();
    let dir = project.path();
    fs::write(
        dir.join("fiber.toml"),
        MANIFEST.replace("kv_workflow.wasm", "http_logging.wasm"),
    )
    .unwrap();
    fs::copy(
        guest_component("http_logging.wasm"),
        dir.join("http_logging.wasm"),
    )
    .unwrap();
    let mut command = dev_command(dir);
    command.stderr(Stdio::piped());
    let (mut child, address) = start_command(command).await;
    assert_eq!(
        request(address, "GET", "/message?secret-query", "").await.0,
        200
    );
    assert_eq!(request(address, "GET", "/missing", "").await.0, 404);
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    for path in ["/message", "/missing"] {
        let line = timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let duration = line
            .strip_prefix(&format!("GET {path} "))
            .and_then(|value| value.strip_suffix("ms"))
            .unwrap_or_else(|| panic!("unexpected dev log line: {line}"));
        assert!(duration.parse::<u64>().is_ok(), "{line}");
    }
    assert!(!dir.join(".fiber/service/logs").exists());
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
    let command = timeout(Duration::from_secs(10), dev_command(project).output())
        .await
        .unwrap()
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

async fn start_command(mut command: Command) -> (Child, SocketAddr) {
    let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
    let mut stdout = BufReader::new(child.stdout.as_mut().unwrap());
    let mut line = String::new();
    timeout(Duration::from_secs(15), stdout.read_line(&mut line))
        .await
        .expect("timed out starting fiber dev")
        .unwrap();
    let address = line
        .trim()
        .strip_prefix("fiber dev listening on http://")
        .expect("fiber dev did not report a listen address")
        .parse()
        .unwrap();
    (child, address)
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
