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
    time::timeout,
};

const MANIFEST: &str = include_str!("../../../examples/http/fiber.toml");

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
async fn dev_logs_guest_output_and_request_context_to_the_console() {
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
        request(address, "POST", "/message?secret-query", "secret-body")
            .await
            .0,
        200
    );
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let log = timeout(Duration::from_secs(5), async {
        let mut log = String::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            log.push_str(&line);
            if line.contains("invocation_finished") {
                break;
            }
        }
        log
    })
    .await
    .unwrap();
    assert!(log.contains("invocation_started") && log.contains("\"path\":\"/message\""));
    assert!(log.contains("guest_stdout") && log.contains("handling"));
    assert!(log.contains("guest_stderr") && log.contains("diagnostic"));
    assert!(log.contains("invocation_finished") && log.contains("\"http_status\":200"));
    assert!(!log.contains("secret-"));
    assert!(!dir.join(".fiber/service/logs").exists());
}

#[tokio::test]
async fn dev_reports_a_missing_component_before_provisioning_state() {
    let project = TempDir::new("fiber_dev_missing_component").unwrap();
    fs::write(project.path().join("fiber.toml"), MANIFEST).unwrap();

    let command = dev_command(project.path()).output().await.unwrap();
    assert!(!command.status.success());
    let error = String::from_utf8_lossy(&command.stderr);
    assert!(error.contains("kv_workflow.wasm"), "{error}");
    assert!(error.contains("build it first"), "{error}");
    assert!(!project.path().join(".fiber").exists());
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
