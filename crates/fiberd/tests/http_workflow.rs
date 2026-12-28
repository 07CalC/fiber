use std::{
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use fiberd::HttpService;
use rusqlite::{Connection, params};
use tempdir::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

#[tokio::test]
async fn routes_http_to_a_wasi_guest_with_namespace_environment_and_files() {
    let dir = TempDir::new("fiberd_http_workflow").unwrap();
    let master = dir.path().join("master.sqlite");
    seed_deployments(&master);

    let app = HttpService::load(&master)
        .await
        .expect("build the WASI guest first with `make guests`");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(app.serve(listener, async {
        let _ = stopped.await;
    }));

    assert_eq!(
        request(address, "GET", "/alpha", "").await,
        (200, "first: Alpha workspace\nMethod::Get /alpha\n".into()),
    );
    assert_eq!(
        request(address, "POST", "/beta?q=1", "sample").await,
        (
            200,
            "second: Beta workspace\nMethod::Post /beta?q=1\nsample".into()
        ),
    );
    assert_eq!(
        request(address, "GET", "/alpha/", "").await,
        (404, "No workflow for this path\n".into()),
    );

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

fn seed_deployments(master: &Path) {
    let root = master.parent().unwrap();
    let connection = Connection::open(master).unwrap();
    for sql in [
        include_str!("../migrations/0001_http_registry.sql"),
        include_str!("../migrations/0002_namespace_names.sql"),
        include_str!("fixtures/deployed_http.sql"),
    ] {
        connection.execute_batch(sql).unwrap();
    }
    let guest = guest_path();
    assert!(
        guest.is_file(),
        "build the WASI guest with `make guests`: {}",
        guest.display()
    );
    for (id, message) in [("alpha", "Alpha workspace"), ("beta", "Beta workspace")] {
        let workspace = root.join(id);
        fs::create_dir(&workspace).unwrap();
        fs::write(workspace.join("message.txt"), message).unwrap();
        connection
            .execute(
                "UPDATE http_workflows
                 SET component_path = ?1, working_directory = ?2, database_path = ?3
                 WHERE namespace_id = ?4",
                params![
                    guest.to_str().unwrap(),
                    workspace.to_str().unwrap(),
                    root.join(format!("{id}.sqlite")).to_str().unwrap(),
                    id
                ],
            )
            .unwrap();
    }
}

fn guest_path() -> PathBuf {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target = env::var_os("CARGO_TARGET_DIR").unwrap_or_else(|| "target".into());
    workspace
        .join(target)
        .join("wasm32-wasip2/release/http_workflow.wasm")
}

async fn request(address: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut bytes = Vec::new();
    timeout(Duration::from_secs(10), stream.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    let response = String::from_utf8(bytes).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, body.to_owned())
}
