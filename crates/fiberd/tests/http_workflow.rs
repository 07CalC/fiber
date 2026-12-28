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
    seed_deployments(&master, "http_workflow.wasm");

    let server = TestServer::start(&master).await;
    let address = server.address;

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

    server.stop().await;
}

#[tokio::test]
async fn http_workflows_keep_sqlite_writes_in_their_own_database() {
    let dir = TempDir::new("fiberd_sqlite_workflow").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "examples/sqlite_workflow.wasm");
    for id in ["alpha", "beta"] {
        Connection::open(dir.path().join(format!("{id}.sqlite")))
            .unwrap()
            .execute_batch("CREATE TABLE counters (name TEXT PRIMARY KEY, hits INTEGER NOT NULL);")
            .unwrap();
    }
    connection
        .execute_batch(
            "UPDATE http_workflows SET sqlite_enabled = 1;
             INSERT INTO http_workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path
             )
             SELECT 'empty', workflow_id, revision, '/disabled',
                    component_path, working_directory, database_path
             FROM http_workflows WHERE route_path = '/alpha';",
        )
        .unwrap();

    let server = TestServer::start(&master).await;
    let address = server.address;

    assert_eq!(
        request(address, "POST", "/alpha", "").await,
        (200, "1\n".into())
    );
    assert_eq!(
        request(address, "POST", "/alpha", "").await,
        (200, "2\n".into())
    );
    assert_eq!(
        request(address, "GET", "/alpha", "").await,
        (200, "2\n".into())
    );
    assert_eq!(
        request(address, "GET", "/beta", "").await,
        (200, "0\n".into())
    );
    assert_eq!(
        request(address, "POST", "/disabled", "").await,
        (403, "SQLite not enabled\n".into())
    );

    server.stop().await;
}

#[tokio::test]
async fn http_workflows_get_persistent_private_kv_when_enabled() {
    let dir = TempDir::new("fiberd_kv_workflow").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "examples/kv_workflow.wasm");
    connection
        .execute_batch(
            "UPDATE http_workflows SET kv_enabled = 1;
             INSERT INTO http_workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path, kv_enabled
             )
             SELECT namespace_id, 'another', revision, '/another',
                    component_path, working_directory, database_path, 1
             FROM http_workflows WHERE route_path = '/alpha';
             INSERT INTO http_workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path
             )
             SELECT 'empty', workflow_id, revision, '/disabled',
                    component_path, working_directory, database_path
             FROM http_workflows WHERE route_path = '/alpha';",
        )
        .unwrap();

    let server = TestServer::start(&master).await;
    assert_eq!(
        request(server.address, "PUT", "/alpha", "first").await,
        (200, "Stored\n".into()),
    );
    assert_eq!(
        request(server.address, "PUT", "/beta", "second").await,
        (200, "Stored\n".into()),
    );
    assert_eq!(
        request(server.address, "GET", "/another", "").await,
        (404, "Key not found\n".into()),
    );
    assert_eq!(
        request(server.address, "GET", "/disabled", "").await,
        (403, "KV not enabled\n".into()),
    );
    server.stop().await;

    let server = TestServer::start(&master).await;
    assert_eq!(
        request(server.address, "GET", "/alpha", "").await,
        (200, "first".into()),
    );
    assert_eq!(
        request(server.address, "DELETE", "/alpha", "").await,
        (200, "Deleted\n".into()),
    );
    assert_eq!(
        request(server.address, "GET", "/alpha", "").await,
        (404, "Key not found\n".into()),
    );
    assert_eq!(
        request(server.address, "GET", "/beta", "").await,
        (200, "second".into()),
    );
    server.stop().await;
}

struct TestServer {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    async fn start(master: &Path) -> Self {
        let app = HttpService::load(master).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(app.serve(listener, async {
            let _ = stopped.await;
        }));
        Self {
            address,
            stop,
            task,
        }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
    }
}

fn seed_deployments(master: &Path, component: &str) -> Connection {
    let root = master.parent().unwrap();
    let connection = Connection::open(master).unwrap();
    for sql in [
        include_str!("../migrations/0001_http_registry.sql"),
        include_str!("../migrations/0002_namespace_names.sql"),
        include_str!("../migrations/0003_workflow_sqlite.sql"),
        include_str!("../migrations/0004_workflow_kv.sql"),
        include_str!("fixtures/deployed_http.sql"),
    ] {
        connection.execute_batch(sql).unwrap();
    }
    let guest = guest_path(component);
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
    connection
}

fn guest_path(component: &str) -> PathBuf {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target = env::var_os("CARGO_TARGET_DIR").unwrap_or_else(|| "target".into());
    workspace
        .join(target)
        .join("wasm32-wasip2/release")
        .join(component)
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
