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
            "UPDATE workflows SET sqlite_enabled = 1;
             INSERT INTO workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path
             )
             SELECT 'empty', workflow_id, revision, '/disabled',
                    component_path, working_directory, database_path
             FROM workflows WHERE route_path = '/alpha';",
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
            "UPDATE workflows SET kv_enabled = 1;
             INSERT INTO workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path, kv_enabled
             )
             SELECT namespace_id, 'another', revision, '/another',
                    component_path, working_directory, database_path, 1
             FROM workflows WHERE route_path = '/alpha';
             INSERT INTO workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path
             )
             SELECT 'empty', workflow_id, revision, '/disabled',
                    component_path, working_directory, database_path
             FROM workflows WHERE route_path = '/alpha';",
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

#[tokio::test]
async fn cron_invokes_a_real_guest_while_http_is_served() {
    let dir = TempDir::new("fiberd_cron_workflow").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "http_workflow.wasm");
    let cron_dir = dir.path().join("scheduled");
    fs::create_dir(&cron_dir).unwrap();
    connection
        .execute(
            "INSERT INTO workflows (
                 namespace_id, workflow_id, revision, cron_expression,
                 component_path, working_directory, database_path
             ) VALUES ('beta', 'report', 'v1', '* * * * * *', ?1, ?2, ?3)",
            params![
                guest_path("examples/cron_workflow.wasm").to_str().unwrap(),
                cron_dir.to_str().unwrap(),
                dir.path().join("scheduled.sqlite").to_str().unwrap()
            ],
        )
        .unwrap();

    let server = TestServer::start(&master).await;
    assert_eq!(request(server.address, "GET", "/beta", "").await.0, 200,);

    let log = cron_dir.join("ticks.txt");
    let line = timeout(Duration::from_secs(8), async {
        loop {
            if let Ok(log) = tokio::fs::read_to_string(&log).await
                && let Some((line, _)) = log.split_once('\n')
            {
                break line.to_owned();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let fields: Vec<_> = line.split_whitespace().collect();
    assert_eq!(fields[0], "beta/report");
    let scheduled: i64 = fields[1].parse().unwrap();
    assert!(scheduled > 0);
    assert_eq!(scheduled % 1000, 0);
    assert_eq!(fields[2], "second");
    assert!(!dir.path().join("beta/ticks.txt").exists());
    server.stop().await;
}

#[tokio::test]
async fn queued_http_jobs_survive_restart_and_are_acknowledged_by_the_namespace_guest() {
    let dir = TempDir::new("fiberd_queue_workflow").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "examples/queue_producer.wasm");
    connection
        .execute_batch(
            "UPDATE workflows SET queue_enabled = 1;
             INSERT INTO workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path
             )
             SELECT 'empty', workflow_id, revision, '/disabled',
                    component_path, working_directory, database_path
             FROM workflows WHERE route_path = '/alpha';",
        )
        .unwrap();

    let server = TestServer::start(&master).await;
    let (status, alpha_id) = request(server.address, "POST", "/alpha", "Alpha report").await;
    assert_eq!(status, 202);
    let (status, beta_id) = request(server.address, "POST", "/beta", "Beta report").await;
    assert_eq!(status, 202);
    assert_eq!(
        request(server.address, "POST", "/disabled", "no access").await,
        (403, "Queue not enabled\n".into()),
    );
    server.stop().await;

    let workspace = dir.path().join("receiver");
    fs::create_dir(&workspace).unwrap();
    connection
        .execute(
            "INSERT INTO workflows (
                 namespace_id, workflow_id, revision, queue_key,
                 component_path, working_directory, database_path
             ) VALUES ('alpha', 'worker', 'v1', 'reports', ?1, ?2, ?3)",
            params![
                guest_path("examples/queue_workflow.wasm").to_str().unwrap(),
                workspace.to_str().unwrap(),
                dir.path().join("receiver.sqlite").to_str().unwrap(),
            ],
        )
        .unwrap();

    let server = TestServer::start(&master).await;
    let resources = Connection::open(dir.path().join("resources.sqlite")).unwrap();
    let output = workspace.join(format!("{}.txt", alpha_id.trim()));
    timeout(Duration::from_secs(8), async {
        loop {
            let pending: bool = resources
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM queue_jobs WHERE id = ?1)",
                    [alpha_id.trim()],
                    |row| row.get(0),
                )
                .unwrap();
            if !pending {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fs::read_to_string(output).unwrap(), "Alpha report");
    assert!(!workspace.join(format!("{}.txt", beta_id.trim())).exists());
    let beta_attempt: i64 = resources
        .query_row(
            "SELECT attempt FROM queue_jobs WHERE namespace_id = 'beta' AND id = ?1",
            [beta_id.trim()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(beta_attempt, 0);
    server.stop().await;
}

#[tokio::test]
async fn durable_events_fan_out_only_in_the_publisher_namespace_and_retry_only_before_start() {
    let dir = TempDir::new("fiberd_events").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "examples/event_publisher.wasm");
    connection
        .execute(
            "UPDATE workflows SET events_enabled = 1 WHERE namespace_id = 'alpha'",
            [],
        )
        .unwrap();
    for (namespace, workflow) in [
        ("alpha", "written"),
        ("alpha", "fails-after-start"),
        ("alpha", "fails-before-start"),
        ("beta", "different-namespace"),
    ] {
        let workspace = dir.path().join(workflow);
        if workflow != "fails-before-start" {
            fs::create_dir(&workspace).unwrap();
        }
        if workflow == "fails-after-start" {
            fs::write(
                workspace.join("reports"),
                "prevents the guest from creating a directory",
            )
            .unwrap();
        }
        connection
            .execute(
                "INSERT INTO workflows (
                     namespace_id, workflow_id, revision, event_name,
                     component_path, working_directory, database_path
                 ) VALUES (?1, ?2, 'v1', 'report', ?3, ?4, ?5)",
                params![
                    namespace,
                    workflow,
                    guest_path("examples/event_workflow.wasm").to_str().unwrap(),
                    workspace.to_str().unwrap(),
                    dir.path()
                        .join(format!("{workflow}.sqlite"))
                        .to_str()
                        .unwrap(),
                ],
            )
            .unwrap();
    }

    let server = TestServer::start(&master).await;
    assert_eq!(
        request(server.address, "POST", "/beta", "no access").await,
        (403, "Events not enabled\n".into())
    );
    let (status, id) = request(server.address, "POST", "/alpha", "Daily report").await;
    assert_eq!(status, 202);
    let id = id.trim();
    let resources = Connection::open(dir.path().join("resources.sqlite")).unwrap();
    let deliveries = timeout(Duration::from_secs(10), async {
        loop {
            let mut statement = resources
                .prepare(
                    "SELECT workflow_id, status, attempt FROM event_deliveries
                     WHERE event_id = ?1 ORDER BY workflow_id",
                )
                .unwrap();
            let deliveries: Vec<(String, String, u32)> = statement
                .query_map([id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            if deliveries.len() == 3
                && deliveries
                    .iter()
                    .all(|(_, status, _)| matches!(status.as_str(), "started" | "failed"))
            {
                break deliveries;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        deliveries,
        [
            ("fails-after-start".into(), "started".into(), 1),
            ("fails-before-start".into(), "failed".into(), 3),
            ("written".into(), "started".into(), 1),
        ],
    );
    let output = dir.path().join("written/reports").join(format!("{id}.txt"));
    assert_eq!(fs::read_to_string(output).unwrap(), "Daily report");
    assert!(!dir.path().join("different-namespace/reports").exists());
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
        include_str!("../migrations/0005_cron_workflows.sql"),
        include_str!("../migrations/0006_queue_workflows.sql"),
        include_str!("../migrations/0007_event_workflows.sql"),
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
                "UPDATE workflows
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
