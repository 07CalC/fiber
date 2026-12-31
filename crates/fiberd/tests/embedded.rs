use std::{
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use fiberd::deployment::{self, Release};
use rusqlite::{Connection, params};
use tempdir::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::{sleep, timeout},
};

#[tokio::test]
async fn embedded_runtime_accepts_an_empty_registry_and_activates_on_the_same_listener() {
    let dir = TempDir::new("fiberd_embedded_activate").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let master = root.join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    drop(connection);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = oneshot::channel();
    let (runtime, task) = fiberd::start_embedded(&master, listener, async move {
        let _ = stopped.await;
    })
    .await
    .unwrap();
    assert_eq!(request(address, "/alpha").await.0, 404);

    let release = seed_release(&root, "release-one", "alpha", false);
    deployment::publish(&master, &release, None).unwrap();
    let mut changes = runtime.subscribe();
    runtime.request_activation(&release.id).unwrap();
    wait_for_update(&mut changes, &master, &release.id).await;
    assert_eq!(request(address, "/alpha").await.0, 200);

    shutdown.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(runtime.request_activation(&release.id).is_err());
    assert!(changes.changed().await.is_err());
    assert!(!deployment::daemon_running(&master).unwrap());
    let service = fs::read_to_string(root.join("logs/service.jsonl")).unwrap();
    assert!(service.contains("\"event\":\"listening\""), "{service}");
    assert!(
        service.contains("\"event\":\"service_stopped\""),
        "{service}"
    );
}

#[tokio::test]
async fn embedded_runtime_retries_status_after_swapping_in_memory() {
    let dir = TempDir::new("fiberd_embedded_retry").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let master = root.join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    drop(connection);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = oneshot::channel();
    let (runtime, task) = fiberd::start_embedded(&master, listener, async move {
        let _ = stopped.await;
    })
    .await
    .unwrap();

    let release = seed_release(&root, "release-retry", "alpha", false);
    deployment::publish(&master, &release, None).unwrap();
    let blocker = Connection::open(&master).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut changes = runtime.subscribe();
    runtime.request_activation(&release.id).unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            if request(address, "/alpha").await.0 == 200 {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the swapped snapshot should serve while status persistence is blocked");
    assert!(deployment::status(&master).unwrap().pending());
    blocker.execute_batch("COMMIT").unwrap();
    drop(blocker);
    wait_for_update(&mut changes, &master, &release.id).await;
    assert_eq!(
        deployment::status(&master).unwrap().serving.unwrap().id,
        release.id
    );

    shutdown.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn embedded_runtime_keeps_logs_disabled_for_a_quiet_first_release() {
    let dir = TempDir::new("fiberd_embedded_quiet").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let master = root.join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    drop(connection);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = oneshot::channel();
    let (runtime, task) = fiberd::start_embedded(&master, listener, async move {
        let _ = stopped.await;
    })
    .await
    .unwrap();

    let release = seed_release(&root, "release-quiet", "quiet", true);
    deployment::publish(&master, &release, None).unwrap();
    let mut changes = runtime.subscribe();
    runtime.request_activation(&release.id).unwrap();
    wait_for_update(&mut changes, &master, &release.id).await;
    assert_eq!(request(address, "/quiet").await.0, 200);

    shutdown.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!root.join("logs").exists());
}

#[tokio::test]
async fn embedded_runtime_wakes_waiters_after_activation_failure() {
    let dir = TempDir::new("fiberd_embedded_failure").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let master = root.join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    drop(connection);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = oneshot::channel();
    let (runtime, task) = fiberd::start_embedded(&master, listener, async move {
        let _ = stopped.await;
    })
    .await
    .unwrap();

    let release = Release {
        id: "release-missing".into(),
        namespace_id: "alpha".into(),
        registry_path: root.join("missing.sqlite"),
    };
    deployment::publish(&master, &release, None).unwrap();
    let mut changes = runtime.subscribe();
    runtime.request_activation(&release.id).unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            changes.changed().await.unwrap();
            if deployment::status(&master)
                .unwrap()
                .activation_error
                .is_some()
            {
                break;
            }
        }
    })
    .await
    .expect("a failed activation should wake subscribers");
    let status = deployment::status(&master).unwrap();
    assert!(status.serving.is_none());
    assert!(status.activation_error.is_some());
    assert_eq!(request(address, "/alpha").await.0, 404);

    shutdown.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn embedded_runtime_reuses_a_prepared_release_once() {
    let dir = TempDir::new("fiberd_embedded_prepare").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let master = root.join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    drop(connection);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = oneshot::channel();
    let (runtime, task) = fiberd::start_embedded(&master, listener, async move {
        let _ = stopped.await;
    })
    .await
    .unwrap();

    let release = seed_release(&root, "release-prepared", "alpha", false);
    runtime.prepare_release(&release).await.unwrap();
    assert!(!root.join("logs").exists());
    runtime.discard_prepared("some-other-release");
    fs::remove_file(&release.registry_path).unwrap();

    deployment::publish(&master, &release, None).unwrap();
    let mut changes = runtime.subscribe();
    runtime.request_activation(&release.id).unwrap();
    wait_for_update(&mut changes, &master, &release.id).await;
    assert_eq!(request(address, "/alpha").await.0, 200);

    shutdown.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let service = fs::read_to_string(root.join("logs/service.jsonl")).unwrap();
    assert!(service.contains("\"event\":\"listening\""), "{service}");
}

#[tokio::test]
async fn embedded_runtime_discards_a_prepared_release() {
    let dir = TempDir::new("fiberd_embedded_discard").unwrap();
    let root = dir.path().canonicalize().unwrap();
    let master = root.join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    drop(connection);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = oneshot::channel();
    let (runtime, task) = fiberd::start_embedded(&master, listener, async move {
        let _ = stopped.await;
    })
    .await
    .unwrap();

    let release = seed_release(&root, "release-discarded", "alpha", true);
    runtime.prepare_release(&release).await.unwrap();
    runtime.discard_prepared(&release.id);
    fs::remove_file(&release.registry_path).unwrap();

    deployment::publish(&master, &release, None).unwrap();
    let mut changes = runtime.subscribe();
    runtime.request_activation(&release.id).unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            changes.changed().await.unwrap();
            if deployment::status(&master)
                .unwrap()
                .activation_error
                .is_some()
            {
                break;
            }
        }
    })
    .await
    .expect("a discarded candidate should not be activated");
    assert_eq!(request(address, "/alpha").await.0, 404);

    shutdown.send(()).unwrap();
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn wait_for_update(
    changes: &mut tokio::sync::watch::Receiver<u64>,
    master: &Path,
    release: &str,
) {
    timeout(Duration::from_secs(10), async {
        loop {
            changes.changed().await.unwrap();
            let status = deployment::status(master).unwrap();
            if status
                .serving
                .as_ref()
                .is_some_and(|serving| serving.id == release)
            {
                break;
            }
        }
    })
    .await
    .expect("runtime did not write the activation status");
}

fn seed_release(root: &Path, id: &str, namespace: &str, disable_logs: bool) -> Release {
    let directory = root.join("releases").join(id);
    fs::create_dir_all(&directory).unwrap();
    let registry_path = directory.join("registry.sqlite");
    let workspace = directory.join("files");
    fs::create_dir_all(&workspace).unwrap();
    fs::write(
        workspace.join("message.txt"),
        format!("{namespace} workspace"),
    )
    .unwrap();
    let connection = Connection::open(&registry_path).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    connection
        .execute(
            "INSERT INTO namespaces (id, name, disable_logs) VALUES (?1, ?2, ?3)",
            params![namespace, format!("{namespace} team"), disable_logs],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO namespace_environment (namespace_id, name, value)
             VALUES (?1, 'LABEL', ?2)",
            params![namespace, format!("{namespace}-label")],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO workflows (
                 namespace_id, workflow_id, revision, route_path,
                 component_path, working_directory, database_path
             ) VALUES (?1, 'echo', 'v1', ?2, ?3, ?4, ?5)",
            params![
                namespace,
                format!("/{namespace}"),
                guest_path("http_workflow.wasm").to_str().unwrap(),
                workspace.to_str().unwrap(),
                root.join(format!("{namespace}.sqlite")).to_str().unwrap(),
            ],
        )
        .unwrap();
    Release {
        id: id.to_owned(),
        namespace_id: namespace.to_owned(),
        registry_path,
    }
}

fn guest_path(component: &str) -> PathBuf {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target = env::var_os("CARGO_TARGET_DIR").unwrap_or_else(|| "target".into());
    workspace
        .join(target)
        .join("wasm32-wasip2/release")
        .join(component)
}

async fn request(address: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8(response).unwrap();
    let status = response.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = response
        .split_once("\r\n\r\n")
        .map_or_else(String::new, |(_, body)| body.to_owned());
    (status, body)
}
