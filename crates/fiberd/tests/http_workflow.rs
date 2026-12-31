use std::{
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use fiber_log::Logger;
use fiberd::{HttpService, Registry, migrate_workflow_databases};
use rusqlite::{Connection, params};
use serde_json::Value;
use tempdir::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

#[tokio::test]
async fn http_sdk_exposes_query_headers_and_typed_bodies() {
    let dir = TempDir::new("fiberd_http_request_sdk").unwrap();
    let master = dir.path().join("master.sqlite");
    seed_deployments(&master, "examples/inspect_request.wasm");

    let server = TestServer::start(&master).await;
    let address = server.address;
    let path = "/alpha?search=two+words&search=other&tag=a%2Bb&tag=c&limit=2";
    let json = r#"{"message":"hello"}"#;
    let (status, body) = request_with_headers(
        address,
        "POST",
        path,
        json,
        &[
            ("Content-Type", "application/json"),
            ("X-Source", "one"),
            ("x-source", "two"),
        ],
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        format!(
            "/alpha {address} http=true\nsearch=two words tags=a+b,c limit=2\nsource=one (2)\nhello ({} bytes)\n",
            json.len()
        ),
    );

    let form = "message=hello+from+form";
    let (status, body) = request_with_headers(
        address,
        "POST",
        "/beta?limit=3",
        form,
        &[(
            "content-type",
            "application/x-www-form-urlencoded; charset=utf-8",
        )],
    )
    .await;
    assert_eq!(status, 200);
    assert!(
        body.ends_with(&format!("hello from form ({} bytes)\n", form.len())),
        "{body}"
    );

    let (status, body) = request_with_headers(
        address,
        "POST",
        "/beta?limit=1",
        "plain text",
        &[("content-type", "text/plain; charset=utf-8")],
    )
    .await;
    assert_eq!(status, 200);
    assert!(body.ends_with("plain text (10 bytes)\n"), "{body}");

    assert_eq!(
        request(address, "POST", "/alpha?limit=bad", json).await,
        (400, "Invalid query parameters\n".into())
    );
    assert_eq!(
        request(address, "POST", "/alpha?limit=1", "{").await,
        (400, "Invalid JSON body\n".into())
    );
    assert_eq!(
        request(address, "POST", "/alpha?limit=1", &"a".repeat(257)).await,
        (413, "Request body too large\n".into())
    );
    server.stop().await;
}

#[tokio::test]
async fn saves_http_context_guest_output_and_outcomes_in_separate_files() {
    let dir = TempDir::new("fiberd_invocation_logs").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "examples/http_logging.wasm");
    for (id, path) in [
        ("trap", "/trap"),
        ("timeout", "/timeout"),
        ("noisy", "/noisy"),
    ] {
        connection.execute(
            "INSERT INTO workflows (namespace_id, workflow_id, revision, route_path, component_path, working_directory, database_path)
             SELECT 'alpha', ?1, revision, ?2, component_path, working_directory, database_path
             FROM workflows WHERE route_path = '/alpha'",
            params![id, path],
        ).unwrap();
    }
    let logs = dir.path().join("logs");
    let server = TestServer::with_file_logs(&master, &logs).await;
    let address = server.address;
    let (alpha, trap, slow, noisy) = tokio::join!(
        request(address, "POST", "/alpha?secret-query", "secret-body"),
        request(address, "GET", "/trap", ""),
        request(address, "GET", "/timeout", ""),
        request(address, "GET", "/noisy", ""),
    );
    assert_eq!((alpha.0, trap.0, slow.0, noisy.0), (200, 502, 504, 200));
    assert_eq!(
        request(address, "GET", "/unknown?secret-query", "").await.0,
        404
    );
    let invocation_dir = logs.join("invocations");
    let saved = logs.join("saved");
    fs::rename(&invocation_dir, &saved).unwrap();
    assert_eq!(request(address, "GET", "/alpha", "").await.0, 503);
    fs::rename(saved, invocation_dir).unwrap();
    server.stop().await;

    let runs = invocation_logs(&logs);
    assert_eq!(runs.len(), 4);
    for (path, status, outcome) in [
        ("/alpha", 200, "response"),
        ("/trap", 502, "runtime_error"),
        ("/timeout", 504, "timed_out"),
        ("/noisy", 200, "response"),
    ] {
        let run = runs
            .iter()
            .find(|run| run[0]["fields"]["path"] == path)
            .unwrap();
        let start = run.first().unwrap();
        let finish = run.last().unwrap();
        assert_eq!(start["event"], "invocation_started");
        assert_eq!(start["trigger"], "http");
        assert_eq!(start["namespace"], "alpha");
        assert_eq!(start["fields"]["route"], path);
        assert_eq!(finish["event"], "invocation_finished");
        assert_eq!(finish["fields"]["outcome"]["http_status"], status);
        assert_eq!(finish["fields"]["outcome"]["kind"], outcome);
        assert!(
            run.iter()
                .all(|entry| entry["invocation_id"] == start["invocation_id"])
        );
        for (source, message) in [
            ("guest_stdout", format!("handling {path}")),
            ("guest_stderr", format!("diagnostic for {path}")),
        ] {
            let text: String = run
                .iter()
                .filter(|entry| entry["source"] == source)
                .filter_map(|entry| entry["fields"]["text"].as_str())
                .collect();
            assert!(text.contains(&message), "{path}: missing {source}");
        }
        if path == "/alpha" {
            assert_eq!(start["fields"]["method"], "POST");
            assert_eq!(start["fields"]["body_bytes"], 11);
        }
        if path == "/noisy" {
            assert!(finish["fields"]["dropped_guest_bytes"].as_u64().unwrap() > 0);
        }
        assert!(!serde_json::to_string(run).unwrap().contains("secret-"));
    }
    let service = fs::read_to_string(logs.join("service.jsonl")).unwrap();
    assert!(service.contains("http_rejected") && service.contains("/unknown"));
    assert!(service.contains("log_write_failed"));
    assert!(!service.contains("secret-query"));
}

#[tokio::test]
async fn file_logging_skips_muted_workflows_and_namespaces() {
    let dir = TempDir::new("fiberd_disabled_logs").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "examples/http_logging.wasm");
    connection
        .execute_batch(
            "UPDATE namespaces SET disable_logs = 1 WHERE id = 'alpha';
             INSERT INTO workflows (
                 namespace_id, workflow_id, revision, route_path, component_path,
                 working_directory, database_path, disable_logs
             )
             SELECT 'beta', 'private', revision, '/private', component_path,
                    working_directory, database_path, 1
             FROM workflows WHERE route_path = '/beta';",
        )
        .unwrap();
    let logs = dir.path().join("logs");
    let server = TestServer::with_file_logs(&master, &logs).await;
    for path in ["/alpha", "/private", "/beta"] {
        assert_eq!(request(server.address, "GET", path, "").await.0, 200);
    }
    assert_eq!(
        request(
            server.address,
            "POST",
            "/private",
            &"a".repeat(1024 * 1024 + 1)
        )
        .await
        .0,
        413
    );
    server.stop().await;

    let runs = invocation_logs(&logs);
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0][0]["fields"]["path"], "/beta");
    assert!(runs[0].iter().any(|line| line["source"] == "guest_stderr"));
    let service = fs::read_to_string(logs.join("service.jsonl")).unwrap();
    assert!(service.contains("listening"));
    assert!(!service.contains("/private"), "{service}");
}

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
    let migrations = dir.path().join("counter-migrations");
    fs::create_dir(&migrations).unwrap();
    fs::write(
        migrations.join("0001_counters.sql"),
        "CREATE TABLE counters (name TEXT PRIMARY KEY, hits INTEGER NOT NULL);",
    )
    .unwrap();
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
    connection
        .execute(
            "UPDATE workflows SET sqlite_migrations_path = ?1 WHERE sqlite_enabled = 1",
            [migrations.to_str().unwrap()],
        )
        .unwrap();

    let server = TestServer::start(&master).await;
    assert_eq!(request(server.address, "GET", "/alpha", "").await.0, 500);
    assert!(!dir.path().join("alpha.sqlite").exists());
    server.stop().await;

    let registry = Registry::load(&master).await.unwrap();
    migrate_workflow_databases(&registry, &master).unwrap();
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
async fn queue_shutdown_cancels_active_workers_before_flushing_logs() {
    let dir = TempDir::new("fiberd_queue_shutdown").unwrap();
    let master = dir.path().join("master.sqlite");
    let connection = seed_deployments(&master, "examples/queue_producer.wasm");
    connection
        .execute(
            "UPDATE workflows SET route_path = NULL, queue_key = 'reports', queue_concurrency = 2,
                    component_path = ?1
             WHERE namespace_id = 'alpha'",
            [guest_path("examples/queue_concurrency.wasm")
                .to_str()
                .unwrap()],
        )
        .unwrap();
    let logs = dir.path().join("logs");
    let server = TestServer::with_file_logs(&master, &logs).await;
    let resources = dir.path().join("resources.sqlite");
    let queue = fiber_queue::Store::open(resources.clone())
        .unwrap()
        .namespace("alpha");
    let mut jobs = Vec::new();
    for _ in 0..2 {
        jobs.push(queue.enqueue("reports".into(), vec![]).await.unwrap());
    }
    let files = dir.path().join("alpha");
    timeout(Duration::from_secs(8), async {
        while !jobs
            .iter()
            .all(|id| files.join(format!("{id}.txt")).exists())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both queue workers should start before shutdown");

    timeout(Duration::from_secs(5), server.stop())
        .await
        .expect("shutdown should join the queue workers");
    let runs = invocation_logs(&logs);
    assert_eq!(runs.len(), 2);
    for id in jobs {
        let run = runs
            .iter()
            .find(|run| run[0]["fields"]["job_id"] == id)
            .unwrap();
        let finished = run.last().unwrap();
        assert_eq!(finished["event"], "invocation_finished");
        assert_eq!(finished["fields"]["outcome"]["kind"], "cancelled");
        let job = fiber_queue::inspect_job(&resources, "alpha", &id)
            .unwrap()
            .unwrap();
        assert_eq!(job.attempt, 1);
        assert!(matches!(job.state, fiber_queue::JobState::Leased { .. }));
    }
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

    let logs = dir.path().join("logs");
    let server = TestServer::with_file_logs(&master, &logs).await;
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
    // Delivery state can settle before the handler and invocation log finish.
    // Wait for all five outcomes before shutdown, which cancels active handlers.
    timeout(Duration::from_secs(10), async {
        loop {
            let finished = fs::read_dir(logs.join("invocations"))
                .unwrap()
                .filter(|entry| {
                    let run = fs::read_to_string(entry.as_ref().unwrap().path()).unwrap();
                    run.ends_with('\n')
                        && run.contains("\"trigger\":\"event\"")
                        && run.contains("\"event\":\"invocation_finished\"")
                })
                .count();
            if finished == 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("event invocations did not finish");
    let output = dir.path().join("written/reports").join(format!("{id}.txt"));
    assert_eq!(fs::read_to_string(output).unwrap(), "Daily report");
    assert!(!dir.path().join("different-namespace/reports").exists());
    server.stop().await;
    let mut retries: Vec<_> = invocation_logs(&logs)
        .into_iter()
        .filter(|run| run[0]["workflow"] == "fails-before-start")
        .map(|run| {
            let start = &run[0];
            assert_eq!(start["fields"]["event_id"], id);
            assert_eq!(start["fields"]["name"], "report");
            assert_eq!(
                run.last().unwrap()["fields"]["outcome"]["stage"],
                "Configure"
            );
            start["fields"]["attempt"].as_u64().unwrap()
        })
        .collect();
    retries.sort_unstable();
    assert_eq!(retries, [1, 2, 3]);
}

struct TestServer {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    async fn start(master: &Path) -> Self {
        Self::with_app(HttpService::load(master).await.unwrap()).await
    }

    async fn with_file_logs(master: &Path, logs: &Path) -> Self {
        let logger = Logger::files(logs).unwrap();
        Self::with_app(HttpService::load_with_logger(master, logger).await.unwrap()).await
    }

    async fn with_app(app: HttpService) -> Self {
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

fn invocation_logs(logs: &Path) -> Vec<Vec<Value>> {
    fs::read_dir(logs.join("invocations"))
        .unwrap()
        .map(|file| {
            let path = file.unwrap().path();
            let run: Vec<Value> = fs::read_to_string(&path)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(
                run[0]["invocation_id"],
                path.file_stem().unwrap().to_str().unwrap()
            );
            run
        })
        .collect()
}

fn seed_deployments(master: &Path, component: &str) -> Connection {
    let root = master.parent().unwrap();
    let connection = Connection::open(master).unwrap();
    fiberd::migrate_master_database(&connection).unwrap();
    connection
        .execute_batch(include_str!("fixtures/deployed_http.sql"))
        .unwrap();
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
    request_with_headers(address, method, path, body, &[]).await
}

async fn request_with_headers(
    address: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len(),
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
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
