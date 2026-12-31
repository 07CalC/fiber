use std::{fs, path::Path, process::Stdio, time::Duration};

use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::{sleep, timeout},
};

struct Host {
    child: Child,
    management: String,
    workflows: String,
    key: String,
}

impl Host {
    async fn start(data: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_fiber-control"))
            .arg(data)
            .args([
                "--management",
                "127.0.0.1:0",
                "--listen",
                "127.0.0.1:0",
                "--allow",
                "kv",
            ])
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        let (management, workflows) = timeout(Duration::from_secs(30), async {
            let management = output.next_line().await.unwrap().unwrap();
            let workflows = output.next_line().await.unwrap().unwrap();
            (
                management.strip_prefix("Management: ").unwrap().to_owned(),
                workflows.strip_prefix("Workflows:  ").unwrap().to_owned(),
            )
        })
        .await
        .expect("control plane did not start");
        let key = fs::read_to_string(data.join("credentials/admin.key")).unwrap();
        Self {
            child,
            management,
            workflows,
            key,
        }
    }

    fn api(
        &self,
        client: &Client,
        method: reqwest::Method,
        path: &str,
        key: &str,
    ) -> reqwest::RequestBuilder {
        client
            .request(method, format!("{}/api/v1/{path}", self.management))
            .bearer_auth(key)
    }

    async fn apply(
        &self,
        client: &Client,
        key: &str,
        request_id: &str,
        body: Vec<u8>,
    ) -> reqwest::Response {
        self.api(client, reqwest::Method::POST, "deployments", key)
            .header("Idempotency-Key", request_id)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap()
    }

    async fn wait(&self, client: &Client, id: &str, key: &str) -> Value {
        timeout(Duration::from_secs(30), async {
            loop {
                let state: Value = self
                    .api(
                        client,
                        reqwest::Method::GET,
                        &format!("deployments/{id}"),
                        key,
                    )
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                assert_ne!(state["state"], "failed", "{state}");
                if state["state"] == "active" {
                    return state;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("release did not activate")
    }
}

fn project(directory: &Path, namespace: &str, route: &str) -> Vec<u8> {
    let workflow = directory.join("workflows/message");
    fs::create_dir_all(&workflow).unwrap();
    fs::write(
        directory.join("fiber.toml"),
        format!(
            "kind = 'namespace'\nschema_version = 1\nid = '{namespace}'\nworkflows = 'workflows'\n"
        ),
    )
    .unwrap();
    fs::write(
        workflow.join("fiber.toml"),
        format!("kind = 'workflow'\nschema_version = 1\nid = 'message'\ncomponent = 'message.wasm'\n[trigger.http]\npath = '{route}'\n[resources]\nkv = true\n"),
    ).unwrap();
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target = std::env::var_os("CARGO_TARGET_DIR").unwrap_or_else(|| "target".into());
    fs::copy(
        workspace
            .join(target)
            .join("wasm32-wasip2/release/examples/kv_workflow.wasm"),
        workflow.join("message.wasm"),
    )
    .expect("build the WASI guests first with make guests");
    fiber_deploy::bundle::pack(directory).unwrap()
}

#[tokio::test]
async fn remote_deploy_is_scoped_idempotent_and_keeps_the_embedded_listener() {
    let temp = TempDir::new().unwrap();
    let data = temp.path().join("data");
    let mut host = Host::start(&data).await;
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    assert_eq!(
        client
            .get(format!("{}/message", host.workflows))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let dashboard = client.get(host.management.clone()).send().await.unwrap();
    assert!(dashboard.status().is_success());
    assert!(dashboard.headers().contains_key("content-security-policy"));
    assert_eq!(
        client
            .get(format!("{}/api/v1/me", host.management))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED,
    );
    let user: Value = host
        .api(&client, reqwest::Method::POST, "users", &host.key)
        .json(&json!({"name": "CI", "role": "deployer", "namespace": "reports"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let key: Value = host
        .api(&client, reqwest::Method::POST, "keys", &host.key)
        .json(&json!({"name": "pipeline", "user_id": user["id"]}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = key["token"].as_str().unwrap();
    let first = project(&temp.path().join("reports"), "reports", "/message");
    let denied = project(&temp.path().join("other"), "other", "/other");
    assert_eq!(
        host.apply(&client, token, "wrong-namespace", denied)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let accepted = host.apply(&client, token, "reports-1", first.clone()).await;
    assert_eq!(accepted.status(), StatusCode::ACCEPTED);
    let operation: Value = accepted.json().await.unwrap();
    let id = operation["id"].as_str().unwrap();
    host.wait(&client, id, token).await;
    let base = &host.workflows;
    client
        .put(format!("{base}/message"))
        .body("kept")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let second = project(&temp.path().join("reports"), "reports", "/message-v2");
    assert_eq!(
        host.apply(&client, token, "reports-1", second.clone())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    let updated: Value = host
        .apply(&client, token, "reports-2", second)
        .await
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    host.wait(&client, updated["id"].as_str().unwrap(), token)
        .await;
    assert_eq!(
        client
            .get(format!("{base}/message"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!("{base}/message-v2"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "kept"
    );
    assert!(host.child.try_wait().unwrap().is_none());
    host.child.kill().await.unwrap();

    let host = Host::start(&data).await;
    let duplicate: Value = host
        .apply(&client, token, "reports-1", first)
        .await
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(duplicate["id"], id);
    assert_eq!(duplicate["state"], "active");
    assert_eq!(
        client
            .get(format!("{}/message-v2", host.workflows))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "kept"
    );
    host.api(
        &client,
        reqwest::Method::DELETE,
        &format!("keys/{}", key["id"].as_str().unwrap()),
        &host.key,
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap();
    assert_eq!(
        host.api(&client, reqwest::Method::GET, "me", token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn startup_finishes_an_operation_published_before_a_process_exit() {
    let temp = TempDir::new().unwrap();
    let data = temp.path().join("data");
    let mut host = Host::start(&data).await;
    host.child.kill().await.unwrap();

    let body = project(&temp.path().join("reports"), "reports", "/recovered");
    let staging = TempDir::new().unwrap();
    let mut project = fiber_deploy::bundle::unpack(&body, staging.path()).unwrap();
    let allowed = fiber_deploy::parse_resources("kv").unwrap();
    fiber_deploy::authorize(&mut project, &allowed).unwrap();
    let id = uuid::Uuid::new_v4();
    let mut publisher = fiber_deploy::Publisher::acquire(&data.join("master.sqlite")).unwrap();
    let release = publisher
        .publish(project, Some(id), async |_| Ok(()), || Ok(()))
        .await
        .unwrap();
    drop(publisher);

    let database = rusqlite::Connection::open(data.join("control.sqlite")).unwrap();
    let actor: String = database
        .query_row(
            "SELECT id FROM auth_users WHERE role = 'admin'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    database
        .execute(
            "INSERT INTO managed_deployments
            (id, actor, idempotency_key, namespace, digest, payload, state, release_id)
         VALUES (?1, ?2, 'recovered', 'reports', X'', ?3, 'activating', ?4)",
            rusqlite::params![id.to_string(), actor, body, release.id],
        )
        .unwrap();
    drop(database);

    let host = Host::start(&data).await;
    let client = Client::new();
    let recovered = host.wait(&client, &id.to_string(), &host.key).await;
    assert_eq!(recovered["release_id"], release.id);
    client
        .put(format!("{}/recovered", host.workflows))
        .body("resumed")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        client
            .get(format!("{}/recovered", host.workflows))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "resumed"
    );
}
