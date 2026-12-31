//! Bundle a project locally and talk to a remote Fiber control plane.

use std::{env, fs, io::Write, net::IpAddr, path::Path, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Client, Method, Url,
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
    redirect::Policy,
};
use serde::Deserialize;
use serde_json::Value;
use tokio::time::{Instant, sleep, timeout_at};
use uuid::Uuid;

pub(crate) const USAGE: &str = "Usage: fiber deploy <command> [options]\n\
                                \n\
                                fiber deploy bundle [project] --output <file>\n\
                                fiber deploy plan [project] --server <url>\n\
                                fiber deploy apply [project] --server <url> [--wait] [--idempotency-key <key>]\n\
                                fiber deploy status <deployment-id> --server <url>\n\
                                fiber deploy history --server <url> [--namespace <id>]\n\
                                \n\
                                bundle   Package a project as raw bundle JSON without contacting a server.\n\
                                plan     Validate a bundled release and show its deployment plan.\n\
                                apply    Start a deployment and optionally wait for it to finish.\n\
                                status   Show a deployment's state, release, and error.\n\
                                history  Show recent releases and their outcomes.\n\
                                \n\
                                [project]                 Project directory, defaults to the current directory.\n\
                                --output <file>           Write the bundle JSON to this file.\n\
                                --server <url>            Control-plane base URL, or set FIBER_SERVER.\n\
                                --wait                    Wait up to 3 minutes for activation.\n\
                                --idempotency-key <key>   Reuse a deployment operation key on retries.\n\
                                --namespace <id>          Show releases for only this namespace (history).\n\
                                \n\
                                Authentication reads FIBER_API_KEY or FIBER_API_KEY_FILE.\n\
                                Plain HTTP is only accepted for loopback servers; HTTPS is required otherwise.";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const WAIT_TIMEOUT: Duration = Duration::from_secs(180);
const POLL_INTERVAL: Duration = Duration::from_secs(1);
const MAX_REDIRECTS: usize = 5;
const IDEMPOTENCY_HEADER: &str = "idempotency-key";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Bundle,
    Plan,
    Apply,
    Status,
    History,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Bundle => "bundle",
            Self::Plan => "plan",
            Self::Apply => "apply",
            Self::Status => "status",
            Self::History => "history",
        }
    }
}

struct Options<'a> {
    positional: Option<&'a str>,
    server: Option<&'a str>,
    output: Option<&'a str>,
    namespace: Option<&'a str>,
    idempotency_key: Option<&'a str>,
    wait: bool,
}

impl<'a> Options<'a> {
    fn parse(mode: Mode, arguments: &[&'a str]) -> Result<Self> {
        let mut options = Self {
            positional: None,
            server: None,
            output: None,
            namespace: None,
            idempotency_key: None,
            wait: false,
        };
        let mut arguments = arguments.iter().copied();
        while let Some(argument) = arguments.next() {
            if argument == "--wait" {
                ensure!(
                    mode == Mode::Apply,
                    "Unexpected option '--wait' for '{}'. See fiber deploy --help",
                    mode.name()
                );
                ensure!(!options.wait, "Pass --wait only once");
                options.wait = true;
                continue;
            }
            if let Some(option) = argument.strip_prefix("--") {
                let (name, inline) = match option.split_once('=') {
                    Some((name, value)) => (name, Some(value)),
                    None => (option, None),
                };
                let allowed = match name {
                    "server" => mode != Mode::Bundle,
                    "output" => mode == Mode::Bundle,
                    "namespace" => mode == Mode::History,
                    "idempotency-key" => mode == Mode::Apply,
                    _ => bail!("Unexpected option '{argument}'. See fiber deploy --help"),
                };
                ensure!(
                    allowed,
                    "Option '--{name}' is not valid for '{}'. See fiber deploy --help",
                    mode.name()
                );
                let value = match inline {
                    Some(value) => value,
                    None => {
                        let value = arguments
                            .next()
                            .with_context(|| format!("Option '--{name}' requires a value"))?;
                        ensure!(
                            !value.starts_with("--"),
                            "Option '--{name}' requires a value"
                        );
                        value
                    }
                };
                ensure!(!value.is_empty(), "Option '--{name}' requires a value");
                let slot = match name {
                    "server" => &mut options.server,
                    "output" => &mut options.output,
                    "namespace" => &mut options.namespace,
                    "idempotency-key" => &mut options.idempotency_key,
                    _ => unreachable!("validated option name"),
                };
                ensure!(slot.is_none(), "Pass '--{name}' only once");
                *slot = Some(value);
                continue;
            }
            if argument.starts_with('-') && argument != "-" {
                bail!("Unexpected option '{argument}'. See fiber deploy --help");
            }
            ensure!(!argument.is_empty(), "Arguments must not be empty");
            ensure!(
                options.positional.is_none(),
                "Unexpected argument '{argument}'. See fiber deploy --help"
            );
            options.positional = Some(argument);
        }

        match mode {
            Mode::Status => ensure!(
                options.positional.is_some(),
                "status requires a deployment ID. See fiber deploy --help"
            ),
            Mode::History => ensure!(
                options.positional.is_none(),
                "history does not take a positional argument. See fiber deploy --help"
            ),
            Mode::Bundle | Mode::Plan | Mode::Apply => {}
        }
        Ok(options)
    }

    fn project(&self) -> &Path {
        Path::new(self.positional.unwrap_or("."))
    }
}

pub(crate) async fn run(arguments: &[&str]) -> Result<()> {
    let Some((command, rest)) = arguments.split_first() else {
        bail!("{USAGE}");
    };
    if matches!(*command, "--help" | "-h" | "help") {
        println!("{USAGE}");
        return Ok(());
    }
    let mode = match *command {
        "bundle" => Mode::Bundle,
        "plan" => Mode::Plan,
        "apply" => Mode::Apply,
        "status" => Mode::Status,
        "history" => Mode::History,
        _ => bail!("{USAGE}"),
    };
    if rest
        .iter()
        .any(|argument| matches!(*argument, "--help" | "-h"))
    {
        println!("{USAGE}");
        return Ok(());
    }
    let options = Options::parse(mode, rest)?;
    match mode {
        Mode::Bundle => bundle(&options),
        Mode::Plan => plan(&options).await,
        Mode::Apply => apply(&options).await,
        Mode::Status => status(&options).await,
        Mode::History => history(&options).await,
    }
}

fn bundle(options: &Options<'_>) -> Result<()> {
    let output = options
        .output
        .context("bundle requires --output <file>. See fiber deploy --help")?;
    let bundle =
        pack_project_blocking(options.project()).context("Could not create the project bundle")?;
    let path = Path::new(output);
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .with_context(|| format!("Could not create output directory '{}'", parent.display()))?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    file.write_all(&bundle)?;
    file.persist_noclobber(path)
        .with_context(|| format!("Could not write bundle to '{}'", path.display()))?;
    println!("Wrote bundle to {}", path.display());
    Ok(())
}

async fn plan(options: &Options<'_>) -> Result<()> {
    let bundle = pack_project(options.project()).await?;
    let base = resolve_server(options)?;
    let client = connect(&base)?;
    let url = endpoint(&base, &["api", "v1", "plan"])?;
    let body = send_json(&client, Method::POST, url, Some(&bundle), &HeaderMap::new()).await?;
    let response: PlanResponse = parse_json(&body, "plan")?;
    println!("{}", response.plan);
    Ok(())
}

async fn apply(options: &Options<'_>) -> Result<()> {
    let bundle = pack_project(options.project()).await?;
    let base = resolve_server(options)?;
    let client = connect(&base)?;
    let url = endpoint(&base, &["api", "v1", "deployments"])?;
    let idempotency_key = match options.idempotency_key {
        Some(key) => {
            ensure!(!key.trim().is_empty(), "--idempotency-key requires a value");
            key.to_string()
        }
        None => Uuid::new_v4().to_string(),
    };
    let idempotency_value = HeaderValue::from_str(&idempotency_key)
        .context("Idempotency key contains characters that are not valid in an HTTP header")?;
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_static(IDEMPOTENCY_HEADER),
        idempotency_value,
    );
    let body = send_json(&client, Method::POST, url, Some(&bundle), &headers).await?;
    let deployment: Deployment = parse_json(&body, "deployment")?;
    if options.wait {
        wait_for_deployment(&client, &base, deployment).await
    } else {
        print_deployment(&deployment);
        Ok(())
    }
}

async fn status(options: &Options<'_>) -> Result<()> {
    let id = options
        .positional
        .context("status requires a deployment ID. See fiber deploy --help")?;
    let base = resolve_server(options)?;
    let client = connect(&base)?;
    let deployment = fetch_deployment(&client, &base, id).await?;
    print_deployment(&deployment);
    Ok(())
}

async fn history(options: &Options<'_>) -> Result<()> {
    let base = resolve_server(options)?;
    let client = connect(&base)?;
    let mut url = endpoint(&base, &["api", "v1", "history"])?;
    if let Some(namespace) = options.namespace {
        url.query_pairs_mut().append_pair("namespace", namespace);
    }
    let body = send_json(&client, Method::GET, url, None, &HeaderMap::new()).await?;
    let response: HistoryResponse = parse_json(&body, "history")?;
    let mut releases = response.releases;
    if let Some(namespace) = options.namespace {
        releases.retain(|release| release.namespace == namespace);
    }
    if releases.is_empty() {
        println!("No releases found.");
        return Ok(());
    }
    for release in releases {
        let created_at = format_timestamp(release.created_at.as_ref());
        let mut line = format!(
            "{created_at}  {}  {}  {}",
            release.namespace, release.id, release.outcome
        );
        if let Some(error) = release.error.as_deref().filter(|error| !error.is_empty()) {
            line.push_str(&format!("  error: {error}"));
        }
        println!("{line}");
    }
    Ok(())
}

async fn fetch_deployment(client: &Client, base: &Url, id: &str) -> Result<Deployment> {
    ensure!(!id.is_empty(), "Deployment ID must not be empty");
    let url = endpoint(base, &["api", "v1", "deployments", id])?;
    let body = send_json(client, Method::GET, url, None, &HeaderMap::new()).await?;
    parse_json(&body, "deployment")
}

async fn wait_for_deployment(
    client: &Client,
    base: &Url,
    mut deployment: Deployment,
) -> Result<()> {
    let id = deployment.id.clone();
    let deadline = Instant::now() + WAIT_TIMEOUT;
    let mut shown_state = String::new();
    loop {
        if deployment.state != shown_state {
            if shown_state.is_empty() {
                eprintln!("Deployment {id}: {}", deployment.state);
            } else {
                eprintln!("Deployment {id}: {} (was {shown_state})", deployment.state);
            }
            shown_state.clone_from(&deployment.state);
        }
        match deployment.state.as_str() {
            "active" => {
                print_deployment(&deployment);
                return Ok(());
            }
            "failed" => {
                print_deployment(&deployment);
                let detail = deployment
                    .error
                    .as_deref()
                    .filter(|error| !error.is_empty())
                    .unwrap_or("no error detail provided");
                bail!("Deployment {id} failed: {detail}");
            }
            _ => {}
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(wait_timeout_error(&id, &deployment.state));
        }
        sleep(POLL_INTERVAL.min(deadline - now)).await;
        match timeout_at(deadline, fetch_deployment(client, base, &id)).await {
            Ok(result) => deployment = result?,
            Err(_) => return Err(wait_timeout_error(&id, &deployment.state)),
        }
    }
}

fn wait_timeout_error(id: &str, state: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "Timed out after {}s waiting for deployment {id} (last state: {state}). Check `fiber deploy status {id} --server <url>`.",
        WAIT_TIMEOUT.as_secs()
    )
}

fn print_deployment(deployment: &Deployment) {
    println!("Deployment ID: {}", deployment.id);
    println!("Namespace: {}", deployment.namespace);
    println!("State: {}", deployment.state);
    println!(
        "Release ID: {}",
        deployment
            .release_id
            .as_deref()
            .filter(|release| !release.is_empty())
            .unwrap_or("-")
    );
    println!(
        "Error: {}",
        deployment
            .error
            .as_deref()
            .filter(|error| !error.is_empty())
            .unwrap_or("-")
    );
}

fn format_timestamp(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(value) if !value.is_null() => value.to_string(),
        _ => "-".to_string(),
    }
}

async fn pack_project(project: &Path) -> Result<Vec<u8>> {
    let display = project.display().to_string();
    let project = project.to_path_buf();
    tokio::task::spawn_blocking(move || fiber_deploy::bundle::pack(&project))
        .await
        .context("Bundle task failed")?
        .with_context(|| format!("Could not bundle project '{display}'"))
}

fn pack_project_blocking(project: &Path) -> Result<Vec<u8>> {
    fiber_deploy::bundle::pack(project)
        .with_context(|| format!("Could not bundle project '{}'", project.display()))
}

fn resolve_server(options: &Options<'_>) -> Result<Url> {
    let raw = match options.server {
        Some(server) => server.to_string(),
        None => env_value("FIBER_SERVER")?
            .context("Missing server URL: pass --server <url> or set FIBER_SERVER")?,
    };
    parse_server_url(&raw)
}

fn parse_server_url(raw: &str) -> Result<Url> {
    let raw = raw.trim();
    ensure!(!raw.is_empty(), "Server URL must not be empty");
    let url = Url::parse(raw).context("Invalid server URL")?;
    if let Some((_, authority_and_path)) = url.as_str().split_once("://") {
        let authority = authority_and_path.split('/').next().unwrap_or("");
        ensure!(
            !authority.contains('@'),
            "Server URL must not contain embedded credentials"
        );
    }
    ensure!(
        url.username().is_empty() && url.password().is_none(),
        "Server URL must not contain embedded credentials"
    );
    ensure!(
        url.fragment().is_none(),
        "Server URL must not contain a fragment"
    );
    ensure!(
        url.query().is_none(),
        "Server URL must not contain a query string"
    );
    ensure!(url.host_str().is_some(), "Server URL must include a host");
    match url.scheme() {
        "https" => {}
        "http" => ensure!(
            is_loopback(&url),
            "Plain HTTP is only allowed for loopback server URLs; use HTTPS for remote servers"
        ),
        scheme => bail!("Unsupported server URL scheme '{scheme}'; use HTTPS or loopback HTTP"),
    }
    Ok(url)
}

fn is_loopback(url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    host.parse::<IpAddr>()
        .is_ok_and(|address| address.is_loopback())
}

fn endpoint(base: &Url, segments: &[&str]) -> Result<Url> {
    let mut url = base.clone();
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("Server URL must use an HTTP or HTTPS origin"))?;
        path.pop_if_empty();
        for segment in segments {
            path.push(segment);
        }
    }
    Ok(url)
}

fn connect(base: &Url) -> Result<Client> {
    let headers = auth_headers()?;
    let origin = Origin::of(base).context("Server URL must include a valid origin")?;
    let policy = Policy::custom(move |attempt| {
        if attempt.previous().len() >= MAX_REDIRECTS {
            return attempt.error("too many redirects");
        }
        match Origin::of(attempt.url()) {
            Some(next) if next == origin => attempt.follow(),
            _ => attempt.error("refusing cross-origin redirect"),
        }
    });
    Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .connect_timeout(REQUEST_TIMEOUT)
        .redirect(policy)
        .default_headers(headers)
        .build()
        .context("Could not initialize the HTTP client")
}

fn auth_headers() -> Result<HeaderMap> {
    let key = api_key()?;
    ensure!(
        !key.chars().any(|character| character.is_control()),
        "API key contains characters that are not valid in an HTTP header"
    );
    let mut bearer = HeaderValue::from_str(&format!("Bearer {key}"))
        .context("API key contains characters that are not valid in an HTTP header")?;
    bearer.set_sensitive(true);
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, bearer);
    Ok(headers)
}

fn api_key() -> Result<String> {
    if let Some(key) = env_value("FIBER_API_KEY")? {
        return Ok(key);
    }
    if let Some(path) = env_value("FIBER_API_KEY_FILE")? {
        let contents = fs::read_to_string(&path)
            .with_context(|| format!("Could not read API key file '{path}'"))?;
        let key = contents.trim();
        ensure!(!key.is_empty(), "API key file '{path}' is empty");
        return Ok(key.to_string());
    }
    bail!("Missing API key: set FIBER_API_KEY or FIBER_API_KEY_FILE")
}

fn env_value(name: &str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(value) => {
            let value = value.trim();
            if value.is_empty() {
                Ok(None)
            } else {
                Ok(Some(value.to_string()))
            }
        }
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => bail!("{name} is not valid UTF-8"),
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Origin {
    scheme: String,
    host: String,
    port: Option<u16>,
}

impl Origin {
    fn of(url: &Url) -> Option<Self> {
        Some(Self {
            scheme: url.scheme().to_string(),
            host: url.host_str()?.to_string(),
            port: url.port_or_known_default(),
        })
    }
}

async fn send_json(
    client: &Client,
    method: Method,
    url: Url,
    body: Option<&[u8]>,
    headers: &HeaderMap,
) -> Result<Vec<u8>> {
    let mut request = client.request(method, url).headers(headers.clone());
    if let Some(body) = body {
        request = request
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_vec());
    }
    let response = request
        .send()
        .await
        .context("Could not send request to the Fiber server")?;
    let status = response.status();
    let bytes = response
        .bytes()
        .await
        .context("Could not read the Fiber server response")?;
    if !status.is_success() {
        let detail = serde_json::from_slice::<ApiError>(&bytes)
            .ok()
            .map(|error| error.error)
            .filter(|error| !error.is_empty())
            .unwrap_or_else(|| {
                status
                    .canonical_reason()
                    .unwrap_or("request failed")
                    .to_string()
            });
        bail!("Fiber server returned HTTP {}: {detail}", status.as_u16());
    }
    Ok(bytes.to_vec())
}

fn parse_json<T: for<'de> Deserialize<'de>>(bytes: &[u8], what: &str) -> Result<T> {
    serde_json::from_slice(bytes).with_context(|| format!("Invalid {what} response from server"))
}

#[derive(Deserialize)]
struct ApiError {
    error: String,
}

#[derive(Deserialize)]
struct PlanResponse {
    plan: String,
}

#[derive(Deserialize)]
struct Deployment {
    id: String,
    namespace: String,
    state: String,
    #[serde(default)]
    release_id: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Deserialize)]
struct HistoryResponse {
    releases: Vec<ReleaseRecord>,
}

#[derive(Deserialize)]
struct ReleaseRecord {
    id: String,
    namespace: String,
    #[serde(default)]
    created_at: Option<Value>,
    outcome: String,
    #[serde(default)]
    error: Option<String>,
}
