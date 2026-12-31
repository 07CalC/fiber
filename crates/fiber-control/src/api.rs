use std::sync::Arc;

use anyhow::Result;
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use fiber_deploy::bundle::MAX_BUNDLE_BYTES;
use fiberd::deployment::{self, ActivationOutcome};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::{sync::Semaphore, task::spawn_blocking};

use crate::{
    auth::{Auth, User},
    deployments::{Deployment, Deployments, SubmitError},
};

#[derive(Clone)]
struct App {
    auth: Arc<Auth>,
    deployments: Deployments,
    uploads: Arc<Semaphore>,
}

pub(crate) fn router(auth: Auth, deployments: Deployments) -> Router {
    let app = App {
        auth: Arc::new(auth),
        deployments,
        uploads: Arc::new(Semaphore::new(4)),
    };
    let uploads = Router::new()
        .route("/plan", post(plan))
        .route("/deployments", post(submit))
        .route_layer(middleware::from_fn_with_state(app.clone(), limit_uploads))
        .layer(DefaultBodyLimit::max(MAX_BUNDLE_BYTES));
    let management = Router::new()
        .merge(uploads)
        .route("/me", get(me))
        .route("/deployments/{id}", get(status))
        .route("/history", get(history))
        .route("/users", get(users).post(add_user))
        .route("/users/{id}", delete(disable_user))
        .route("/keys", get(keys).post(add_key))
        .route("/keys/{id}", delete(revoke_key))
        .route_layer(middleware::from_fn_with_state(app.clone(), authenticate));
    Router::new()
        .nest("/api/v1", management)
        .route(
            "/",
            get(|| async {
                asset(
                    "text/html; charset=utf-8",
                    include_str!("../dashboard/index.html"),
                )
            }),
        )
        .route(
            "/app.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../dashboard/app.js"),
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                asset(
                    "text/css; charset=utf-8",
                    include_str!("../dashboard/style.css"),
                )
            }),
        )
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .layer(middleware::from_fn(response_headers))
        .with_state(app)
}

fn asset(content_type: &'static str, body: &'static str) -> Response {
    ([(header::CONTENT_TYPE, content_type)], body).into_response()
}

async fn response_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
    ));
    response
}

async fn authenticate(
    State(app): State<App>,
    mut request: Request,
    next: Next,
) -> ApiResult<Response> {
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, token)| {
            scheme.eq_ignore_ascii_case("bearer") && !token.is_empty() && token.len() <= 256
        })
        .map(|(_, token)| token.to_owned())
        .ok_or_else(ApiError::unauthorized)?;
    let user = blocking(move || app.auth.authenticate(&token))
        .await?
        .ok_or_else(ApiError::unauthorized)?;
    request.extensions_mut().insert(user);
    Ok(next.run(request).await)
}

async fn limit_uploads(
    State(app): State<App>,
    request: Request,
    next: Next,
) -> ApiResult<Response> {
    let _permit = app.uploads.try_acquire().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "Too many uploads in progress".into(),
        )
    })?;
    Ok(next.run(request).await)
}

async fn me(Extension(user): Extension<User>) -> Json<User> {
    Json(user)
}

async fn plan(
    State(app): State<App>,
    Extension(user): Extension<User>,
    body: std::result::Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> ApiResult<impl IntoResponse> {
    let body = body.map_err(|error| ApiError(error.status(), error.body_text()))?;
    let deployments = app.deployments.clone();
    let (_staging, project) = input(move || deployments.unpack(&body)).await?;
    permit_namespace(&user, &project.namespace_id)?;
    let plan = app
        .deployments
        .preview(project)
        .await
        .map_err(ApiError::invalid)?;
    Ok(Json(json!({"plan": plan})))
}

async fn submit(
    State(app): State<App>,
    Extension(user): Extension<User>,
    headers: HeaderMap,
    body: std::result::Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> ApiResult<impl IntoResponse> {
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .filter(|value| {
            !value.is_empty()
                && value.len() <= 128
                && value.bytes().all(|byte| byte.is_ascii_graphic())
        })
        .ok_or_else(|| {
            ApiError::bad_request("Supply an Idempotency-Key of up to 128 visible ASCII characters")
        })?
        .to_owned();
    let body = body.map_err(|error| ApiError(error.status(), error.body_text()))?;
    let deployments = app.deployments.clone();
    let namespace = input(move || {
        deployments
            .unpack(&body)
            .map(|(_, project)| (project.namespace_id, body))
    })
    .await?;
    permit_namespace(&user, &namespace.0)?;
    let operation = spawn_blocking(move || {
        app.deployments
            .submit(&user, &key, &namespace.0, &namespace.1)
    })
    .await
    .map_err(ApiError::internal)?
    .map_err(|error| match error {
        SubmitError::Conflict => ApiError(StatusCode::CONFLICT, error.to_string()),
        SubmitError::Full => ApiError(StatusCode::SERVICE_UNAVAILABLE, error.to_string()),
        SubmitError::Database(error) => ApiError::internal(error),
    })?;
    Ok((StatusCode::ACCEPTED, Json(operation)))
}

async fn status(
    State(app): State<App>,
    Extension(user): Extension<User>,
    Path(id): Path<String>,
) -> ApiResult<Json<Deployment>> {
    let operation = blocking(move || app.deployments.get(&id))
        .await?
        .filter(|operation| permit_namespace(&user, &operation.namespace).is_ok())
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "Deployment not found".into()))?;
    Ok(Json(operation))
}

#[derive(Deserialize)]
struct HistoryQuery {
    namespace: Option<String>,
}

#[derive(Serialize)]
struct HistoryRecord {
    id: String,
    namespace: String,
    created_at: String,
    outcome: &'static str,
    error: Option<String>,
}

async fn history(
    State(app): State<App>,
    Extension(user): Extension<User>,
    Query(query): Query<HistoryQuery>,
) -> ApiResult<impl IntoResponse> {
    if let Some(namespace) = &query.namespace {
        permit_namespace(&user, namespace)?;
    }
    let scope = query.namespace.or(user.namespace);
    let releases =
        blocking(move || deployment::history(app.deployments.master(), scope.as_deref(), 20))
            .await?;
    let releases = releases
        .into_iter()
        .map(|release| {
            let (outcome, error) = match release.outcome {
                ActivationOutcome::Pending => ("pending", None),
                ActivationOutcome::Activated => ("activated", None),
                ActivationOutcome::Failed(error) => ("failed", Some(error)),
                ActivationOutcome::Unknown => ("unknown", None),
            };
            HistoryRecord {
                id: release.id,
                namespace: release.namespace_id,
                created_at: release.created_at,
                outcome,
                error,
            }
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"releases": releases})))
}

async fn users(
    State(app): State<App>,
    Extension(user): Extension<User>,
) -> ApiResult<impl IntoResponse> {
    permit_admin(&user)?;
    let users = blocking(move || app.auth.users()).await?;
    Ok(Json(json!({"users": users})))
}

#[derive(Deserialize)]
struct NewUser {
    name: String,
    role: String,
    namespace: Option<String>,
}

async fn add_user(
    State(app): State<App>,
    Extension(actor): Extension<User>,
    Json(user): Json<NewUser>,
) -> ApiResult<impl IntoResponse> {
    permit_admin(&actor)?;
    let user = input(move || {
        app.auth
            .create_user(&actor, &user.name, &user.role, user.namespace.as_deref())
    })
    .await?;
    Ok((StatusCode::CREATED, Json(user)))
}

async fn disable_user(
    State(app): State<App>,
    Extension(actor): Extension<User>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    permit_admin(&actor)?;
    input(move || app.auth.disable_user(&actor, &id)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn keys(
    State(app): State<App>,
    Extension(user): Extension<User>,
) -> ApiResult<impl IntoResponse> {
    permit_admin(&user)?;
    let keys = blocking(move || app.auth.keys()).await?;
    Ok(Json(json!({"keys": keys})))
}

#[derive(Deserialize)]
struct NewKey {
    user_id: String,
    name: String,
}

async fn add_key(
    State(app): State<App>,
    Extension(actor): Extension<User>,
    Json(key): Json<NewKey>,
) -> ApiResult<impl IntoResponse> {
    permit_admin(&actor)?;
    let key = input(move || app.auth.create_key(&actor, &key.user_id, &key.name)).await?;
    Ok((StatusCode::CREATED, Json(key)))
}

async fn revoke_key(
    State(app): State<App>,
    Extension(actor): Extension<User>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    permit_admin(&actor)?;
    input(move || app.auth.revoke_key(&actor, &id)).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn permit_admin(user: &User) -> ApiResult<()> {
    if user.role == "admin" {
        Ok(())
    } else {
        Err(ApiError(
            StatusCode::FORBIDDEN,
            "Administrator access is required".into(),
        ))
    }
}

fn permit_namespace(user: &User, namespace: &str) -> ApiResult<()> {
    if user.role == "admin" || user.namespace.as_deref() == Some(namespace) {
        Ok(())
    } else {
        Err(ApiError(
            StatusCode::FORBIDDEN,
            "This key cannot access that namespace".into(),
        ))
    }
}

async fn blocking<T: Send + 'static>(
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> ApiResult<T> {
    spawn_blocking(task)
        .await
        .map_err(ApiError::internal)?
        .map_err(ApiError::internal)
}

async fn input<T: Send + 'static>(
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> ApiResult<T> {
    spawn_blocking(task)
        .await
        .map_err(ApiError::internal)?
        .map_err(ApiError::invalid)
}

type ApiResult<T> = std::result::Result<T, ApiError>;

struct ApiError(StatusCode, String);

impl ApiError {
    fn bad_request(message: &str) -> Self {
        Self(StatusCode::BAD_REQUEST, message.into())
    }

    fn invalid(error: anyhow::Error) -> Self {
        Self(StatusCode::BAD_REQUEST, format!("{error:#}"))
    }

    fn unauthorized() -> Self {
        Self(
            StatusCode::UNAUTHORIZED,
            "A valid Fiber API key is required".into(),
        )
    }

    fn internal(error: impl std::fmt::Display) -> Self {
        eprintln!("Fiber control plane: {error}");
        Self(
            StatusCode::INTERNAL_SERVER_ERROR,
            "The control plane could not complete the request".into(),
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.0, Json(json!({"error": self.1}))).into_response();
        if self.0 == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}
