//! HTTP/1 transport for Fiber's buffered workflows.

use std::{
    convert::Infallible,
    fmt,
    future::Future,
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use fiber_log::Logger;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::json;
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

pub use hyper::body::Incoming as RequestBody;

/// Maximum buffered HTTP body size in bytes (1 MiB).
pub const MAX_BODY_BYTES: usize = 1024 * 1024;
const MAX_CONNECTIONS: usize = 64;
/// Hard deadline for handling an HTTP request, including buffering its body.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Available to handlers in request extensions. The transport sets it before
/// dropping a handler whose request exceeded its deadline.
#[derive(Clone, Default)]
pub struct RequestDeadline(Arc<AtomicBool>);

impl RequestDeadline {
    /// Whether the transport timed out this request before cancelling the handler.
    pub fn timed_out(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// A failure while buffering the incoming HTTP body.
#[derive(Debug)]
pub enum RequestBodyError {
    /// The request body exceeds [`MAX_BODY_BYTES`].
    TooLarge,
    /// The body could not be read to completion.
    Invalid,
}

impl fmt::Display for RequestBodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => write!(f, "Request body exceeds {MAX_BODY_BYTES} bytes"),
            Self::Invalid => f.write_str("Could not read request body"),
        }
    }
}

impl std::error::Error for RequestBodyError {}

/// Buffer the body without changing the request's method, URI, or headers.
///
/// # Errors
///
/// Returns [`RequestBodyError::TooLarge`] if the body exceeds the limit, or
/// [`RequestBodyError::Invalid`] if reading it fails.
pub async fn buffer_request(
    request: Request<RequestBody>,
) -> Result<Request<Bytes>, RequestBodyError> {
    let (parts, body) = request.into_parts();
    let body = Limited::new(body, MAX_BODY_BYTES)
        .collect()
        .await
        .map_err(|error| {
            if error.is::<LengthLimitError>() {
                RequestBodyError::TooLarge
            } else {
                RequestBodyError::Invalid
            }
        })?;
    Ok(Request::from_parts(parts, body.to_bytes()))
}

/// Serve HTTP until shutdown, with a bound on connections and request time.
///
/// Uses console logging and drains it before returning. See [`serve_with_logger`]
/// for the request and shutdown behavior.
///
/// # Errors
///
/// Returns an I/O error if the logger cannot start or drain, or if the listener
/// fails to accept a connection.
pub async fn serve<Handler, HandlerFuture>(
    listener: TcpListener,
    handler: Handler,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()>
where
    Handler: Fn(Request<RequestBody>) -> HandlerFuture + Clone + Send + 'static,
    HandlerFuture: Future<Output = Response<Bytes>> + Send + 'static,
{
    let logger = Logger::console()?;
    let result = serve_with_logger(listener, handler, shutdown, &logger).await;
    result.and(logger.flush().await)
}

/// Serve HTTP/1 with the supplied logger and a Tokio I/O and time driver.
///
/// The transport sends a 504 after five seconds and cancels the handler future.
/// Shutdown stops accepting connections and cancels outstanding handlers.
/// The caller owns the logger and can drain it after this function returns.
///
/// # Errors
///
/// Returns an I/O error if the listener fails to accept a connection.
pub async fn serve_with_logger<Handler, HandlerFuture>(
    listener: TcpListener,
    handler: Handler,
    shutdown: impl Future<Output = ()>,
    logger: &Logger,
) -> io::Result<()>
where
    Handler: Fn(Request<RequestBody>) -> HandlerFuture + Clone + Send + 'static,
    HandlerFuture: Future<Output = Response<Bytes>> + Send + 'static,
{
    serve_with_access_filter(listener, handler, shutdown, logger, |_| true).await
}

/// Serve HTTP with access summaries limited to paths accepted by the filter.
///
/// The filter runs before the handler, so it also controls summaries for
/// rejected and timed-out requests.
/// # Errors
/// Returns an I/O error if the listener fails to accept a connection.
pub async fn serve_with_access_filter<Handler, HandlerFuture>(
    listener: TcpListener,
    handler: Handler,
    shutdown: impl Future<Output = ()>,
    logger: &Logger,
    log_access: impl Fn(&str) -> bool + Clone + Send + 'static,
) -> io::Result<()>
where
    Handler: Fn(Request<RequestBody>) -> HandlerFuture + Send + Clone + 'static,
    HandlerFuture: Future<Output = Response<Bytes>> + Send + 'static,
{
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);
    let result = loop {
        tokio::select! {
            () = &mut shutdown => break Ok(()),
            Some(result) = connections.join_next() => {
                if let Err(error) = result {
                    logger.service("http_connection_task_failed", json!({"error": error.to_string()})).await;
                }
            }
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (stream, _) = match accepted {
                    Ok(connection) => connection,
                    Err(error) => break Err(error),
                };
                let handler = handler.clone();
                let logger = logger.clone();
                let log_access = log_access.clone();
                connections.spawn(async move {
                    let service = service_fn(move |mut request: Request<RequestBody>| {
                        let summary = (logger.summarizes_http() && log_access(request.uri().path())).then(|| {
                            (
                                logger.clone(),
                                request.method().to_string(),
                                request.uri().path().to_owned(),
                                Instant::now(),
                            )
                        });
                        let deadline = RequestDeadline::default();
                        request.extensions_mut().insert(deadline.clone());
                        let response = handler(request);
                        async move {
                            // Keep the future alive until the timeout flag is set.
                            let mut response = std::pin::pin!(response);
                            let response = match timeout(REQUEST_TIMEOUT, &mut response).await {
                                Ok(response) => response,
                                Err(_) => {
                                    deadline.0.store(true, Ordering::Relaxed);
                                    let mut response = Response::new(Bytes::from_static(b"Request timed out\n"));
                                    *response.status_mut() = StatusCode::GATEWAY_TIMEOUT;
                                    response
                                }
                            };
                            if let Some((logger, method, path, started)) = summary {
                                logger
                                    .http_access(method, path, response.status().as_u16(), started.elapsed())
                                    .await;
                            }
                            Ok::<_, Infallible>(response.map(Full::new))
                        }
                    });
                    // A closed or invalid connection does not stop the listener.
                    let _ = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(REQUEST_TIMEOUT)
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        }
    };
    connections.shutdown().await;
    result
}
