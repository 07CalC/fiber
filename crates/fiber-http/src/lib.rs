//! HTTP/1 transport for Fiber's buffered HTTP prototype.

use std::{convert::Infallible, future::Future, io, time::Duration};

use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

pub use hyper::body::Incoming as RequestBody;

pub const MAX_BODY_BYTES: usize = 1024 * 1024;
const MAX_CONNECTIONS: usize = 64;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub enum RequestBodyError {
    TooLarge,
    Invalid,
}

/// Buffer the body without changing the request's method, URI, or headers.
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
pub async fn serve<Handler, HandlerFuture>(
    listener: TcpListener,
    handler: Handler,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()>
where
    Handler: Fn(Request<RequestBody>) -> HandlerFuture + Clone + Send + 'static,
    HandlerFuture: Future<Output = Response<Bytes>> + Send + 'static,
{
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            Some(result) = connections.join_next() => {
                if let Err(error) = result {
                    eprintln!("HTTP connection task failed: {error}");
                }
            }
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (stream, _) = accepted?;
                let handler = handler.clone();
                connections.spawn(async move {
                    let service = service_fn(move |request| {
                        let response = handler(request);
                        async move {
                            let response = match timeout(REQUEST_TIMEOUT, response).await {
                                Ok(response) => response,
                                Err(_) => {
                                    let mut response = Response::new(Bytes::from_static(b"Request timed out\n"));
                                    *response.status_mut() = StatusCode::GATEWAY_TIMEOUT;
                                    response
                                }
                            };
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
    }
    connections.shutdown().await;
    Ok(())
}
