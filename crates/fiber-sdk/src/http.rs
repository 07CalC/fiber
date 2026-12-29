//! HTTP workflow handlers, request extraction, and standard WASI HTTP types.

use std::io::Write;

mod request;

pub use ::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
pub use request::{Request, RequestError};
pub use wasip2::exports::http::incoming_handler::Guest;
pub use wasip2::http::{proxy::export, types::*};
pub use wasip2::io::streams::StreamError;

/// A buffered HTTP response. Use [`text`] for plain text or set headers and
/// supply bytes directly through the standard `http` response builder.
pub type Response = ::http::Response<Vec<u8>>;

/// A handler using standard Rust headers and a buffered request body.
/// Export it with [`serve!`]. Returning a `RequestError` sends a 400 or 413.
pub trait Handler {
    /// Handle one request and return its response.
    ///
    /// # Errors
    ///
    /// Propagate request decoding or body errors with `?` to have the SDK
    /// send an appropriate 400 or 413 response. Return a response with your
    /// chosen status for application errors.
    fn handle(request: Request) -> Result<Response, RequestError>;
}

/// Build a plain-text response for a [`Handler`].
pub fn text(status: StatusCode, message: impl Into<String>) -> Response {
    let mut response = Response::new(message.into().into_bytes());
    *response.status_mut() = status;
    response.headers_mut().insert(
        ::http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

/// Export a type implementing [`Handler`] as a WASI HTTP workflow.
pub use crate::__fiber_http_serve as serve;

#[doc(hidden)]
#[macro_export]
macro_rules! __fiber_http_serve {
    ($handler:ty) => {
        const _: () = {
            struct Adapter;
            impl $crate::http::Guest for Adapter {
                fn handle(
                    request: $crate::http::IncomingRequest,
                    out: $crate::http::ResponseOutparam,
                ) {
                    $crate::http::__serve::<$handler>(request, out);
                }
            }
            $crate::http::export!(Adapter);
        };
    };
}

#[doc(hidden)]
pub fn __serve<H: Handler>(request: IncomingRequest, out: ResponseOutparam) {
    let response = Request::try_from(request)
        .and_then(H::handle)
        .unwrap_or_else(|error| text(error.status(), format!("{}\n", error.message())));
    let (parts, body) = response.into_parts();
    let headers = Fields::new();
    for (name, value) in &parts.headers {
        if headers.append(name.as_str(), value.as_bytes()).is_err() {
            ResponseOutparam::set(out, Err(ErrorCode::InternalError(None)));
            return;
        }
    }
    send(out, parts.status.as_u16(), headers, &body);
}

/// Send a buffered `text/plain; charset=utf-8` response from a raw [`Guest`].
///
/// This convenience function completes the WASI response or closes its
/// stream on write failure. Use the exported WASI HTTP types directly if
/// you need to handle stream errors, set headers, or stream a body.
pub fn respond(out: ResponseOutparam, status: u16, message: &[u8]) {
    let headers = Fields::new();
    if headers
        .set("content-type", &[b"text/plain; charset=utf-8".to_vec()])
        .is_err()
    {
        ResponseOutparam::set(out, Err(ErrorCode::InternalError(None)));
        return;
    }
    send(out, status, headers, message);
}

fn send(out: ResponseOutparam, status: u16, headers: Fields, message: &[u8]) {
    let response = OutgoingResponse::new(headers);
    let body = response
        .set_status_code(status)
        .and_then(|()| response.body());
    let Ok(body) = body else {
        ResponseOutparam::set(out, Err(ErrorCode::InternalError(None)));
        return;
    };
    ResponseOutparam::set(out, Ok(response));

    let Ok(mut stream) = body.write() else {
        return;
    };
    if stream.write_all(message).is_err() {
        return;
    }
    drop(stream);
    let _ = OutgoingBody::finish(body, None);
}
