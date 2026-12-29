//! The standard WASI HTTP handler, request and response types, and a text response helper.

use std::io::Write;

pub use wasip2::exports::http::incoming_handler::Guest;
pub use wasip2::http::{proxy::export, types::*};
pub use wasip2::io::streams::StreamError;

/// Send a buffered `text/plain; charset=utf-8` response.
/// For custom headers or streaming, use the exported WASI HTTP types directly.
pub fn respond(out: ResponseOutparam, status: u16, message: &[u8]) {
    let Ok((response, body)) = make_response(status) else {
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

fn make_response(status: u16) -> Result<(OutgoingResponse, OutgoingBody), ()> {
    let headers = Fields::new();
    headers
        .set("content-type", &[b"text/plain; charset=utf-8".to_vec()])
        .map_err(|_| ())?;
    let response = OutgoingResponse::new(headers);
    response.set_status_code(status)?;
    let body = response.body()?;
    Ok((response, body))
}
