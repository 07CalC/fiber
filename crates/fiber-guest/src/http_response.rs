use std::io::Write;

use wasip2::http::types::{ErrorCode, Fields, OutgoingBody, OutgoingResponse, ResponseOutparam};

pub(super) fn respond(out: ResponseOutparam, status: u16, message: &[u8]) {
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
