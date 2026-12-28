#![cfg(target_os = "wasi")]

use std::{env, fs, io::Write};

use wasip2::{
    exports::http::incoming_handler::Guest,
    http::types::{
        ErrorCode, Fields, IncomingRequest, OutgoingBody, OutgoingResponse, ResponseOutparam,
    },
    io::streams::StreamError,
};

struct Workflow;

wasip2::http::proxy::export!(Workflow);

impl Guest for Workflow {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let (status, message) = match workflow_response(&request) {
            Ok(message) => (200, message),
            Err(()) => (500, b"Could not read workflow input\n".to_vec()),
        };

        let Ok((response, body)) = make_response(status) else {
            ResponseOutparam::set(out, Err(ErrorCode::InternalError(None)));
            return;
        };
        ResponseOutparam::set(out, Ok(response));

        let Ok(mut stream) = body.write() else {
            return;
        };
        if stream.write_all(&message).is_err() {
            return;
        }
        drop(stream);
        let _ = OutgoingBody::finish(body, None);
    }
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

fn workflow_response(request: &IncomingRequest) -> Result<Vec<u8>, ()> {
    let label = env::var("LABEL").map_err(|_| ())?;
    let message = fs::read_to_string("/message.txt").map_err(|_| ())?;
    let target = request.path_with_query().unwrap_or_default();
    let mut response = format!(
        "{label}: {}\n{:?} {target}\n",
        message.trim_end(),
        request.method()
    )
    .into_bytes();

    let body = request.consume()?;
    let stream = body.stream()?;
    loop {
        match stream.blocking_read(8192) {
            Ok(bytes) => response.extend(bytes),
            Err(StreamError::Closed) => break,
            Err(StreamError::LastOperationFailed(_)) => return Err(()),
        }
    }
    Ok(response)
}
