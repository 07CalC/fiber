#![cfg(target_os = "wasi")]

use std::{env, fs};

use wasip2::{
    exports::http::incoming_handler::Guest,
    http::types::{IncomingRequest, ResponseOutparam},
    io::streams::StreamError,
};

mod http_response;

struct Workflow;

wasip2::http::proxy::export!(Workflow);

impl Guest for Workflow {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let (status, message) = match workflow_response(&request) {
            Ok(message) => (200, message),
            Err(()) => (500, b"Could not read workflow input\n".to_vec()),
        };

        http_response::respond(out, status, &message);
    }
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
