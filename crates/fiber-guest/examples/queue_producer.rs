#![cfg(target_os = "wasi")]

use std::io::Read;

use wasip2::{
    exports::http::incoming_handler::Guest,
    http::types::{IncomingRequest, Method, ResponseOutparam},
};

#[path = "../src/http_response.rs"]
mod http_response;

wit_bindgen::generate!({
    path: "../../wit/fiber-queue",
    world: "queue-producer",
});

use fiber::queue::queue::{self, Error};

struct Producer;

wasip2::http::proxy::export!(Producer);

impl Guest for Producer {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        if !matches!(request.method(), Method::Post) {
            return http_response::respond(out, 405, b"Use POST\n");
        }
        let Ok(payload) = read_payload(&request) else {
            return http_response::respond(out, 400, b"Could not read request body\n");
        };
        match queue::enqueue("reports", &payload) {
            Ok(id) => http_response::respond(out, 202, format!("{id}\n").as_bytes()),
            Err(Error::NotEnabled) => http_response::respond(out, 403, b"Queue not enabled\n"),
            Err(Error::PayloadTooLarge) => http_response::respond(out, 413, b"Payload too large\n"),
            Err(_) => http_response::respond(out, 500, b"Could not enqueue job\n"),
        }
    }
}

fn read_payload(request: &IncomingRequest) -> Result<Vec<u8>, ()> {
    let body = request.consume()?;
    let stream = body.stream()?;
    let mut payload = Vec::new();
    stream
        .take(64 * 1024 + 1)
        .read_to_end(&mut payload)
        .map_err(|_| ())?;
    Ok(payload)
}
