#![cfg(target_os = "wasi")]

use fiber_sdk::{
    events::{self, Error},
    http::{self, Guest, IncomingRequest, Method, ResponseOutparam},
};

#[path = "../src/http_request.rs"]
mod http_request;
struct EventPublisher;

http::export!(EventPublisher);

impl Guest for EventPublisher {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        if !matches!(request.method(), Method::Post) {
            return http::respond(out, 405, b"Use POST\n");
        }
        let Ok(payload) = http_request::read_bounded_body(&request, 64 * 1024 + 1) else {
            return http::respond(out, 400, b"Could not read request body\n");
        };
        match events::publish("report", &payload) {
            Ok(id) => http::respond(out, 202, format!("{id}\n").as_bytes()),
            Err(Error::NotEnabled) => http::respond(out, 403, b"Events not enabled\n"),
            Err(Error::PayloadTooLarge) => http::respond(out, 413, b"Payload too large\n"),
            Err(_) => http::respond(out, 500, b"Could not publish event\n"),
        }
    }
}
