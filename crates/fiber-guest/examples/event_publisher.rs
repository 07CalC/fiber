#![cfg(target_os = "wasi")]

use wasip2::{
    exports::http::incoming_handler::Guest,
    http::types::{IncomingRequest, Method, ResponseOutparam},
};

#[path = "../src/http_request.rs"]
mod http_request;
#[path = "../src/http_response.rs"]
mod http_response;

wit_bindgen::generate!({
    path: "../../wit/fiber-events",
    world: "event-publisher",
});

use fiber::events::events::{self, Error};

struct EventPublisher;

wasip2::http::proxy::export!(EventPublisher);

impl Guest for EventPublisher {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        if !matches!(request.method(), Method::Post) {
            return http_response::respond(out, 405, b"Use POST\n");
        }
        let Ok(payload) = http_request::read_bounded_body(&request, 64 * 1024 + 1) else {
            return http_response::respond(out, 400, b"Could not read request body\n");
        };
        match events::publish("report", &payload) {
            Ok(id) => http_response::respond(out, 202, format!("{id}\n").as_bytes()),
            Err(Error::NotEnabled) => http_response::respond(out, 403, b"Events not enabled\n"),
            Err(Error::PayloadTooLarge) => http_response::respond(out, 413, b"Payload too large\n"),
            Err(_) => http_response::respond(out, 500, b"Could not publish event\n"),
        }
    }
}
