#![cfg(target_os = "wasi")]

use fiber_sdk::{
    events::{self, Error},
    http::{self, Method, Request, RequestError, Response, StatusCode},
};

struct EventPublisher;

http::serve!(EventPublisher);

impl http::Handler for EventPublisher {
    fn handle(request: Request) -> Result<Response, RequestError> {
        if !matches!(request.method(), Method::Post) {
            return Ok(http::text(StatusCode::METHOD_NOT_ALLOWED, "Use POST\n"));
        }
        let payload = request.body_bytes()?;
        let response = match events::publish("report", payload) {
            Ok(id) => http::text(StatusCode::ACCEPTED, format!("{id}\n")),
            Err(Error::NotEnabled) => http::text(StatusCode::FORBIDDEN, "Events not enabled\n"),
            Err(Error::PayloadTooLarge) => {
                http::text(StatusCode::PAYLOAD_TOO_LARGE, "Payload too large\n")
            }
            Err(_) => http::text(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not publish event\n",
            ),
        };
        Ok(response)
    }
}
