#![cfg(target_os = "wasi")]

use fiber_sdk::{
    http::{self, Method, Request, RequestError, Response, StatusCode},
    queue::{self, Error},
};

struct Producer;

http::serve!(Producer);

impl http::Handler for Producer {
    fn handle(request: Request) -> Result<Response, RequestError> {
        if !matches!(request.method(), Method::Post) {
            return Ok(http::text(StatusCode::METHOD_NOT_ALLOWED, "Use POST\n"));
        }
        let payload = request.body_bytes()?;
        let response = match queue::enqueue("reports", payload) {
            Ok(id) => http::text(StatusCode::ACCEPTED, format!("{id}\n")),
            Err(Error::NotEnabled) => http::text(StatusCode::FORBIDDEN, "Queue not enabled\n"),
            Err(Error::PayloadTooLarge) => {
                http::text(StatusCode::PAYLOAD_TOO_LARGE, "Payload too large\n")
            }
            Err(_) => http::text(StatusCode::INTERNAL_SERVER_ERROR, "Could not enqueue job\n"),
        };
        Ok(response)
    }
}
