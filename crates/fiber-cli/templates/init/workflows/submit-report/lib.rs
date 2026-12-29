use fiber_sdk::{http, queue};

struct SubmitReport;

impl http::Handler for SubmitReport {
    fn handle(request: http::Request) -> Result<http::Response, http::RequestError> {
        if !matches!(request.method(), http::Method::Post) {
            return Ok(http::text(
                http::StatusCode::METHOD_NOT_ALLOWED,
                "Use POST\n",
            ));
        }
        let payload = request.body_bytes_with_limit(64 * 1024)?;
        let response = match queue::enqueue("reports", payload) {
            Ok(id) => http::text(http::StatusCode::ACCEPTED, format!("{id}\n")),
            Err(_) => http::text(
                http::StatusCode::INTERNAL_SERVER_ERROR,
                "Could not enqueue report\n",
            ),
        };
        Ok(response)
    }
}

http::serve!(SubmitReport);
