use std::io::Read;

use fiber_sdk::{http, queue};

struct SubmitReport;

impl http::Guest for SubmitReport {
    fn handle(request: http::IncomingRequest, out: http::ResponseOutparam) {
        if !matches!(request.method(), http::Method::Post) {
            return http::respond(out, 405, b"Use POST\n");
        }
        let Ok(payload) = read_report(&request) else {
            return http::respond(out, 400, b"Could not read request body\n");
        };
        match queue::enqueue("reports", &payload) {
            Ok(id) => http::respond(out, 202, format!("{id}\n").as_bytes()),
            Err(queue::Error::PayloadTooLarge) => {
                http::respond(out, 413, b"Report exceeds 64 KiB\n");
            }
            Err(_) => http::respond(out, 500, b"Could not enqueue report\n"),
        }
    }
}

http::export!(SubmitReport);

fn read_report(request: &http::IncomingRequest) -> Result<Vec<u8>, ()> {
    let body = request.consume()?;
    let stream = body.stream()?;
    let mut payload = Vec::new();
    stream
        .take(64 * 1024 + 1)
        .read_to_end(&mut payload)
        .map_err(|_| ())?;
    Ok(payload)
}
