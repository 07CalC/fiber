use std::io::Read;

use wasip2::http::types::IncomingRequest;

pub(super) fn read_bounded_body(request: &IncomingRequest, limit: u64) -> Result<Vec<u8>, ()> {
    let body = request.consume()?;
    let stream = body.stream()?;
    let mut payload = Vec::new();
    stream
        .take(limit)
        .read_to_end(&mut payload)
        .map_err(|_| ())?;
    Ok(payload)
}
