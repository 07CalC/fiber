#![cfg(target_os = "wasi")]

use fiber_sdk::http;
use serde::Deserialize;

#[derive(Deserialize)]
struct Query {
    limit: u32,
}

#[derive(Deserialize)]
struct Message {
    message: String,
}

struct InspectRequest;

impl http::Handler for InspectRequest {
    fn handle(request: http::Request) -> Result<http::Response, http::RequestError> {
        let query: Query = request.query()?;
        let search = request.query_param("search").unwrap_or_default();
        let tags = request.query_values("tag").collect::<Vec<_>>().join(",");
        let source = request.header("X-Source").unwrap_or_default();
        let sources = request.header_values("x-source").count();
        let authority = request.authority().unwrap_or_default();
        let scheme = matches!(request.scheme(), Some(http::Scheme::Http));
        let bytes = request.body_bytes_with_limit(256)?;
        let media_type = request
            .content_type()
            .and_then(|value| value.split(';').next())
            .map(str::trim);
        let message = match media_type {
            Some("application/x-www-form-urlencoded") => request.form::<Message>()?.message,
            Some("text/plain") => request.text()?.to_owned(),
            _ => request.json::<Message>()?.message,
        };
        Ok(http::text(
            http::StatusCode::OK,
            format!(
                "{} {authority} http={scheme}\nsearch={search} tags={tags} limit={}\nsource={source} ({sources})\n{} ({} bytes)\n",
                request.path(),
                query.limit,
                message,
                bytes.len(),
            ),
        ))
    }
}

http::serve!(InspectRequest);
