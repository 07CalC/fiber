#![cfg(target_os = "wasi")]

use wasip2::{
    exports::http::incoming_handler::Guest,
    http::types::{IncomingRequest, Method, ResponseOutparam},
};

#[path = "../src/http_response.rs"]
mod http_response;

wit_bindgen::generate!({
    path: "../../wit/fiber-sqlite",
    world: "workflow-sqlite",
});

use fiber::sqlite::database::{self, Error, Value};

struct SqliteWorkflow;

wasip2::http::proxy::export!(SqliteWorkflow);

impl Guest for SqliteWorkflow {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let increment = match request.method() {
            Method::Get => false,
            Method::Post => true,
            _ => return http_response::respond(out, 405, b"Use GET or POST\n"),
        };
        match hit_count(increment) {
            Ok(count) => http_response::respond(out, 200, format!("{count}\n").as_bytes()),
            Err(Error::NotEnabled) => http_response::respond(out, 403, b"SQLite not enabled\n"),
            Err(_) => http_response::respond(out, 500, b"Could not read workflow database\n"),
        }
    }
}

fn hit_count(increment: bool) -> Result<i64, Error> {
    let key = [Value::Text("requests".into())];
    if increment {
        database::execute(
            "INSERT INTO counters (name, hits) VALUES (?1, 1)
             ON CONFLICT(name) DO UPDATE SET hits = hits + 1",
            &key,
        )?;
    }
    let result = database::query(
        "SELECT coalesce((SELECT hits FROM counters WHERE name = ?1), 0)",
        &key,
    )?;
    match result.rows.first().and_then(|row| row.first()) {
        Some(Value::Integer(count)) => Ok(*count),
        _ => Err(Error::Unavailable),
    }
}
