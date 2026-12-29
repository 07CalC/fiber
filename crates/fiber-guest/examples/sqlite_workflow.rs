#![cfg(target_os = "wasi")]

use fiber_sdk::{
    http::{self, Guest, IncomingRequest, Method, ResponseOutparam},
    sqlite::{self, Error, Value},
};

struct SqliteWorkflow;

http::export!(SqliteWorkflow);

impl Guest for SqliteWorkflow {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let increment = match request.method() {
            Method::Get => false,
            Method::Post => true,
            _ => return http::respond(out, 405, b"Use GET or POST\n"),
        };
        match hit_count(increment) {
            Ok(count) => http::respond(out, 200, format!("{count}\n").as_bytes()),
            Err(Error::NotEnabled) => http::respond(out, 403, b"SQLite not enabled\n"),
            Err(_) => http::respond(out, 500, b"Could not read workflow database\n"),
        }
    }
}

fn hit_count(increment: bool) -> Result<i64, Error> {
    let key = [Value::Text("requests".into())];
    if increment {
        sqlite::execute(
            "INSERT INTO counters (name, hits) VALUES (?1, 1)
             ON CONFLICT(name) DO UPDATE SET hits = hits + 1",
            &key,
        )?;
    }
    let result = sqlite::query(
        "SELECT coalesce((SELECT hits FROM counters WHERE name = ?1), 0)",
        &key,
    )?;
    match result.rows.first().and_then(|row| row.first()) {
        Some(Value::Integer(count)) => Ok(*count),
        _ => Err(Error::Unavailable),
    }
}
