#![cfg(target_os = "wasi")]

use std::io::Read;

use fiber_sdk::{
    http::{self, Guest, IncomingRequest, Method, ResponseOutparam},
    kv::{self, Error},
};

struct KvWorkflow;

http::export!(KvWorkflow);

impl Guest for KvWorkflow {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        const KEY: &str = "message";

        let result = match request.method() {
            Method::Get => kv::get(KEY).map(|value| value.map(|value| (200, value))),
            Method::Put => {
                let Ok(value) = read_body(&request) else {
                    return http::respond(out, 400, b"Could not read request body\n");
                };
                kv::set(KEY, &value).map(|()| Some((200, b"Stored\n".to_vec())))
            }
            Method::Delete => {
                kv::delete(KEY).map(|deleted| deleted.then(|| (200, b"Deleted\n".to_vec())))
            }
            _ => return http::respond(out, 405, b"Use GET, PUT, or DELETE\n"),
        };

        match result {
            Ok(Some((status, body))) => http::respond(out, status, &body),
            Ok(None) => http::respond(out, 404, b"Key not found\n"),
            Err(Error::NotEnabled) => http::respond(out, 403, b"KV not enabled\n"),
            Err(Error::ValueTooLarge) => http::respond(out, 413, b"Value too large\n"),
            Err(_) => http::respond(out, 500, b"Could not access workflow KV\n"),
        }
    }
}

fn read_body(request: &IncomingRequest) -> Result<Vec<u8>, ()> {
    let body = request.consume()?;
    let mut stream = body.stream()?;
    let mut value = Vec::new();
    stream.read_to_end(&mut value).map_err(|_| ())?;
    Ok(value)
}
