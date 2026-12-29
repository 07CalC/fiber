#![cfg(target_os = "wasi")]

use std::io::{self, Write};

use wasip2::{
    exports::http::incoming_handler::Guest,
    http::types::{IncomingRequest, ResponseOutparam},
};

#[path = "../src/http_response.rs"]
mod http_response;

struct LoggingWorkflow;

wasip2::http::proxy::export!(LoggingWorkflow);

impl Guest for LoggingWorkflow {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let target = request.path_with_query().unwrap_or_default();
        let path = target.split('?').next().unwrap_or_default();
        println!("handling {path}");
        eprintln!("diagnostic for {path}");
        match path {
            "/trap" => panic!("example guest trap"),
            "/timeout" => loop {
                std::hint::spin_loop();
            },
            "/noisy" => io::stdout().write_all(&vec![b'x'; 80 * 1024]).unwrap(),
            _ => {}
        }
        http_response::respond(out, 200, b"OK\n");
    }
}
