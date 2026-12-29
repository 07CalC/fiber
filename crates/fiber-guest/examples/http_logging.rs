#![cfg(target_os = "wasi")]

use std::io::{self, Write};

use fiber_sdk::http::{self, Guest, IncomingRequest, ResponseOutparam};

struct LoggingWorkflow;

http::export!(LoggingWorkflow);

impl Guest for LoggingWorkflow {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let target = request.path_with_query().unwrap_or_default();
        let path = target.split('?').next().unwrap_or_default();
        println!("handling {path}");
        eprintln!("diagnostic for {path}");
        match path {
            "/message" => io::stderr().write_all(b"unfinished stderr line").unwrap(),
            "/trap" => panic!("example guest trap"),
            "/timeout" => loop {
                std::hint::spin_loop();
            },
            "/noisy" => io::stdout().write_all(&vec![b'x'; 80 * 1024]).unwrap(),
            _ => {}
        }
        http::respond(out, 200, b"OK\n");
    }
}
