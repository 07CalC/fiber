#![cfg(target_os = "wasi")]

use std::fs;

use fiber_sdk::events::{self, Event, Guest};

struct EventWorkflow;

events::export!(EventWorkflow);

impl Guest for EventWorkflow {
    fn run(event: Event) -> Result<(), ()> {
        fs::create_dir_all("/reports").map_err(|_| ())?;
        fs::write(format!("/reports/{}.txt", event.id()), event.payload()).map_err(|_| ())
    }
}
