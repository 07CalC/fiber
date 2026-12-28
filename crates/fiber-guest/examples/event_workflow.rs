#![cfg(target_os = "wasi")]

use std::fs;

wit_bindgen::generate!({
    path: "../../wit/fiber-events",
    world: "workflow-event",
});

use exports::fiber::events::handler::Guest;
use fiber::events::events::Event;

struct EventWorkflow;

export!(EventWorkflow);

impl Guest for EventWorkflow {
    fn run(event: Event) -> Result<(), ()> {
        fs::create_dir_all("/reports").map_err(|_| ())?;
        fs::write(format!("/reports/{}.txt", event.id()), event.payload()).map_err(|_| ())
    }
}
