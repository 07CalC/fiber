#![cfg(target_os = "wasi")]

use std::fs;

wit_bindgen::generate!({
    path: "../../wit/fiber-queue",
    world: "workflow-queue",
});

use exports::fiber::queue::handler::Guest;
use fiber::queue::queue::Job;

struct QueueWorkflow;

export!(QueueWorkflow);

impl Guest for QueueWorkflow {
    fn run(delivery: Job) -> Result<(), ()> {
        delivery.renew().map_err(|_| ())?;
        // Overwrite the same file if this job is delivered again.
        fs::write(format!("/{}.txt", delivery.id()), delivery.payload()).map_err(|_| ())?;
        delivery.ack().map_err(|_| ())
    }
}
