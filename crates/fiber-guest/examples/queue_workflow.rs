#![cfg(target_os = "wasi")]

use std::fs;

use fiber_sdk::queue::{self, Guest, Job};

struct QueueWorkflow;

queue::export!(QueueWorkflow);

impl Guest for QueueWorkflow {
    fn run(delivery: Job) -> Result<(), ()> {
        delivery.renew().map_err(|_| ())?;
        // Overwrite the same file if this job is delivered again.
        fs::write(format!("/{}.txt", delivery.id()), delivery.payload()).map_err(|_| ())?;
        delivery.ack().map_err(|_| ())
    }
}
