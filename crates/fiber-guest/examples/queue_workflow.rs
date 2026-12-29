#![cfg(target_os = "wasi")]

use std::fs;

use fiber_sdk::queue::{self, Guest, Job};

struct QueueWorkflow;

queue::export!(QueueWorkflow);

impl Guest for QueueWorkflow {
    fn run(delivery: Job) -> Result<(), ()> {
        delivery.renew().map_err(|_| ())?;
        let id = delivery.id();
        // Overwrite the same file if this job is delivered again.
        fs::write(format!("/{id}.txt"), delivery.payload()).map_err(|_| ())?;
        delivery.ack().map_err(|_| ())?;
        println!("Saved report {id}");
        Ok(())
    }
}
