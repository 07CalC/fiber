#![cfg(target_os = "wasi")]

use std::{fs, path::Path, thread, time::Duration};

use fiber_sdk::queue::{self, Guest, Job};

struct QueueConcurrency;

queue::export!(QueueConcurrency);

impl Guest for QueueConcurrency {
    fn run(job: Job) -> Result<(), ()> {
        let id = job.id();
        fs::write(format!("/{id}.txt"), "started").map_err(|_| ())?;
        // The host test decides when this invocation may finish.
        let release = format!("/release-{id}");
        while !Path::new(&release).try_exists().map_err(|_| ())? {
            thread::sleep(Duration::from_millis(10));
        }
        job.ack().map_err(|_| ())
    }
}
