#![cfg(target_os = "wasi")]

use std::{env, fs::OpenOptions, io::Write};

wit_bindgen::generate!({
    path: "../../wit/fiber-cron",
    world: "workflow-cron",
});

use exports::fiber::cron::handler::{Context, Guest};

struct CronWorkflow;

export!(CronWorkflow);

impl Guest for CronWorkflow {
    fn run(trigger: Context) -> Result<(), ()> {
        let label = env::var("LABEL").map_err(|_| ())?;
        let mut ticks = OpenOptions::new()
            .create(true)
            .append(true)
            .open("/ticks.txt")
            .map_err(|_| ())?;
        writeln!(
            ticks,
            "{}/{} {} {label}",
            trigger.namespace_id, trigger.workflow_id, trigger.scheduled_at_unix_ms,
        )
        .map_err(|_| ())
    }
}
