use std::process::ExitCode;

use fiber_runtime::{ExecutionStatus, runtime::Runtime};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::new().expect("Failed to create runtime");
    let curr_dir = std::env::current_dir().expect("Failed to get current directory");

    let path = curr_dir.join("target/wasm32-wasip2/release/trap.wasm");
    let component = runtime.compile(path).expect("Failed to compile component");

    let config = fiber_runtime::config::ExecutionConfig::default();

    let res = runtime
        .execute(component, config)
        .expect("Failed to execute component");
    println!("{:?}", res);
    Ok(())
}
