use fiber_runtime::{ExecutionConfig, Runtime};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::new()?;
    let component = runtime.compile("target/wasm32-wasip2/release/trap.wasm")?;
    let result = runtime.execute(&component, ExecutionConfig::default())?;
    println!("{result:?}");
    Ok(())
}
