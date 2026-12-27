use fiber_runtime::runtime::Runtime;

fn main() {
    let runtime = Runtime::new().expect("Failed to create runtime");
    let curr_dir = std::env::current_dir().expect("Failed to get current directory");

    let path = curr_dir.join("target/wasm32-wasip2/release/timeout.wasm");

    let component = runtime.compile(path).expect("Failed to compile component");

    let config = fiber_runtime::config::ExecutionConfig::new()
        .timeout(950)
        .build();

    runtime
        .execute(component, config)
        .expect("Failed to execute component");
}
