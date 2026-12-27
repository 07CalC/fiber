use fiber_runtime::runtime::Runtime;
fn main() {
    let runtime = Runtime::new();
    let path = std::env::args()
        .nth(1)
        .expect("Please provide a path to the WASM file");
    let module = runtime
        .component_from_file(path)
        .expect("Failed to create WASM module");
    runtime
        .execute_wasm(&module)
        .expect("Failed to execute WASM");
}
