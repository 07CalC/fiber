use fiber_runtime::runtime::Runtime;

fn main() {
    let runtime = Runtime::new().expect("Failed to create runtime");
    let curr_dir = std::env::current_dir().expect("Failed to get current directory");
    let paths = [
        "target/wasm32-wasip2/release/hello.wasm",
        "target/wasm32-wasip2/release/env.wasm",
        "target/wasm32-wasip2/release/fs.wasm",
        "target/wasm32-wasip2/release/input.wasm",
    ];

    for (i, path) in paths.iter().enumerate() {
        let component = runtime
            .compile(curr_dir.join(path))
            .expect("Failed to compile component");
        let mut config;

        if i == 0 {
            config = fiber_runtime::config::ExecutionConfig::default();
        } else if i == 1 {
            config = fiber_runtime::config::ExecutionConfig::default();
            config.args = vec!["arg1".to_string(), "arg2".to_string()];
            config.envs = vec![("KEY".to_string(), "VALUE".to_string())];
        } else if i == 2 {
            config = fiber_runtime::config::ExecutionConfig::default();
            config
                .file_system
                .mounts
                .push(fiber_runtime::config::Mount {
                    host_path: ".fiber/test_dir".to_string(),
                    guest_path: "/".to_string(),
                    permission: fiber_runtime::config::MountPermission::ReadOnly,
                });
        } else {
            config = fiber_runtime::config::ExecutionConfig::default();
            config.stdio.stdin =
                fiber_runtime::config::StdinConfig::Bytes(b"Hello, world!".to_vec());
        }

        runtime
            .execute(component, config)
            .expect("Failed to execute component");
    }
}
