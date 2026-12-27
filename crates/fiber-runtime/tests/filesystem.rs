mod common;
#[cfg(test)]
#[test]
fn test_fs_read_only() {
    use std::io::stdout;

    use fiber_runtime::config::{ExecutionConfig, Mount};

    let dir = tempdir::TempDir::new("test_fs_read_only").unwrap();
    std::fs::write(dir.path().join("test.txt"), b"Hello, world!").unwrap();

    let mut config = ExecutionConfig::default();
    config.file_system.mounts.push(Mount {
        host_path: dir.path().to_str().unwrap().into(),
        guest_path: "/mnt".into(),
        permission: fiber_runtime::config::MountPermission::ReadOnly,
    });

    config.args = vec!["/mnt/test.txt".into()];
    config = config.stdout(fiber_runtime::config::StdoutConfig::Inherit);
    config = config.fuel_limit(Some(100_000));

    let runtime = common::runtime();

    let component = runtime.compile(common::fixature("fs_read")).unwrap();
    let _ = runtime.execute(component, config).unwrap();
}
