mod common;

use std::fs;

use fiber_runtime::{
    ExecutionStatus,
    config::{ExecutionConfig, MountPermission},
};
use tempdir::TempDir;

fn mounted(dir: &TempDir, permission: MountPermission) -> ExecutionConfig {
    ExecutionConfig::new()
        .mount(
            dir.path().to_str().unwrap().into(),
            "/mnt".into(),
            permission,
        )
        .unwrap()
}

fn run_guest(name: &str, config: ExecutionConfig) -> ExecutionStatus {
    let runtime = common::runtime();
    let component = runtime.compile(common::fixature(name)).unwrap();
    runtime.execute(component, config).unwrap().status
}

#[test]
fn read_only_mount_allows_reading_but_denies_writing() {
    let dir = TempDir::new("test_fs_read_only").unwrap();
    let file = dir.path().join("test.txt");
    let contents = "Hello, world!";
    fs::write(&file, contents).unwrap();
    let config = mounted(&dir, MountPermission::ReadOnly);

    let status = run_guest("fs_read", config.clone().arg("/mnt/test.txt").arg(contents));
    assert!(matches!(status, ExecutionStatus::Success), "{status:?}");

    let status = run_guest("fs_write", config.arg("/mnt/test.txt").arg("changed"));
    assert!(matches!(status, ExecutionStatus::Failed), "{status:?}");
    assert_eq!(fs::read_to_string(file).unwrap(), contents);
}

#[test]
fn read_write_mount_allows_writing() {
    let dir = TempDir::new("test_fs_read_write").unwrap();
    let contents = "Written by the guest";
    let config = mounted(&dir, MountPermission::ReadWrite)
        .arg("/mnt/test.txt")
        .arg(contents);

    let status = run_guest("fs_write", config);
    assert!(matches!(status, ExecutionStatus::Success), "{status:?}");
    assert_eq!(
        fs::read_to_string(dir.path().join("test.txt")).unwrap(),
        contents,
    );
}
