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

#[test]
fn mount_rejects_a_regular_file() {
    let dir = TempDir::new("test_fs_mount_file").unwrap();
    let file = dir.path().join("test.txt");
    fs::write(&file, "not a directory").unwrap();
    let host_path = file.to_str().unwrap();

    let error = ExecutionConfig::new()
        .mount(host_path.into(), "/mnt".into(), MountPermission::ReadOnly)
        .unwrap_err()
        .to_string();
    assert!(error.contains(host_path), "{error}");
    assert!(error.contains("/mnt"), "{error}");
    assert!(error.contains("not a directory"), "{error}");
}

#[test]
fn execute_reports_a_directory_removed_after_mount_configuration() {
    let dir = TempDir::new("test_fs_missing_mount").unwrap();
    let mount_dir = dir.path().join("mount");
    fs::create_dir(&mount_dir).unwrap();
    let host_path = mount_dir.to_str().unwrap();
    let config = ExecutionConfig::new()
        .mount(host_path.into(), "/mnt".into(), MountPermission::ReadOnly)
        .unwrap();
    fs::remove_dir(&mount_dir).unwrap();

    let runtime = common::runtime();
    let component = runtime.compile(common::fixature("fs_read")).unwrap();
    let error = runtime.execute(component, config).unwrap_err().to_string();
    assert!(error.contains(host_path), "{error}");
    assert!(error.contains("/mnt"), "{error}");
}
