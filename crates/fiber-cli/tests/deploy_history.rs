use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use rusqlite::Connection;
use tempdir::TempDir;

fn apply_migrations(connection: &Connection, latest: u32) {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("../fiberd/migrations");
    let mut files: Vec<_> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let version: u32 = path
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .get(..4)
                .unwrap()
                .parse()
                .unwrap();
            (version, path)
        })
        .collect();
    files.sort_unstable_by_key(|(version, _)| *version);
    for (version, path) in files {
        if version > latest {
            break;
        }
        connection
            .execute_batch(&fs::read_to_string(path).unwrap())
            .unwrap();
    }
}

fn history(master: &Path, options: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_fiber"))
        .args(["deploy", "history", "--database"])
        .arg(master)
        .args(options)
        .output()
        .unwrap()
}

fn assert_before(output: &str, earlier: &str, later: &str) {
    let earlier = output.find(earlier).unwrap();
    let later = output.find(later).unwrap();
    assert!(
        earlier < later,
        "expected {earlier:?} before {later:?} in:\n{output}"
    );
}

fn write_master(directory: &Path, latest: u32) -> (PathBuf, Connection) {
    let master = directory.join("master.sqlite");
    let connection = Connection::open(&master).unwrap();
    apply_migrations(&connection, latest);
    (master, connection)
}

#[test]
fn history_shows_newest_releases_and_filters_by_namespace() {
    let temp = TempDir::new("fiber_history_cli").unwrap();
    let (master, connection) = write_master(temp.path(), 13);
    connection
        .execute_batch(
            "INSERT INTO deployment_releases
                 (id, namespace_id, registry_path, created_at, activation_outcome, activation_error)
             VALUES
                 ('r1', 'alpha', '/r/r1.sqlite', '2026-01-01 00:00:01', 'activated', NULL),
                 ('r2', 'beta', '/r/r2.sqlite', '2026-01-01 00:00:02', 'failed', 'component trap'),
                 ('r3', 'alpha', '/r/r3.sqlite', '2026-01-01 00:00:03', 'pending', NULL),
                 ('r4', 'alpha', '/r/r4.sqlite', '2026-01-01 00:00:04', NULL, NULL);",
        )
        .unwrap();
    drop(connection);

    let output = history(&master, &[]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Release ID  Namespace  Published  Outcome"));
    assert!(stdout.contains("r1  alpha  2026-01-01 00:00:01  activated"));
    assert!(stdout.contains("r2  beta  2026-01-01 00:00:02  failed: component trap"));
    assert!(stdout.contains("r3  alpha  2026-01-01 00:00:03  pending"));
    assert!(stdout.contains("r4  alpha  2026-01-01 00:00:04  unknown"));
    assert_before(&stdout, "r4  alpha", "r3  alpha");
    assert_before(&stdout, "r3  alpha", "r2  beta");
    assert_before(&stdout, "r2  beta", "r1  alpha");

    let output = history(&master, &["--namespace=alpha"]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("r4  alpha"));
    assert!(stdout.contains("r3  alpha"));
    assert!(stdout.contains("r1  alpha"));
    assert!(!stdout.contains("r2"));
    assert!(!stdout.contains("beta"));
    assert_before(&stdout, "r4  alpha", "r3  alpha");
    assert_before(&stdout, "r3  alpha", "r1  alpha");

    let output = history(&master, &["--namespace", "beta"]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("r2  beta"));
    assert!(!stdout.contains("alpha"));

    let output = history(&master, &["--namespace", "missing"]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("No releases recorded for namespace 'missing'."));
}

#[test]
fn history_is_bounded_to_the_latest_twenty_releases() {
    let temp = TempDir::new("fiber_history_bound").unwrap();
    let (master, connection) = write_master(temp.path(), 13);
    for index in 0..25 {
        connection
            .execute(
                "INSERT INTO deployment_releases
                     (id, namespace_id, registry_path, created_at, activation_outcome)
                 VALUES (?1, 'alpha', ?2, '2026-02-01 00:00:00', 'activated')",
                rusqlite::params![format!("release-{index:02}"), format!("/r/{index}.sqlite")],
            )
            .unwrap();
    }
    drop(connection);

    let output = history(&master, &[]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        stdout
            .lines()
            .filter(|line| line.starts_with("release-"))
            .count(),
        20
    );
    assert!(stdout.contains("release-24  alpha"));
    assert!(stdout.contains("release-05  alpha"));
    assert!(!stdout.contains("release-04  alpha"));
    assert!(!stdout.contains("release-00  alpha"));
    assert_before(&stdout, "release-24  alpha", "release-23  alpha");
    assert_before(&stdout, "release-06  alpha", "release-05  alpha");
    assert_before(&stdout, "release-24  alpha", "release-05  alpha");
    assert_before(
        &stdout,
        "release-05  alpha",
        "Showing the latest 20 releases",
    );
    assert!(stdout.contains("Showing the latest 20 releases"));
}

#[test]
fn history_reads_pre_managed_and_v12_registries_without_migrating() {
    let temp = TempDir::new("fiber_history_legacy").unwrap();

    let legacy_directory = temp.path().join("legacy");
    fs::create_dir(&legacy_directory).unwrap();
    let (legacy, connection) = write_master(&legacy_directory, 11);
    connection
        .execute(
            "INSERT INTO namespaces (id, name) VALUES ('alpha', 'Alpha')",
            [],
        )
        .unwrap();
    drop(connection);
    let bytes = fs::read(&legacy).unwrap();
    let output = history(&legacy, &[]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("No deployment releases recorded"));
    assert!(stdout.contains("fiber deploy apply"));
    assert_eq!(fs::read(&legacy).unwrap(), bytes);
    let connection = Connection::open(&legacy).unwrap();
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 11);
    drop(connection);

    let v12_directory = temp.path().join("v12");
    fs::create_dir(&v12_directory).unwrap();
    let (v12, connection) = write_master(&v12_directory, 12);
    connection
        .execute_batch(
            "INSERT INTO deployment_releases (id, namespace_id, registry_path, created_at)
             VALUES
                 ('old', 'alpha', '/r/old.sqlite', '2026-01-01 00:00:01'),
                 ('serving', 'beta', '/r/serving.sqlite', '2026-01-01 00:00:02'),
                 ('failed', 'alpha', '/r/failed.sqlite', '2026-01-01 00:00:03');
             UPDATE deployment_status
             SET desired_id = 'failed', serving_id = 'serving',
                 activation_error = 'migration failed';",
        )
        .unwrap();
    drop(connection);
    let bytes = fs::read(&v12).unwrap();

    let output = history(&v12, &[]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("failed  alpha  2026-01-01 00:00:03  failed: migration failed"));
    assert!(stdout.contains("serving  beta  2026-01-01 00:00:02  activated"));
    assert!(stdout.contains("old  alpha  2026-01-01 00:00:01  unknown"));
    assert_before(&stdout, "failed  alpha", "serving  beta");
    assert_before(&stdout, "serving  beta", "old  alpha");

    let output = history(&v12, &["--namespace", "alpha"]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("failed  alpha"));
    assert!(stdout.contains("old  alpha"));
    assert!(!stdout.contains("serving"));
    assert_eq!(fs::read(&v12).unwrap(), bytes);
    let connection = Connection::open(&v12).unwrap();
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 12);
    let outcomes: i64 = connection
        .query_row(
            "SELECT count(*) FROM pragma_table_info('deployment_releases')
             WHERE name IN ('activation_outcome', 'activation_error')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(outcomes, 0);
}

#[test]
fn history_reports_missing_registry_without_creating_it() {
    let temp = TempDir::new("fiber_history_missing").unwrap();
    let master = temp.path().join("missing.sqlite");
    let output = history(&master, &[]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("No registry at"));
    assert!(stdout.contains("fiber deploy apply"));
    assert!(!master.exists());
}
