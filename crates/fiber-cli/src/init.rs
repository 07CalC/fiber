use std::{
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};

use fiber_manifest::LOCAL_NAMESPACE;

const PROJECT_FILES: &[(&str, &str)] = &[
    ("Cargo.toml", include_str!("../templates/init/Cargo.toml")),
    (
        ".cargo/config.toml",
        include_str!("../templates/init/cargo-config.toml"),
    ),
    (".gitignore", "/target/\n.fiber/\n"),
    (
        "workflows/submit-report/Cargo.toml",
        include_str!("../templates/init/workflows/submit-report/Cargo.toml"),
    ),
    (
        "workflows/submit-report/fiber.toml",
        include_str!("../templates/init/workflows/submit-report/fiber.toml"),
    ),
    (
        "workflows/submit-report/src/lib.rs",
        include_str!("../templates/init/workflows/submit-report/lib.rs"),
    ),
    (
        "workflows/report-worker/Cargo.toml",
        include_str!("../templates/init/workflows/report-worker/Cargo.toml"),
    ),
    (
        "workflows/report-worker/fiber.toml",
        include_str!("../templates/init/workflows/report-worker/fiber.toml"),
    ),
    (
        "workflows/report-worker/src/lib.rs",
        include_str!("../../fiber-guest/examples/queue_workflow.rs"),
    ),
];

// Preserve the SDK's relative paths to the shared WIT contracts. Copy the
// sources embedded in this executable so init also works outside a checkout.
const SDK_FILES: &[(&str, &str)] = &[
    (
        "vendor/crates/fiber-sdk/Cargo.toml",
        include_str!("../../fiber-sdk/Cargo.toml"),
    ),
    (
        "vendor/crates/fiber-sdk/src/lib.rs",
        include_str!("../../fiber-sdk/src/lib.rs"),
    ),
    (
        "vendor/crates/fiber-sdk/src/http.rs",
        include_str!("../../fiber-sdk/src/http.rs"),
    ),
    (
        "vendor/crates/fiber-sdk/src/http/request.rs",
        include_str!("../../fiber-sdk/src/http/request.rs"),
    ),
    (
        "vendor/wit/fiber-kv/workflow.wit",
        include_str!("../../../wit/fiber-kv/workflow.wit"),
    ),
    (
        "vendor/wit/fiber-sqlite/workflow.wit",
        include_str!("../../../wit/fiber-sqlite/workflow.wit"),
    ),
    (
        "vendor/wit/fiber-queue/workflow.wit",
        include_str!("../../../wit/fiber-queue/workflow.wit"),
    ),
    (
        "vendor/wit/fiber-events/workflow.wit",
        include_str!("../../../wit/fiber-events/workflow.wit"),
    ),
    (
        "vendor/wit/fiber-cron/workflow.wit",
        include_str!("../../../wit/fiber-cron/workflow.wit"),
    ),
];

pub(crate) fn run(directory: &Path) -> Result<()> {
    let root = std::path::absolute(directory)?;
    let id = namespace_id(&root);
    let manifest = format!(
        "kind = \"namespace\"\nschema_version = 1\nid = \"{id}\"\nworkflows = [\"workflows/submit-report\", \"workflows/report-worker\"]\n"
    );
    let workflow_root = if id == LOCAL_NAMESPACE {
        ".fiber/workflows".to_owned()
    } else {
        format!(".fiber/namespaces/{id}/workflows")
    };
    let readme = include_str!("../templates/init/README.md")
        .replace("{{namespace}}", &id)
        .replace("{{workflow_root}}", &workflow_root);

    let files: Vec<_> = [
        ("fiber.toml", manifest.as_str()),
        ("README.md", readme.as_str()),
    ]
    .into_iter()
    .chain(PROJECT_FILES.iter().copied())
    .chain(SDK_FILES.iter().copied())
    .map(|(relative, contents)| (root.join(relative), contents))
    .collect();

    for (path, _) in &files {
        check_destination(&root, path)?;
    }

    let mut created = CreatedPaths::default();
    for (path, contents) in &files {
        if let Err(error) = created.write(path, contents) {
            created.rollback();
            return Err(error);
        }
    }

    println!("Initialized Fiber namespace '{id}' in {}", root.display());
    println!("Run `cargo build --release` and then `fiber dev` from that directory.");
    Ok(())
}

fn namespace_id(directory: &Path) -> String {
    let name = directory.file_name().unwrap_or_default().to_string_lossy();
    let id: String = name
        .chars()
        .map(|character| match character {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' => character.to_ascii_lowercase(),
            _ => '-',
        })
        .collect();
    let id = id.trim_matches('-');
    if id.is_empty() {
        "fiber-project".into()
    } else {
        id.into()
    }
}

fn check_destination(root: &Path, path: &Path) -> Result<()> {
    for directory in path
        .ancestors()
        .skip(1)
        .take_while(|path| path.starts_with(root))
    {
        if let Some(metadata) = inspect(directory)? {
            ensure!(
                metadata.is_dir(),
                "'{}' must be a directory",
                directory.display()
            );
        }
    }
    if inspect(path)?.is_some() {
        bail!("Cannot initialize: '{}' already exists", path.display());
    }
    Ok(())
}

fn inspect(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("Could not inspect '{}'", path.display())),
    }
}

#[derive(Default)]
struct CreatedPaths {
    files: Vec<PathBuf>,
    directories: Vec<PathBuf>,
}

impl CreatedPaths {
    fn write(&mut self, path: &Path, contents: &str) -> Result<()> {
        self.create_directory(path.parent().context("Expected a project file path")?)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .with_context(|| format!("Could not create '{}'", path.display()))?;
        self.files.push(path.to_owned());
        file.write_all(contents.as_bytes())
            .with_context(|| format!("Could not write '{}'", path.display()))
    }

    fn create_directory(&mut self, path: &Path) -> Result<()> {
        if path.is_dir() {
            return Ok(());
        }
        if let Some(parent) = path.parent() {
            self.create_directory(parent)?;
        }
        match fs::create_dir(path) {
            Ok(()) => {
                self.directories.push(path.to_owned());
                Ok(())
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists && path.is_dir() => Ok(()),
            Err(error) => {
                Err(error).with_context(|| format!("Could not create '{}'", path.display()))
            }
        }
    }

    fn rollback(self) {
        for path in self.files.iter().rev() {
            let _ = fs::remove_file(path);
        }
        for path in self.directories.iter().rev() {
            let _ = fs::remove_dir(path);
        }
    }
}
