//! Shared JSON deployment bundles for the CLI and host.

use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use fiber_manifest::Project;
use serde::{Deserialize, Deserializer, Serialize};

/// Maximum accepted JSON bundle size.
pub const MAX_BUNDLE_BYTES: usize = 64 * 1024 * 1024;

const SCHEMA_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bundle {
    schema_version: u32,
    #[serde(alias = "root_manifest")]
    manifest: String,
    workflows: Vec<WorkflowBundle>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkflowBundle {
    manifest: String,
    #[serde(alias = "component")]
    wasm: String,
    #[serde(
        default,
        deserialize_with = "deserialize_migrations",
        skip_serializing_if = "Option::is_none"
    )]
    migrations: Option<BTreeMap<String, String>>,
}

fn deserialize_migrations<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<BTreeMap<String, String>>, D::Error>
where
    D: Deserializer<'de>,
{
    BTreeMap::<String, String>::deserialize(deserializer).map(Some)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ManifestKind {
    Workflow,
    Namespace,
}

struct PreparedWorkflow {
    manifest: String,
    wasm: Vec<u8>,
    migrations: Option<Vec<(String, String)>>,
}

struct PreparedBundle {
    root_manifest: String,
    standalone: bool,
    workflows: Vec<PreparedWorkflow>,
}

/// Package a local project directory into a deployment bundle.
pub fn pack(directory: &Path) -> Result<Vec<u8>> {
    let mut project = Project::load(directory)?;
    let root_directory = directory
        .canonicalize()
        .context("Could not locate the project directory")?;
    let root_manifest_path = root_directory.join("fiber.toml");
    let manifest = read_utf8_file(&root_manifest_path, "Root manifest")?;

    for workflow in &mut project.workflows {
        workflow.path = canonical_local_path(&workflow.path, "Workflow manifest")?;
    }

    let mut workflows = Vec::with_capacity(project.workflows.len());
    for workflow in &project.workflows {
        ensure!(
            workflow.path.parent() == Some(root_directory.as_path()) || project.is_namespace,
            "Standalone workflow manifest must be the root manifest"
        );
        let manifest_directory = workflow
            .path
            .parent()
            .context("Workflow manifest is missing its directory")?;
        let workflow_manifest = read_utf8_file(&workflow.path, "Workflow manifest")?;
        let component_path = resolve_local_path(
            manifest_directory,
            &workflow.component,
            "Workflow component",
            false,
        )?;
        let wasm = fs::read(&component_path).with_context(|| {
            format!(
                "Could not read workflow component '{}'",
                component_path.display()
            )
        })?;
        let migrations = match workflow.sqlite_migrations_path() {
            Some(path) => {
                let relative = path
                    .strip_prefix(manifest_directory)
                    .with_context(|| {
                        format!(
                            "SQLite migrations path '{}' escapes the manifest directory",
                            path.display()
                        )
                    })?
                    .to_path_buf();
                let directory =
                    resolve_local_path(manifest_directory, &relative, "Migrations", true)?;
                Some(read_migrations(&directory)?)
            }
            None => None,
        };
        workflows.push(WorkflowBundle {
            manifest: workflow_manifest,
            wasm: STANDARD.encode(wasm),
            migrations,
        });
    }

    let bundle = Bundle {
        schema_version: SCHEMA_VERSION,
        manifest,
        workflows,
    };
    let payload = serde_json::to_vec(&bundle).context("Could not serialize deployment bundle")?;
    ensure!(
        payload.len() <= MAX_BUNDLE_BYTES,
        "Deployment bundle exceeds the {} byte limit",
        MAX_BUNDLE_BYTES
    );
    Ok(payload)
}

/// Validate and stage a deployment bundle into a private directory.
pub fn unpack(payload: &[u8], directory: &Path) -> Result<Project> {
    ensure!(
        payload.len() <= MAX_BUNDLE_BYTES,
        "Deployment bundle exceeds the {} byte limit",
        MAX_BUNDLE_BYTES
    );
    let bundle: Bundle =
        serde_json::from_slice(payload).context("Could not parse deployment bundle")?;
    ensure!(
        bundle.schema_version == SCHEMA_VERSION,
        "Unsupported bundle schema_version {}; expected {SCHEMA_VERSION}",
        bundle.schema_version
    );

    let prepared = prepare_bundle(bundle)?;
    let root = prepare_staging_root(directory)?;
    stage_bundle(&root, &prepared)?;
    let mut project = Project::load(&root).context("Could not load staged project")?;
    if !prepared.standalone {
        order_staged_workflows(&root, &mut project);
    }
    Ok(project)
}

fn order_staged_workflows(root: &Path, project: &mut Project) {
    let workflows = root.join("workflows");
    project.workflows.sort_by_key(|workflow| {
        workflow
            .path
            .strip_prefix(&workflows)
            .ok()
            .and_then(|path| path.components().next())
            .and_then(|component| component.as_os_str().to_str())
            .and_then(|name| name.parse::<usize>().ok())
            .unwrap_or(usize::MAX)
    });
}

fn prepare_bundle(bundle: Bundle) -> Result<PreparedBundle> {
    let root_value = parse_manifest(&bundle.manifest, "Root manifest")?;
    let root_kind = manifest_kind(&root_value)?;
    match root_kind {
        ManifestKind::Workflow => {
            ensure!(
                bundle.workflows.len() == 1,
                "A standalone workflow bundle must contain exactly one workflow entry"
            );
            let entry = bundle
                .workflows
                .into_iter()
                .next()
                .context("Missing workflow entry")?;
            let mut entry_value = parse_manifest(&entry.manifest, "Workflow manifest")?;
            ensure!(
                manifest_kind(&entry_value)? == ManifestKind::Workflow,
                "Workflow entry must contain a workflow manifest"
            );
            ensure!(
                entry_value == root_value,
                "Standalone workflow entry manifest does not match the root manifest"
            );
            let workflow = prepare_workflow(entry, &mut entry_value)?;
            Ok(PreparedBundle {
                root_manifest: workflow.manifest.clone(),
                standalone: true,
                workflows: vec![workflow],
            })
        }
        ManifestKind::Namespace => {
            ensure!(
                !bundle.workflows.is_empty(),
                "A namespace bundle must contain at least one workflow"
            );
            let mut root_value = root_value;
            let root_table = root_value
                .as_table_mut()
                .context("Root manifest must be a TOML table")?;
            if let Some(workflows) = root_table.get("workflows") {
                match workflows {
                    toml::Value::String(path) => {
                        validate_namespace_path(path)?;
                    }
                    toml::Value::Array(paths) => {
                        ensure!(
                            paths.len() == bundle.workflows.len(),
                            "Namespace lists {} workflows but the bundle contains {}",
                            paths.len(),
                            bundle.workflows.len()
                        );
                        for path in paths {
                            let path = path
                                .as_str()
                                .context("Namespace workflows must be path strings")?;
                            validate_namespace_path(path)?;
                        }
                    }
                    _ => bail!("Namespace workflows must be a directory or list of paths"),
                }
            }

            let mut workflows = Vec::with_capacity(bundle.workflows.len());
            for entry in bundle.workflows {
                let mut value = parse_manifest(&entry.manifest, "Workflow manifest")?;
                ensure!(
                    manifest_kind(&value)? == ManifestKind::Workflow,
                    "Workflow entry must contain a workflow manifest"
                );
                workflows.push(prepare_workflow(entry, &mut value)?);
            }

            let controlled = (0..workflows.len())
                .map(|index| toml::Value::String(format!("workflows/{index}")))
                .collect();
            root_table.insert("workflows".into(), toml::Value::Array(controlled));
            Ok(PreparedBundle {
                root_manifest: serialize_manifest(&root_value, "Root manifest")?,
                standalone: false,
                workflows,
            })
        }
    }
}

fn prepare_workflow(entry: WorkflowBundle, manifest: &mut toml::Value) -> Result<PreparedWorkflow> {
    let table = manifest
        .as_table()
        .context("Workflow manifest must be a TOML table")?;
    let declared_migrations = manifest_has_migrations(table)?;
    let migrations = match (declared_migrations, entry.migrations) {
        (true, Some(migrations)) => {
            let mut files = Vec::with_capacity(migrations.len());
            for (name, content) in migrations {
                validate_migration_name(&name)?;
                files.push((name, content));
            }
            Some(files)
        }
        (true, None) => {
            bail!("Workflow manifest declares SQLite migrations but the bundle has none")
        }
        (false, Some(_)) => {
            bail!("Bundle has SQLite migrations but the workflow manifest does not declare them")
        }
        (false, None) => None,
    };
    rewrite_workflow_manifest(manifest)?;
    let manifest = serialize_manifest(manifest, "Workflow manifest")?;
    let wasm = STANDARD
        .decode(&entry.wasm)
        .context("Workflow wasm is not valid base64")?;
    Ok(PreparedWorkflow {
        manifest,
        wasm,
        migrations,
    })
}

fn parse_manifest(text: &str, what: &str) -> Result<toml::Value> {
    let value: toml::Value =
        toml::from_str(text).with_context(|| format!("Invalid {what} TOML"))?;
    ensure!(
        value.is_table(),
        "{what} must be a TOML document with a root table"
    );
    Ok(value)
}

fn serialize_manifest(value: &toml::Value, what: &str) -> Result<String> {
    toml::to_string(value).with_context(|| format!("Could not serialize {what}"))
}

fn manifest_kind(value: &toml::Value) -> Result<ManifestKind> {
    let table = value.as_table().context("Manifest must be a TOML table")?;
    match table.get("kind") {
        None => Ok(ManifestKind::Workflow),
        Some(toml::Value::String(kind)) if kind == "workflow" => Ok(ManifestKind::Workflow),
        Some(toml::Value::String(kind)) if kind == "namespace" => Ok(ManifestKind::Namespace),
        Some(toml::Value::String(kind)) => bail!("Unsupported manifest kind '{kind}'"),
        Some(_) => bail!("Manifest kind must be a string"),
    }
}

fn validate_manifest_path(path: &str, what: &str) -> Result<()> {
    ensure!(!path.is_empty(), "{what} path cannot be empty");
    ensure!(
        !Path::new(path).is_absolute(),
        "{what} path '{}' must be relative to the manifest",
        path
    );
    Ok(())
}

fn validate_namespace_path(path: &str) -> Result<()> {
    validate_manifest_path(path, "Namespace workflows")?;
    let mut depth = 0usize;
    for component in Path::new(path).components() {
        match component {
            Component::CurDir => {}
            Component::Normal(_) => depth += 1,
            Component::ParentDir => {
                ensure!(
                    depth > 0,
                    "Namespace workflows path '{}' escapes the project directory",
                    path
                );
                depth -= 1;
            }
            Component::RootDir | Component::Prefix(_) => {
                bail!("Namespace workflows path '{path}' must be relative");
            }
        }
    }
    Ok(())
}

fn manifest_has_migrations(table: &toml::Table) -> Result<bool> {
    let mut found = false;
    if let Some(toml::Value::Table(sqlite)) = table.get("sqlite")
        && let Some(migrations) = sqlite.get("migrations")
    {
        ensure!(
            migrations.is_str(),
            "[sqlite].migrations must be a path string"
        );
        found = true;
    }
    if let Some(toml::Value::Table(resources)) = table.get("resources") {
        match resources.get("sqlite") {
            Some(toml::Value::Table(sqlite)) => {
                if let Some(migrations) = sqlite.get("migrations") {
                    ensure!(
                        migrations.is_str(),
                        "[resources.sqlite].migrations must be a path string"
                    );
                    found = true;
                }
            }
            Some(toml::Value::Boolean(_)) | None => {}
            Some(_) => {}
        }
    }
    Ok(found)
}

fn rewrite_workflow_manifest(manifest: &mut toml::Value) -> Result<()> {
    let table = manifest
        .as_table_mut()
        .context("Workflow manifest must be a TOML table")?;
    match table.get("component") {
        Some(toml::Value::String(component)) => {
            validate_manifest_path(component, "Workflow component")?;
        }
        Some(_) => bail!("Workflow component must be a path string"),
        None => bail!("Workflow manifest is missing component"),
    }
    table.insert(
        "component".into(),
        toml::Value::String("component.wasm".into()),
    );

    if let Some(toml::Value::Table(sqlite)) = table.get_mut("sqlite")
        && let Some(migrations) = sqlite.get("migrations")
    {
        let path = migrations
            .as_str()
            .context("[sqlite].migrations must be a path string")?;
        validate_manifest_path(path, "[sqlite].migrations")?;
        sqlite.insert(
            "migrations".into(),
            toml::Value::String("migrations".into()),
        );
    }
    if let Some(toml::Value::Table(resources)) = table.get_mut("resources")
        && let Some(toml::Value::Table(sqlite)) = resources.get_mut("sqlite")
        && let Some(migrations) = sqlite.get("migrations")
    {
        let path = migrations
            .as_str()
            .context("[resources.sqlite].migrations must be a path string")?;
        validate_manifest_path(path, "[resources.sqlite].migrations")?;
        sqlite.insert(
            "migrations".into(),
            toml::Value::String("migrations".into()),
        );
    }
    Ok(())
}

fn validate_migration_name(name: &str) -> Result<()> {
    ensure!(!name.is_empty(), "Migration filename cannot be empty");
    ensure!(
        !name.contains(['/', '\\', '\0', ':']),
        "Migration filename '{name}' contains a path separator or prefix"
    );
    ensure!(
        !Path::new(name).is_absolute(),
        "Migration filename '{name}' must be relative"
    );
    let path = Path::new(name);
    let mut components = path.components();
    ensure!(
        matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none(),
        "Migration filename '{name}' must be a single file name"
    );
    ensure!(
        path.extension().is_some_and(|extension| extension == "sql"),
        "Migration filename '{name}' must end with .sql"
    );
    Ok(())
}

fn resolve_local_path(
    base: &Path,
    relative: &Path,
    what: &str,
    directory: bool,
) -> Result<PathBuf> {
    ensure!(
        relative.is_relative() && !relative.as_os_str().is_empty(),
        "{what} path must be relative to the manifest directory"
    );
    let mut current = base.to_path_buf();
    for component in relative.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                ensure!(
                    current.pop(),
                    "{what} path '{}' escapes the filesystem",
                    relative.display()
                );
            }
            Component::Normal(name) => {
                current.push(name);
                match fs::symlink_metadata(&current) {
                    Ok(metadata) => {
                        ensure!(
                            !metadata.file_type().is_symlink(),
                            "{what} path '{}' must not contain symlinks",
                            current.display()
                        );
                    }
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(error).with_context(|| {
                            format!("Could not inspect {what} '{}'", current.display())
                        });
                    }
                }
            }
            Component::RootDir | Component::Prefix(_) => {
                bail!(
                    "{what} path '{}' must be relative to the manifest directory",
                    relative.display()
                );
            }
        }
    }
    let canonical = current
        .canonicalize()
        .with_context(|| format!("Could not resolve {what} '{}'", current.display()))?;
    let metadata = fs::metadata(&canonical)
        .with_context(|| format!("Could not inspect {what} '{}'", canonical.display()))?;
    if directory {
        ensure!(
            metadata.file_type().is_dir(),
            "{what} '{}' must be a directory",
            canonical.display()
        );
    } else {
        ensure!(
            metadata.file_type().is_file(),
            "{what} '{}' must be a regular file",
            canonical.display()
        );
    }
    Ok(canonical)
}

fn canonical_local_path(path: &Path, what: &str) -> Result<PathBuf> {
    let metadata = fs::symlink_metadata(path)
        .with_context(|| format!("Could not inspect {what} '{}'", path.display()))?;
    ensure!(
        !metadata.file_type().is_symlink(),
        "{what} '{}' must not be a symlink",
        path.display()
    );
    let canonical = path
        .canonicalize()
        .with_context(|| format!("Could not resolve {what} '{}'", path.display()))?;
    let metadata = fs::metadata(&canonical)
        .with_context(|| format!("Could not inspect {what} '{}'", canonical.display()))?;
    ensure!(
        metadata.file_type().is_file(),
        "{what} '{}' must be a regular file",
        canonical.display()
    );
    Ok(canonical)
}

fn read_local_file(path: &Path, what: &str) -> Result<Vec<u8>> {
    let canonical = canonical_local_path(path, what)?;
    fs::read(&canonical).with_context(|| format!("Could not read {what} '{}'", canonical.display()))
}

fn read_utf8_file(path: &Path, what: &str) -> Result<String> {
    let bytes = read_local_file(path, what)?;
    String::from_utf8(bytes)
        .with_context(|| format!("{what} '{}' is not valid UTF-8", path.display()))
}

fn read_migrations(path: &Path) -> Result<BTreeMap<String, String>> {
    let metadata = fs::symlink_metadata(path)
        .with_context(|| format!("Could not inspect migrations '{}'", path.display()))?;
    ensure!(
        !metadata.file_type().is_symlink(),
        "Migrations '{}' must not be a symlink",
        path.display()
    );
    ensure!(
        metadata.file_type().is_dir(),
        "Migrations '{}' must be a directory",
        path.display()
    );
    let directory = path
        .canonicalize()
        .with_context(|| format!("Could not resolve migrations '{}'", path.display()))?;
    let mut migrations = BTreeMap::new();
    for entry in fs::read_dir(&directory)
        .with_context(|| format!("Could not read migrations '{}'", directory.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)
            .with_context(|| format!("Could not inspect migration '{}'", path.display()))?;
        ensure!(
            !metadata.file_type().is_symlink(),
            "Migration '{}' must not be a symlink",
            path.display()
        );
        ensure!(
            metadata.file_type().is_file(),
            "Migration '{}' must be a regular file",
            path.display()
        );
        if path.extension().is_some_and(|extension| extension == "sql") {
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("Migration filename must be valid UTF-8"))?;
            validate_migration_name(&name)?;
            let content = fs::read_to_string(&path).with_context(|| {
                format!("Could not read migration '{}' as UTF-8", path.display())
            })?;
            migrations.insert(name, content);
        }
    }
    Ok(migrations)
}

fn prepare_staging_root(directory: &Path) -> Result<PathBuf> {
    match fs::symlink_metadata(directory) {
        Ok(metadata) => {
            ensure!(
                !metadata.file_type().is_symlink(),
                "Staging directory '{}' must not be a symlink",
                directory.display()
            );
            ensure!(
                metadata.file_type().is_dir(),
                "Staging path '{}' must be a directory",
                directory.display()
            );
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            fs::create_dir_all(directory).with_context(|| {
                format!(
                    "Could not create staging directory '{}'",
                    directory.display()
                )
            })?;
        }
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "Could not inspect staging directory '{}'",
                    directory.display()
                )
            });
        }
    }
    directory.canonicalize().with_context(|| {
        format!(
            "Could not resolve staging directory '{}'",
            directory.display()
        )
    })
}

fn stage_bundle(root: &Path, prepared: &PreparedBundle) -> Result<()> {
    write_new_file(root, root, "fiber.toml", prepared.root_manifest.as_bytes())?;
    if prepared.standalone {
        let workflow = prepared
            .workflows
            .first()
            .context("Missing prepared workflow")?;
        write_new_file(root, root, "component.wasm", &workflow.wasm)?;
        if let Some(migrations) = &workflow.migrations {
            let directory = create_safe_directory(root, root, "migrations")?;
            write_migrations(root, &directory, migrations)?;
        }
    } else {
        let workflows = create_safe_directory(root, root, "workflows")?;
        for (index, workflow) in prepared.workflows.iter().enumerate() {
            let directory = create_safe_directory(root, &workflows, &index.to_string())?;
            write_new_file(root, &directory, "fiber.toml", workflow.manifest.as_bytes())?;
            write_new_file(root, &directory, "component.wasm", &workflow.wasm)?;
            if let Some(migrations) = &workflow.migrations {
                let migrations_dir = create_safe_directory(root, &directory, "migrations")?;
                write_migrations(root, &migrations_dir, migrations)?;
            }
        }
    }
    Ok(())
}

fn write_migrations(root: &Path, directory: &Path, migrations: &[(String, String)]) -> Result<()> {
    for (name, content) in migrations {
        write_new_file(root, directory, name, content.as_bytes())?;
    }
    Ok(())
}

fn create_safe_directory(root: &Path, parent: &Path, name: &str) -> Result<PathBuf> {
    ensure!(
        !name.is_empty()
            && name != "."
            && name != ".."
            && !name.contains(['/', '\\', '\0'])
            && !Path::new(name).is_absolute(),
        "Invalid staging directory name '{name}'"
    );
    let path = parent.join(name);
    match fs::symlink_metadata(&path) {
        Ok(metadata) => {
            ensure!(
                !metadata.file_type().is_symlink(),
                "Staging path '{}' must not be a symlink",
                path.display()
            );
            ensure!(
                metadata.file_type().is_dir(),
                "Staging path '{}' must be a directory",
                path.display()
            );
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            fs::create_dir(&path).with_context(|| {
                format!("Could not create staging directory '{}'", path.display())
            })?;
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("Could not inspect staging path '{}'", path.display()));
        }
    }
    let canonical = path
        .canonicalize()
        .with_context(|| format!("Could not resolve staging directory '{}'", path.display()))?;
    ensure!(
        canonical.starts_with(root),
        "Staging directory '{}' escapes '{}'",
        path.display(),
        root.display()
    );
    Ok(canonical)
}

fn write_new_file(root: &Path, directory: &Path, name: &str, content: &[u8]) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name != "."
            && name != ".."
            && !name.contains(['/', '\\', '\0'])
            && !Path::new(name).is_absolute(),
        "Invalid staging file name '{name}'"
    );
    ensure!(
        directory.starts_with(root),
        "Staging directory '{}' escapes '{}'",
        directory.display(),
        root.display()
    );
    let path = directory.join(name);
    match fs::symlink_metadata(&path) {
        Ok(metadata) => {
            ensure!(
                !metadata.file_type().is_symlink(),
                "Staging path '{}' must not be a symlink",
                path.display()
            );
            bail!("Staging path '{}' already exists", path.display());
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("Could not inspect staging path '{}'", path.display()));
        }
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .with_context(|| format!("Could not create staged file '{}'", path.display()))?;
    file.write_all(content)
        .with_context(|| format!("Could not write staged file '{}'", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write_file(path: &Path, content: &[u8]) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, content).unwrap();
    }

    fn root_workflow_manifest(legacy: bool) -> String {
        let sqlite = if legacy {
            "[sqlite]\nmigrations = \"changes\"\n[permissions]\nsqlite = true\n"
        } else {
            "[resources]\nkv = false\nqueue = true\nevents = false\n[resources.sqlite]\nmigrations = \"sqlite-changes\"\n"
        };
        format!(
            "kind = \"workflow\"\nschema_version = 1\nid = \"hello\"\ncomponent = \"build/hello.wasm\"\n[trigger.http]\npath = \"/hello\"\n{sqlite}"
        )
    }

    fn create_standalone(root: &Path, legacy: bool) {
        write_file(
            &root.join("fiber.toml"),
            root_workflow_manifest(legacy).as_bytes(),
        );
        write_file(&root.join("build/hello.wasm"), b"wasm-bytes");
        let migrations = if legacy { "changes" } else { "sqlite-changes" };
        write_file(
            &root.join(migrations).join("0001_init.sql"),
            b"CREATE TABLE t(x)",
        );
    }

    #[test]
    fn standalone_roundtrip_rewrites_paths_and_handles_legacy_sqlite() {
        for legacy in [false, true] {
            let source = TempDir::new().unwrap();
            create_standalone(source.path(), legacy);
            let payload = pack(source.path()).unwrap();
            let json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
            assert_eq!(json["schema_version"], 1);

            let staged = TempDir::new().unwrap();
            let project = unpack(&payload, staged.path()).unwrap();
            assert_eq!(project.workflows.len(), 1);
            let workflow = &project.workflows[0];
            assert_eq!(workflow.component, PathBuf::from("component.wasm"));
            assert_eq!(
                workflow.sqlite_migrations_path(),
                Some(staged.path().canonicalize().unwrap().join("migrations"))
            );
            assert_eq!(
                fs::read(staged.path().join("component.wasm")).unwrap(),
                b"wasm-bytes"
            );
            assert_eq!(
                fs::read_to_string(staged.path().join("migrations/0001_init.sql")).unwrap(),
                "CREATE TABLE t(x)"
            );
        }
    }

    #[test]
    fn namespace_roundtrip_handles_list_and_legacy_directory() {
        for explicit in [true, false] {
            let source = TempDir::new().unwrap();
            write_file(&source.path().join("build/a.wasm"), b"a");
            write_file(&source.path().join("build/b.wasm"), b"b");
            write_file(
                &source.path().join("workflows/a/fiber.toml"),
                b"kind = \"workflow\"\nschema_version = 1\nid = \"a\"\ncomponent = \"../../build/a.wasm\"\n[trigger.http]\npath = \"/a\"\n[resources]\nkv = false\nqueue = true\n",
            );
            write_file(
                &source.path().join("workflows/b/fiber.toml"),
                b"kind = \"workflow\"\nschema_version = 1\nid = \"b\"\ncomponent = \"../../build/b.wasm\"\n[trigger.queue]\nkey = \"jobs\"\n",
            );
            let root = if explicit {
                "kind = \"namespace\"\nschema_version = 1\nid = \"ns\"\nworkflows = [\"workflows/a\", \"workflows/b\"]\n"
            } else {
                "kind = \"namespace\"\nschema_version = 1\nid = \"ns\"\nworkflows = \"workflows\"\n"
            };
            write_file(&source.path().join("fiber.toml"), root.as_bytes());

            let payload = pack(source.path()).unwrap();
            let json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
            assert_eq!(json["workflows"].as_array().unwrap().len(), 2);
            let staged = TempDir::new().unwrap();
            let project = unpack(&payload, staged.path()).unwrap();
            assert_eq!(project.workflows.len(), 2);
            assert_eq!(
                project.workflows[0].component,
                PathBuf::from("component.wasm")
            );
            assert_eq!(
                fs::read(staged.path().join("workflows/0/component.wasm")).unwrap(),
                b"a"
            );
            assert_eq!(
                fs::read(staged.path().join("workflows/1/component.wasm")).unwrap(),
                b"b"
            );
        }
    }

    #[test]
    fn unpack_rejects_unknown_fields_and_bad_migration_names() {
        let source = TempDir::new().unwrap();
        create_standalone(source.path(), false);
        let payload = pack(source.path()).unwrap();
        let mut json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        json["extra"] = serde_json::Value::Bool(true);
        assert!(
            unpack(
                &serde_json::to_vec(&json).unwrap(),
                TempDir::new().unwrap().path()
            )
            .is_err()
        );

        for name in ["../evil.sql", "/abs.sql", "a/b.sql", "a\\b.sql", ".", ".."] {
            let mut json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
            let map = json["workflows"][0]["migrations"].as_object_mut().unwrap();
            let content = map.remove("0001_init.sql").unwrap();
            map.insert(name.into(), content);
            let staged = TempDir::new().unwrap();
            assert!(
                unpack(&serde_json::to_vec(&json).unwrap(), staged.path()).is_err(),
                "{name}"
            );
            assert!(!staged.path().join("evil.sql").exists());
        }
    }

    fn create_namespace(root: &Path) {
        write_file(&root.join("build/a.wasm"), b"a");
        write_file(
            &root.join("workflows/a/fiber.toml"),
            b"kind = \"workflow\"\nschema_version = 1\nid = \"a\"\ncomponent = \"../../build/a.wasm\"\n[trigger.http]\npath = \"/a\"\n",
        );
        write_file(
            &root.join("fiber.toml"),
            b"kind = \"namespace\"\nschema_version = 1\nid = \"ns\"\nworkflows = [\"workflows/a\"]\n",
        );
    }

    #[test]
    fn unpack_rejects_symlinks_and_existing_targets_in_staging() {
        let source = TempDir::new().unwrap();
        create_namespace(source.path());
        let payload = pack(source.path()).unwrap();

        #[cfg(unix)]
        {
            let outside = TempDir::new().unwrap();
            let staged = TempDir::new().unwrap();
            std::os::unix::fs::symlink(outside.path(), staged.path().join("workflows")).unwrap();
            assert!(unpack(&payload, staged.path()).is_err());
            assert!(!outside.path().join("0/component.wasm").exists());

            let staged = TempDir::new().unwrap();
            let outside_file = outside.path().join("fiber.toml");
            fs::write(&outside_file, b"untouched").unwrap();
            std::os::unix::fs::symlink(&outside_file, staged.path().join("fiber.toml")).unwrap();
            assert!(unpack(&payload, staged.path()).is_err());
            assert_eq!(fs::read(&outside_file).unwrap(), b"untouched");
        }
    }

    #[test]
    fn unpack_rejects_manifest_and_bundle_mismatches() {
        let source = TempDir::new().unwrap();
        create_namespace(source.path());
        let payload = pack(source.path()).unwrap();

        // Namespace workflow list length mismatch.
        let mut json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        json["manifest"] =
            "kind = \"namespace\"\nschema_version = 1\nid = \"ns\"\nworkflows = []\n"
                .to_string()
                .into();
        assert!(
            unpack(
                &serde_json::to_vec(&json).unwrap(),
                TempDir::new().unwrap().path()
            )
            .is_err()
        );

        // Standalone root must have exactly one entry.
        let standalone = TempDir::new().unwrap();
        create_standalone(standalone.path(), false);
        let standalone_payload = pack(standalone.path()).unwrap();
        let mut json: serde_json::Value = serde_json::from_slice(&standalone_payload).unwrap();
        json["workflows"] = serde_json::Value::Array(vec![]);
        assert!(
            unpack(
                &serde_json::to_vec(&json).unwrap(),
                TempDir::new().unwrap().path()
            )
            .is_err()
        );

        // Standalone entry manifest must match the root manifest.
        let mut json: serde_json::Value = serde_json::from_slice(&standalone_payload).unwrap();
        json["workflows"][0]["manifest"] = json["workflows"][0]["manifest"]
            .as_str()
            .unwrap()
            .replace("id = \"hello\"", "id = \"other\"")
            .into();
        assert!(
            unpack(
                &serde_json::to_vec(&json).unwrap(),
                TempDir::new().unwrap().path()
            )
            .is_err()
        );

        // Declared migrations require a map, and undeclared migrations forbid one.
        let mut json: serde_json::Value = serde_json::from_slice(&standalone_payload).unwrap();
        json["workflows"][0]
            .as_object_mut()
            .unwrap()
            .remove("migrations");
        assert!(
            unpack(
                &serde_json::to_vec(&json).unwrap(),
                TempDir::new().unwrap().path()
            )
            .is_err()
        );

        let mut json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        json["workflows"][0]["migrations"] = serde_json::json!({ "0001_init.sql": "SELECT 1" });
        assert!(
            unpack(
                &serde_json::to_vec(&json).unwrap(),
                TempDir::new().unwrap().path()
            )
            .is_err()
        );

        // Unknown nested fields are rejected too.
        let mut json: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        json["workflows"][0]["extra"] = serde_json::Value::Bool(true);
        assert!(
            unpack(
                &serde_json::to_vec(&json).unwrap(),
                TempDir::new().unwrap().path()
            )
            .is_err()
        );
    }

    #[test]
    fn unpack_stages_empty_migration_directories() {
        let source = TempDir::new().unwrap();
        write_file(
            &source.path().join("fiber.toml"),
            b"kind = \"workflow\"\nschema_version = 1\nid = \"hello\"\ncomponent = \"hello.wasm\"\n[trigger.http]\npath = \"/hello\"\n[resources.sqlite]\nmigrations = \"migrations\"\n",
        );
        write_file(&source.path().join("hello.wasm"), b"wasm");
        fs::create_dir(source.path().join("migrations")).unwrap();
        let payload = pack(source.path()).unwrap();
        let staging = TempDir::new().unwrap();
        let project = unpack(&payload, staging.path()).unwrap();
        assert!(staging.path().join("migrations").is_dir());
        assert!(
            project.workflows[0]
                .sqlite_migrations_path()
                .unwrap()
                .is_dir()
        );
    }

    #[test]
    fn pack_rejects_symlinked_and_nonregular_inputs() {
        let source = TempDir::new().unwrap();
        create_standalone(source.path(), false);
        let outside = TempDir::new().unwrap();
        fs::write(outside.path().join("evil.sql"), "SELECT 1").unwrap();
        fs::remove_file(source.path().join("sqlite-changes/0001_init.sql")).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            outside.path().join("evil.sql"),
            source.path().join("sqlite-changes/0001_init.sql"),
        )
        .unwrap();
        assert!(pack(source.path()).is_err());

        fs::remove_file(source.path().join("sqlite-changes/0001_init.sql")).unwrap();
        fs::create_dir(source.path().join("sqlite-changes/0001_init.sql")).unwrap();
        assert!(pack(source.path()).is_err());
    }
}
