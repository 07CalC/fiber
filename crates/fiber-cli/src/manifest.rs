use std::{
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use http::uri::PathAndQuery;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    schema_version: u32,
    pub(crate) id: String,
    pub(crate) revision: String,
    pub(crate) component: PathBuf,
    pub(crate) trigger: Trigger,
    #[serde(default)]
    pub(crate) permissions: Permissions,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub(crate) enum Trigger {
    Http { path: String },
    Cron { expression: String },
    Queue { key: String },
    Event { name: String },
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Permissions {
    pub(crate) sqlite: bool,
    pub(crate) kv: bool,
    pub(crate) queue: bool,
    pub(crate) events: bool,
}

impl Manifest {
    pub(crate) fn load(project: &Path) -> Result<Self> {
        let path = project.join("fiber.toml");
        let content = fs::read_to_string(&path)
            .with_context(|| format!("Could not read '{}'", path.display()))?;
        let mut manifest: Self = toml::from_str(&content)
            .with_context(|| format!("Could not parse '{}'", path.display()))?;
        manifest
            .validate()
            .with_context(|| format!("Invalid manifest '{}'", path.display()))?;
        let component = project.join(&manifest.component);
        manifest.component = component.canonicalize().with_context(|| {
            format!(
                "Could not find component '{}'; build it first",
                component.display()
            )
        })?;
        ensure!(
            manifest.component.is_file(),
            "Component '{}' must be a file",
            manifest.component.display()
        );
        Ok(manifest)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.schema_version == 1,
            "Unsupported schema_version {}; expected 1",
            self.schema_version
        );
        ensure!(
            !self.id.is_empty()
                && self.id.bytes().all(|byte| byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_')),
            "Workflow id must contain only lowercase ASCII letters, digits, hyphens, and underscores"
        );
        ensure!(!self.revision.trim().is_empty(), "Revision is required");
        ensure!(
            !self.component.as_os_str().is_empty() && self.component.is_relative(),
            "Component must be a path relative to fiber.toml"
        );
        match &self.trigger {
            Trigger::Http { path } => ensure!(
                path.starts_with('/')
                    && path
                        .parse::<PathAndQuery>()
                        .is_ok_and(|uri| uri.path() == path),
                "HTTP trigger path must start with '/' and contain no query or fragment"
            ),
            Trigger::Cron { expression } => ensure!(
                !expression.trim().is_empty(),
                "Cron trigger expression is required"
            ),
            Trigger::Queue { key } => ensure!(
                (1..=128).contains(&key.len()),
                "Queue trigger key must be between 1 and 128 bytes"
            ),
            Trigger::Event { name } => ensure!(
                (1..=128).contains(&name.len()),
                "Event trigger name must be between 1 and 128 bytes"
            ),
        }
        Ok(())
    }
}
