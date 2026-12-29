use std::path::PathBuf;

use anyhow::Context;

/// The environment and limits for one WASI command execution.
#[derive(Debug, Clone, Default)]
pub struct ExecutionConfig {
    pub args: Vec<String>,
    pub envs: Vec<(String, String)>,

    pub file_system: FileSystemConfig,
    pub network: NetworkConfig,
    pub stdio: StdioConfig,
    pub limits: ResourceLimits,
}

#[derive(Debug, Clone, Default)]
pub struct ResourceLimits {
    /// Maximum size in bytes of each guest linear memory, not total host memory.
    pub memory_bytes: Option<usize>,
    pub fuel: Option<u64>,
    /// Approximate deadline in milliseconds of active Wasm execution.
    pub timeout: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct NetworkConfig {
    pub allow_network: bool,
}

#[derive(Debug, Clone, Default)]
pub struct StdioConfig {
    pub stdin: StdinConfig,
    pub output: Option<fiber_log::Output>,
}

#[derive(Debug, Clone, Default)]
pub enum StdinConfig {
    #[default]
    Empty,
    Inherit,
    Bytes(Vec<u8>),
}

#[derive(Debug, Clone, Default)]
pub struct FileSystemConfig {
    pub mounts: Vec<Mount>,
}

#[derive(Debug, Clone)]
pub struct Mount {
    pub host_path: PathBuf,
    pub guest_path: String,
    pub permission: MountPermission,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountPermission {
    ReadOnly,
    ReadWrite,
}

impl ExecutionConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.envs.push((key.into(), value.into()));
        self
    }

    pub fn mount(
        mut self,
        host_path: impl Into<PathBuf>,
        guest_path: impl Into<String>,
        permission: MountPermission,
    ) -> anyhow::Result<Self> {
        let host_path = host_path.into();
        let guest_path = guest_path.into();
        let metadata = std::fs::metadata(&host_path).with_context(|| {
            format!(
                "Failed to inspect mount '{}' as '{guest_path}'",
                host_path.display()
            )
        })?;
        if !metadata.is_dir() {
            anyhow::bail!(
                "Cannot mount '{}' as '{guest_path}': host path is not a directory",
                host_path.display(),
            );
        }
        self.file_system.mounts.push(Mount {
            host_path,
            guest_path,
            permission,
        });
        Ok(self)
    }

    pub fn allow_network(mut self, allow: bool) -> Self {
        self.network.allow_network = allow;
        self
    }

    pub fn stdin(mut self, stdin: StdinConfig) -> Self {
        self.stdio.stdin = stdin;
        self
    }

    /// Limit each guest linear memory's initial size and growth, in bytes.
    pub fn memory_limit(mut self, bytes: Option<usize>) -> Self {
        self.limits.memory_bytes = bytes;
        self
    }

    pub fn fuel_limit(mut self, fuel: Option<u64>) -> Self {
        self.limits.fuel = fuel;
        self
    }

    /// Set the approximate Wasm deadline in milliseconds.
    pub fn timeout(mut self, milliseconds: u64) -> Self {
        self.limits.timeout = Some(milliseconds);
        self
    }

    pub fn build(self) -> Self {
        self
    }
}
