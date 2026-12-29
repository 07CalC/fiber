use std::path::PathBuf;

use anyhow::Context;

/// The environment and limits for one command or workflow invocation.
///
/// By default the guest has no arguments, environment variables, mounts, or
/// host network access. It receives empty stdin and its output is discarded.
#[derive(Debug, Clone, Default)]
pub struct ExecutionConfig {
    /// Arguments passed to the guest, in order.
    pub args: Vec<String>,
    /// Explicit environment entries passed to the guest.
    pub envs: Vec<(String, String)>,

    /// Directories made available to the guest.
    pub file_system: FileSystemConfig,
    /// Access to the host network.
    pub network: NetworkConfig,
    /// Guest input and output.
    pub stdio: StdioConfig,
    /// Memory, fuel, and time limits.
    pub limits: ResourceLimits,
}

/// Optional per-invocation limits; `None` leaves the corresponding limit unset.
#[derive(Debug, Clone, Default)]
pub struct ResourceLimits {
    /// Maximum size in bytes of each guest linear memory, not total host memory.
    pub memory_bytes: Option<usize>,
    /// Wasmtime fuel budget for WebAssembly execution.
    pub fuel: Option<u64>,
    /// Deadline in milliseconds. Commands use Wasmtime epoch interrupts;
    /// asynchronous workflows use a Tokio timeout around the invocation.
    pub timeout: Option<u64>,
}

/// Host network access for WASI socket operations.
#[derive(Debug, Clone, Default)]
pub struct NetworkConfig {
    /// Allow WASI sockets to use the host network. This does not enable
    /// outgoing WASI HTTP requests on the workflow runtime.
    pub allow_network: bool,
}

/// Input and output streams for one guest invocation.
#[derive(Debug, Clone, Default)]
pub struct StdioConfig {
    /// Bytes the guest can read from standard input.
    pub stdin: StdinConfig,
    /// Capture guest stdout and stderr with this invocation's log sink.
    /// `None` discards both streams.
    pub output: Option<fiber_log::Output>,
}

/// Select the guest's standard input.
#[derive(Debug, Clone, Default)]
pub enum StdinConfig {
    /// Return end-of-file when the guest reads stdin.
    #[default]
    Empty,
    /// Read from the host process's stdin.
    Inherit,
    /// Read these bytes, then return end-of-file.
    Bytes(Vec<u8>),
}

/// Directory preopens for one guest invocation.
#[derive(Debug, Clone, Default)]
pub struct FileSystemConfig {
    /// Host directories and their guest mount paths.
    pub mounts: Vec<Mount>,
}

/// Expose one host directory at a path in the guest.
#[derive(Debug, Clone)]
pub struct Mount {
    /// Existing directory on the host.
    pub host_path: PathBuf,
    /// Path the guest uses to open the directory.
    pub guest_path: String,
    /// Access granted to the guest through this mount.
    pub permission: MountPermission,
}

/// Guest access to a preopened directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountPermission {
    /// Read files and list directories.
    ReadOnly,
    /// Read and modify files and directories.
    ReadWrite,
}

impl ExecutionConfig {
    /// Create the default execution configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Append one guest argument.
    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Append an explicit guest environment entry.
    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.envs.push((key.into(), value.into()));
        self
    }

    /// Add a directory mount after checking that the host directory exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the host path cannot be inspected or is not a
    /// directory. The runtime opens the directory again at invocation time.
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

    /// Set whether WASI sockets can use the host network.
    pub fn allow_network(mut self, allow: bool) -> Self {
        self.network.allow_network = allow;
        self
    }

    /// Choose where the guest reads standard input.
    pub fn stdin(mut self, stdin: StdinConfig) -> Self {
        self.stdio.stdin = stdin;
        self
    }

    /// Limit each guest linear memory's initial size and growth, in bytes.
    /// Pass `None` to remove this limit.
    pub fn memory_limit(mut self, bytes: Option<usize>) -> Self {
        self.limits.memory_bytes = bytes;
        self
    }

    /// Set or clear the Wasmtime fuel budget.
    pub fn fuel_limit(mut self, fuel: Option<u64>) -> Self {
        self.limits.fuel = fuel;
        self
    }

    /// Set the invocation deadline in milliseconds. See [`ResourceLimits::timeout`]
    /// for how command and workflow runtimes apply it.
    pub fn timeout(mut self, milliseconds: u64) -> Self {
        self.limits.timeout = Some(milliseconds);
        self
    }

    /// Return the configuration as built. Builder methods already return the
    /// configuration, so calling this is optional.
    pub fn build(self) -> Self {
        self
    }
}
