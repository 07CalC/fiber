use std::collections::HashMap;

use wasmtime_wasi::p2::pipe::MemoryInputPipe;

/// Each execution of a WASM component will gets its own ExecutionConfig, depending on the
/// configuration of the component. This allows fine grained control over the execution environment
/// of each component
#[derive(Debug, Clone)]
pub struct ExecutionConfig {
    pub args: Vec<String>,
    pub envs: Vec<(String, String)>,

    pub file_system: FileSystemConfig,
    pub network: NetworkConfig,
    pub stdio: StdioConfig,
    pub limits: ResourceLimits,
}

#[derive(Debug, Clone)]
pub struct ResourceLimits {
    pub memory_bytes: Option<usize>,
    pub fuel: Option<u64>,
    pub timeout: Option<std::time::Duration>,
}

///TODO: currently we only support allowing or disallowing network access, but in the future we
///can add more fine grained control over network access
#[derive(Debug, Clone)]
pub struct NetworkConfig {
    pub allow_network: bool,
}

#[derive(Debug, Clone)]
pub struct StdioConfig {
    pub stdin: StdinConfig,
    pub stdout: StdoutConfig,
    pub stderr: StdoutConfig,
}

#[derive(Debug, Clone)]
pub enum StdinConfig {
    Empty,
    Inherit,
    Bytes(Vec<u8>),
}

#[derive(Debug, Clone)]
pub enum StdoutConfig {
    Discard,
    Inherit,
    Capture { capacity: Option<usize> },
}

#[derive(Debug, Clone)]
pub struct FileSystemConfig {
    pub mounts: Vec<Mount>,
}

#[derive(Debug, Clone)]
pub struct Mount {
    pub host_path: String,
    pub guest_path: String,
    pub permission: MountPermission,
}

#[derive(Debug, Clone)]
pub enum MountPermission {
    ReadOnly,
    ReadWrite,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            args: vec![],
            envs: vec![],
            file_system: FileSystemConfig { mounts: vec![] },
            network: NetworkConfig {
                allow_network: false,
            },
            stdio: StdioConfig {
                stdin: StdinConfig::Empty,
                stdout: StdoutConfig::Inherit,
                stderr: StdoutConfig::Inherit,
            },
            limits: ResourceLimits {
                memory_bytes: None,
                fuel: None,
                timeout: None,
            },
        }
    }
}

impl ExecutionConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn arg(mut self, arg: impl AsRef<str>) -> Self {
        self.args.push(arg.as_ref().to_string());
        self
    }

    pub fn env(mut self, key: impl AsRef<str>, value: impl AsRef<str>) -> Self {
        self.envs
            .push((key.as_ref().to_string(), value.as_ref().to_string()));
        self
    }

    pub fn mount(
        mut self,
        host_path: String,
        guest_path: String,
        permission: MountPermission,
    ) -> anyhow::Result<Self> {
        let host_path_exists = std::path::Path::new(&host_path).exists();
        if !host_path_exists {
            return Err(anyhow::anyhow!("Host path '{}' does not exist", host_path));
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

    pub fn stdout(mut self, stdout: StdoutConfig) -> Self {
        self.stdio.stdout = stdout;
        self
    }

    pub fn stderr(mut self, stderr: StdoutConfig) -> Self {
        self.stdio.stderr = stderr;
        self
    }

    pub fn memory_limit(mut self, bytes: Option<usize>) -> Self {
        self.limits.memory_bytes = bytes;
        self
    }

    pub fn fuel_limit(mut self, fuel: Option<u64>) -> Self {
        self.limits.fuel = fuel;
        self
    }

    pub fn timeout(mut self, timeout: Option<std::time::Duration>) -> Self {
        self.limits.timeout = timeout;
        self
    }

    pub fn build(self) -> Self {
        self
    }
}

impl From<ExecutionConfig> for wasmtime_wasi::WasiCtx {
    fn from(config: ExecutionConfig) -> Self {
        let mut builder = wasmtime_wasi::WasiCtxBuilder::new();

        builder.args(&config.args);

        builder.envs(&config.envs);

        for mount in config.file_system.mounts {
            let perms = match mount.permission {
                MountPermission::ReadOnly => wasmtime_wasi::FsPerms::ReadOnly,
                MountPermission::ReadWrite => wasmtime_wasi::FsPerms::ReadWrite,
            };

            match builder.preopened_dir(&mount.host_path, &mount.guest_path, perms) {
                Ok(_) => {}
                Err(e) => {
                    panic!(
                        "Failed to preopen directory '{}' as '{}': {}",
                        mount.host_path, mount.guest_path, e
                    );
                }
            }
        }

        if config.network.allow_network {
            builder.inherit_network();
        }

        match config.stdio.stdin {
            StdinConfig::Empty => {
                builder.stdin(Box::new(std::io::empty()));
            }
            StdinConfig::Inherit => {
                builder.inherit_stdin();
            }
            StdinConfig::Bytes(bytes) => {
                builder.stdin(MemoryInputPipe::new(bytes));
            }
        };

        match config.stdio.stdout {
            StdoutConfig::Discard => {}
            StdoutConfig::Inherit => {
                builder.inherit_stdout();
            }
            //TODO: implement capturing stdout to a buffer with a capacity limit into a file for persistance
            //i think we can remove the capacity limit
            StdoutConfig::Capture { capacity: _ } => {}
        };

        match config.stdio.stderr {
            StdoutConfig::Discard => {}
            StdoutConfig::Inherit => {
                builder.inherit_stderr();
            }
            //TODO: implement capturing stderr to a buffer with a capacity limit into a
            //file for persistance
            StdoutConfig::Capture { capacity: _ } => {}
        };

        return builder.build();
    }
}

impl From<ExecutionConfig> for wasmtime::StoreLimits {
    fn from(config: ExecutionConfig) -> Self {
        let mut builder = wasmtime::StoreLimitsBuilder::new();

        if let Some(memory_bytes) = config.limits.memory_bytes {
            builder = builder.memory_size(memory_bytes);
        }

        builder.build()
    }
}
