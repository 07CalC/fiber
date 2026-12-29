use wasmtime::error::Context as _;
use wasmtime_wasi::{FsPerms, WasiCtx, WasiCtxBuilder, p2::pipe::MemoryInputPipe};

use crate::config::{ExecutionConfig, MountPermission, StdinConfig};

mod output;

pub(super) fn build_wasi_context(config: ExecutionConfig) -> wasmtime::Result<WasiCtx> {
    let mut builder = WasiCtxBuilder::new();
    builder.args(&config.args).envs(&config.envs);

    for mount in config.file_system.mounts {
        let permissions = match mount.permission {
            MountPermission::ReadOnly => FsPerms::ReadOnly,
            MountPermission::ReadWrite => FsPerms::ReadWrite,
        };

        builder
            .preopened_dir(&mount.host_path, &mount.guest_path, permissions)
            .with_context(|| {
                format!(
                    "Failed to preopen directory '{}' as '{}'",
                    mount.host_path.display(),
                    mount.guest_path
                )
            })?;
    }

    if config.network.allow_network {
        builder.inherit_network();
    }

    match config.stdio.stdin {
        StdinConfig::Empty => {}
        StdinConfig::Inherit => {
            builder.inherit_stdin();
        }
        StdinConfig::Bytes(bytes) => {
            builder.stdin(MemoryInputPipe::new(bytes));
        }
    }
    if let Some(output) = config.stdio.output {
        builder.stdout(output::GuestOutput::new(
            output.clone(),
            fiber_log::Stream::Stdout,
        ));
        builder.stderr(output::GuestOutput::new(output, fiber_log::Stream::Stderr));
    }

    Ok(builder.build())
}
