use std::{path::PathBuf, sync::OnceLock};

use fiber_runtime::runtime::Runtime;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

pub fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| Runtime::new().unwrap())
}

pub fn fixature(name: &str) -> PathBuf {
    let curr_dir = std::env::current_dir().unwrap();
    curr_dir
        .join("../../target")
        .join("wasm32-wasip2")
        .join("release")
        .join(format!("{}.wasm", name))
}
