pub struct Runtime {
    engine: wasmtime::Engine,
}

impl Runtime {
    pub fn new() -> Self {
        let engine = wasmtime::Engine::default();
        Runtime { engine }
    }

    pub fn compile_wasm(&self, wasm_bytes: &[u8]) -> Result<wasmtime::Module, wasmtime::Error> {
        wasmtime::Module::new(&self.engine, wasm_bytes)
    }

    pub fn component_from_file(
        &self,
        path: &str,
    ) -> Result<wasmtime::component::Component, wasmtime::Error> {
        wasmtime::component::Component::from_file(&self.engine, path)
    }

    pub fn execute_component(
        &self,
        component: &wasmtime::component::Component,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut store = wasmtime::Store::new(&self.engine, ());
        Ok(())
    }
}
