use wasmtime::component::{HasSelf, Linker};

use super::ComponentRunState;

mod bindings {
    wasmtime::component::bindgen!({
        path: "../../wit/fiber-kv",
        world: "workflow-kv",
        imports: { default: async },
    });
}

use bindings::fiber::kv::keyspace::{self, Error};

pub(crate) fn link_workflow_kv(linker: &mut Linker<ComponentRunState>) -> wasmtime::Result<()> {
    bindings::WorkflowKv::add_to_linker::<_, HasSelf<_>>(linker, |state| state)
}

impl keyspace::Host for ComponentRunState {
    async fn get(&mut self, key: String) -> Result<Option<Vec<u8>>, Error> {
        self.kv
            .as_ref()
            .ok_or(Error::NotEnabled)?
            .get(key)
            .await
            .map_err(Error::from)
    }

    async fn set(&mut self, key: String, value: Vec<u8>) -> Result<(), Error> {
        self.kv
            .as_ref()
            .ok_or(Error::NotEnabled)?
            .set(key, value)
            .await
            .map_err(Error::from)
    }

    async fn delete(&mut self, key: String) -> Result<bool, Error> {
        self.kv
            .as_ref()
            .ok_or(Error::NotEnabled)?
            .delete(key)
            .await
            .map_err(Error::from)
    }
}

impl From<fiber_kv::Error> for Error {
    fn from(error: fiber_kv::Error) -> Self {
        match error {
            fiber_kv::Error::InvalidKey => Self::InvalidKey,
            fiber_kv::Error::ValueTooLarge => Self::ValueTooLarge,
            fiber_kv::Error::Busy => Self::Busy,
            fiber_kv::Error::Unavailable => Self::Unavailable,
        }
    }
}
