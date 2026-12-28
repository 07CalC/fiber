use fiber_events::Event;
use wasmtime::{
    Store,
    component::{HasSelf, Linker, Resource},
};

use super::ComponentRunState;

mod bindings {
    wasmtime::component::bindgen!({
        path: "../../wit/fiber-events",
        world: "workflow-event",
        with: { "fiber:events/events.event": fiber_events::Event },
        imports: { default: async | trappable },
        exports: { default: async },
    });
}

pub(crate) use bindings::WorkflowEventPre;
use bindings::fiber::events::events::{self, Error};

pub(crate) fn link_workflow_events(linker: &mut Linker<ComponentRunState>) -> wasmtime::Result<()> {
    bindings::WorkflowEvent::add_to_linker::<_, HasSelf<_>>(linker, |state| state)
}

pub(crate) fn push_event(
    store: &mut Store<ComponentRunState>,
    event: Event,
) -> wasmtime::Result<Resource<Event>> {
    Ok(store.data_mut().resource_table.push(event)?)
}

impl events::Host for ComponentRunState {
    async fn publish(
        &mut self,
        name: String,
        payload: Vec<u8>,
    ) -> wasmtime::Result<Result<String, Error>> {
        let Some(publisher) = &self.events else {
            return Ok(Err(Error::NotEnabled));
        };
        Ok(publisher.publish(name, payload).await.map_err(Error::from))
    }
}

impl events::HostEvent for ComponentRunState {
    async fn id(&mut self, event: Resource<Event>) -> wasmtime::Result<String> {
        Ok(self.resource_table.get(&event)?.id().to_owned())
    }

    async fn name(&mut self, event: Resource<Event>) -> wasmtime::Result<String> {
        Ok(self.resource_table.get(&event)?.name().to_owned())
    }

    async fn payload(&mut self, event: Resource<Event>) -> wasmtime::Result<Vec<u8>> {
        Ok(self.resource_table.get(&event)?.payload().to_vec())
    }

    async fn published_at_unix_ms(&mut self, event: Resource<Event>) -> wasmtime::Result<i64> {
        Ok(self.resource_table.get(&event)?.published_at_ms())
    }

    async fn drop(&mut self, event: Resource<Event>) -> wasmtime::Result<()> {
        self.resource_table.delete(event)?;
        Ok(())
    }
}

impl From<fiber_events::Error> for Error {
    fn from(error: fiber_events::Error) -> Self {
        match error {
            fiber_events::Error::InvalidName => Self::InvalidName,
            fiber_events::Error::PayloadTooLarge => Self::PayloadTooLarge,
            fiber_events::Error::Busy => Self::Busy,
            fiber_events::Error::LeaseLost | fiber_events::Error::Unavailable => Self::Unavailable,
        }
    }
}
