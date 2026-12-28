use fiber_queue::Delivery;
use wasmtime::{
    Store,
    component::{HasSelf, Linker, Resource},
};

use super::ComponentRunState;

mod bindings {
    wasmtime::component::bindgen!({
        path: "../../wit/fiber-queue",
        world: "workflow-queue",
        with: { "fiber:queue/queue.job": fiber_queue::Delivery },
        imports: { default: async | trappable },
        exports: { default: async },
    });
}

pub(crate) use bindings::WorkflowQueuePre;
use bindings::fiber::queue::queue::{self, Error};

pub(crate) fn link_workflow_queue(linker: &mut Linker<ComponentRunState>) -> wasmtime::Result<()> {
    bindings::WorkflowQueue::add_to_linker::<_, HasSelf<_>>(linker, |state| state)
}

pub(crate) fn push_delivery(
    store: &mut Store<ComponentRunState>,
    delivery: Delivery,
) -> wasmtime::Result<Resource<Delivery>> {
    Ok(store.data_mut().resource_table.push(delivery)?)
}

impl queue::Host for ComponentRunState {
    async fn enqueue(
        &mut self,
        delivery_key: String,
        payload: Vec<u8>,
    ) -> wasmtime::Result<Result<String, Error>> {
        let Some(queue) = &self.queue else {
            return Ok(Err(Error::NotEnabled));
        };
        Ok(queue
            .enqueue(delivery_key, payload)
            .await
            .map_err(Error::from))
    }
}

impl queue::HostJob for ComponentRunState {
    async fn id(&mut self, job: Resource<Delivery>) -> wasmtime::Result<String> {
        Ok(self.resource_table.get(&job)?.id().to_owned())
    }

    async fn payload(&mut self, job: Resource<Delivery>) -> wasmtime::Result<Vec<u8>> {
        Ok(self.resource_table.get(&job)?.payload().to_vec())
    }

    async fn attempt(&mut self, job: Resource<Delivery>) -> wasmtime::Result<u64> {
        Ok(self.resource_table.get(&job)?.attempt())
    }

    async fn ack(&mut self, job: Resource<Delivery>) -> wasmtime::Result<Result<(), Error>> {
        Ok(self
            .resource_table
            .get(&job)?
            .ack()
            .await
            .map_err(Error::from))
    }

    async fn renew(&mut self, job: Resource<Delivery>) -> wasmtime::Result<Result<(), Error>> {
        Ok(self
            .resource_table
            .get(&job)?
            .renew()
            .await
            .map_err(Error::from))
    }

    async fn drop(&mut self, job: Resource<Delivery>) -> wasmtime::Result<()> {
        self.resource_table.delete(job)?;
        Ok(())
    }
}

impl From<fiber_queue::Error> for Error {
    fn from(error: fiber_queue::Error) -> Self {
        match error {
            fiber_queue::Error::InvalidDeliveryKey => Self::InvalidDeliveryKey,
            fiber_queue::Error::PayloadTooLarge => Self::PayloadTooLarge,
            fiber_queue::Error::LeaseLost => Self::LeaseLost,
            fiber_queue::Error::Busy => Self::Busy,
            fiber_queue::Error::InvalidLease | fiber_queue::Error::Unavailable => Self::Unavailable,
        }
    }
}
