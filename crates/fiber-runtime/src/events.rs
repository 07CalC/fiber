use std::{path::Path, time::Duration};

use fiber_events::Event;
use tokio::sync::oneshot;
use wasmtime::CallHook;

use crate::{
    ExecutionStatus, RuntimeError, RuntimeErrorStage, WorkflowExecutionConfig, WorkflowRuntime,
    backend::{ComponentRunState, WorkflowEventPre, push_event},
    result::status_from_error,
};

/// A validated component exporting the Fiber event handler.
pub struct EventComponent(WorkflowEventPre<ComponentRunState>);

impl WorkflowRuntime {
    /// Compile a component and check its event handler export.
    ///
    /// # Errors
    ///
    /// Returns a compile error if the artifact cannot be loaded or its imports
    /// or handler are incompatible.
    pub fn compile_event(&self, path: impl AsRef<Path>) -> Result<EventComponent, RuntimeError> {
        WorkflowEventPre::new(self.compile_workflow(path.as_ref())?)
            .map(EventComponent)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error))
    }

    /// Invoke a subscriber and signal when the VM enters the guest handler.
    ///
    /// Store creation or instantiation failures drop the sender without signalling.
    /// The caller owns durable delivery bookkeeping. Use a component compiled by
    /// this runtime. Guest failure and timeouts are reported as [`ExecutionStatus`].
    ///
    /// # Errors
    ///
    /// Returns a runtime error if the host cannot configure, instantiate, or
    /// call the handler.
    pub async fn execute_event(
        &self,
        component: &EventComponent,
        config: impl Into<WorkflowExecutionConfig>,
        event: Event,
        entered: oneshot::Sender<()>,
    ) -> Result<ExecutionStatus, RuntimeError> {
        let config = config.into();
        let timeout = config.wasi.limits.timeout.map(Duration::from_millis);
        let run = self.run_event(component, config, event, entered);
        if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, run)
                .await
                .unwrap_or(Ok(ExecutionStatus::Timedout))
        } else {
            run.await
        }
    }

    async fn run_event(
        &self,
        component: &EventComponent,
        config: WorkflowExecutionConfig,
        event: Event,
        entered: oneshot::Sender<()>,
    ) -> Result<ExecutionStatus, RuntimeError> {
        let mut store = self.prepare_store(component.0.engine(), config).await?;
        let guest = match component.0.instantiate_async(&mut store).await {
            Ok(guest) => guest,
            Err(error) => {
                return status_from_error(error).map_err(|error| {
                    RuntimeError::from_backend(RuntimeErrorStage::Instantiate, error)
                });
            }
        };
        let event = push_event(&mut store, event)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Configure, error))?;

        // Install after instantiation. The sole argument is a resource handle,
        // so lowering it does not call a guest allocator before the handler.
        let mut entered = Some(entered);
        store.call_hook(move |_, transition| {
            if matches!(transition, CallHook::CallingWasm)
                && let Some(entered) = entered.take()
            {
                let _ = entered.send(());
            }
            Ok(())
        });
        match guest
            .fiber_events_handler()
            .call_run(&mut store, event)
            .await
        {
            Ok(Ok(())) => Ok(ExecutionStatus::Success),
            Ok(Err(())) => Ok(ExecutionStatus::Failed),
            Err(error) => status_from_error(error)
                .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Execute, error)),
        }
    }
}
