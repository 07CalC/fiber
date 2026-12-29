use std::{path::Path, time::Duration};

use fiber_queue::Delivery;

use crate::{
    ExecutionStatus, RuntimeError, RuntimeErrorStage, WorkflowExecutionConfig, WorkflowRuntime,
    backend::{ComponentRunState, WorkflowQueuePre, push_delivery},
    result::status_from_error,
};

/// A validated component exporting the Fiber queue handler.
pub struct QueueComponent(WorkflowQueuePre<ComponentRunState>);

impl WorkflowRuntime {
    /// Compile a component and check its queue handler export.
    ///
    /// # Errors
    ///
    /// Returns a compile error if the artifact cannot be loaded or its imports
    /// or handler are incompatible.
    pub fn compile_queue(&self, path: impl AsRef<Path>) -> Result<QueueComponent, RuntimeError> {
        WorkflowQueuePre::new(self.compile_workflow(path.as_ref())?)
            .map(QueueComponent)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error))
    }

    /// Pass a leased job to the guest. Only an explicit guest ack removes it.
    ///
    /// Use a component compiled by this runtime. Dropping or timing out the
    /// invocation leaves an unacknowledged job available after lease expiry.
    /// Guest failure and timeouts are reported as [`ExecutionStatus`].
    ///
    /// # Errors
    ///
    /// Returns a runtime error if the host cannot configure, instantiate, or
    /// call the handler.
    pub async fn execute_queue(
        &self,
        component: &QueueComponent,
        config: impl Into<WorkflowExecutionConfig>,
        delivery: Delivery,
    ) -> Result<ExecutionStatus, RuntimeError> {
        let config = config.into();
        let timeout = config.wasi.limits.timeout.map(Duration::from_millis);
        let run = self.run_queue(component, config, delivery);
        if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, run)
                .await
                .unwrap_or(Ok(ExecutionStatus::Timedout))
        } else {
            run.await
        }
    }

    async fn run_queue(
        &self,
        component: &QueueComponent,
        config: WorkflowExecutionConfig,
        delivery: Delivery,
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
        let job = push_delivery(&mut store, delivery)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Configure, error))?;
        match guest.fiber_queue_handler().call_run(&mut store, job).await {
            Ok(Ok(())) => Ok(ExecutionStatus::Success),
            Ok(Err(())) => Ok(ExecutionStatus::Failed),
            Err(error) => status_from_error(error)
                .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Execute, error)),
        }
    }
}
