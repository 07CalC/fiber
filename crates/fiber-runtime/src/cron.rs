use std::{path::Path, time::Duration};

use crate::{
    ExecutionStatus, RuntimeError, RuntimeErrorStage, WorkflowExecutionConfig, WorkflowRuntime,
    backend::ComponentRunState, result::status_from_error,
};

mod bindings {
    wasmtime::component::bindgen!({
        path: "../../wit/fiber-cron",
        world: "workflow-cron",
        exports: { default: async },
    });
}

pub use bindings::exports::fiber::cron::handler::Context as CronContext;

/// A validated component exporting the Fiber cron handler.
pub struct CronComponent(bindings::WorkflowCronPre<ComponentRunState>);

impl WorkflowRuntime {
    /// Compile a component and check its cron handler export.
    ///
    /// # Errors
    ///
    /// Returns a compile error if the artifact cannot be loaded or its imports
    /// or handler are incompatible.
    pub fn compile_cron(&self, path: impl AsRef<Path>) -> Result<CronComponent, RuntimeError> {
        bindings::WorkflowCronPre::new(self.compile_workflow(path.as_ref())?)
            .map(CronComponent)
            .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Compile, error))
    }

    /// Run the scheduled handler in a fresh store.
    ///
    /// `context` identifies the workflow and the scheduled tick. Use a component
    /// compiled by this runtime. Guest failure and timeouts are reported as
    /// [`ExecutionStatus`].
    ///
    /// # Errors
    ///
    /// Returns a runtime error if the host cannot configure, instantiate, or
    /// call the handler.
    pub async fn execute_cron(
        &self,
        component: &CronComponent,
        config: impl Into<WorkflowExecutionConfig>,
        context: &CronContext,
    ) -> Result<ExecutionStatus, RuntimeError> {
        let config = config.into();
        let timeout = config.wasi.limits.timeout.map(Duration::from_millis);
        let run = self.run_cron(component, config, context);
        if let Some(timeout) = timeout {
            tokio::time::timeout(timeout, run)
                .await
                .unwrap_or(Ok(ExecutionStatus::Timedout))
        } else {
            run.await
        }
    }

    async fn run_cron(
        &self,
        component: &CronComponent,
        config: WorkflowExecutionConfig,
        context: &CronContext,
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
        match guest
            .fiber_cron_handler()
            .call_run(&mut store, context)
            .await
        {
            Ok(Ok(())) => Ok(ExecutionStatus::Success),
            Ok(Err(())) => Ok(ExecutionStatus::Failed),
            Err(error) => status_from_error(error)
                .map_err(|error| RuntimeError::from_backend(RuntimeErrorStage::Execute, error)),
        }
    }
}
