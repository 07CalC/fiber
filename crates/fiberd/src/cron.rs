use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
};

use anyhow::{Context, Result};
use fiber_cron::Schedule;
use fiber_runtime::{CronComponent, CronContext, WorkflowExecutionConfig, WorkflowRuntime};
use tokio::sync::Semaphore;

use crate::{Registry, Workflow};

pub(crate) struct CronJob {
    pub(crate) workflow: Workflow,
    schedule: Schedule,
    component: Arc<CronComponent>,
}

pub(crate) fn compile_jobs(
    registry: &Registry,
    runtime: &WorkflowRuntime,
) -> Result<Vec<Arc<CronJob>>> {
    let mut components = HashMap::new();
    registry
        .cron_workflows()
        .iter()
        .map(|cron| {
            let workflow = &cron.workflow;
            let schedule = Schedule::parse(&cron.expression).with_context(|| {
                format!(
                    "Invalid cron expression for '{}/{}'",
                    workflow.namespace_id, workflow.workflow_id
                )
            })?;
            let component = match components.entry(&workflow.component_path) {
                Entry::Occupied(entry) => Arc::clone(entry.get()),
                Entry::Vacant(entry) => {
                    let component = runtime.compile_cron(entry.key()).with_context(|| {
                        format!(
                            "Unable to prepare cron workflow '{}/{}' revision '{}'",
                            workflow.namespace_id, workflow.workflow_id, workflow.revision
                        )
                    })?;
                    Arc::clone(entry.insert(Arc::new(component)))
                }
            };
            Ok(Arc::new(CronJob {
                workflow: workflow.clone(),
                schedule,
                component,
            }))
        })
        .collect()
}

impl CronJob {
    pub(crate) async fn run(
        &self,
        runtime: &WorkflowRuntime,
        mut config: WorkflowExecutionConfig,
        capacity: &Semaphore,
    ) {
        config.wasi.limits.timeout = Some(5_000);
        let result = self
            .schedule
            .run(|scheduled_at| {
                let config = config.clone();
                async move {
                    let Ok(_permit) = capacity.try_acquire() else {
                        return;
                    };
                    let context = CronContext {
                        namespace_id: self.workflow.namespace_id.clone(),
                        workflow_id: self.workflow.workflow_id.clone(),
                        scheduled_at_unix_ms: scheduled_at,
                    };
                    match runtime
                        .execute_cron(&self.component, config, &context)
                        .await
                    {
                        Ok(status) if status.is_success() => {}
                        Ok(_) => eprintln!(
                            "Cron workflow '{}/{}' did not succeed",
                            context.namespace_id, context.workflow_id
                        ),
                        Err(error) => eprintln!(
                            "Cron workflow '{}/{}' failed at {:?}",
                            context.namespace_id,
                            context.workflow_id,
                            error.stage()
                        ),
                    }
                }
            })
            .await;
        if let Err(error) = result {
            eprintln!(
                "Cron schedule for '{}/{}' stopped: {error}",
                self.workflow.namespace_id, self.workflow.workflow_id
            );
        }
    }
}
