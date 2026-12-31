use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
};

use anyhow::{Context, Result};
use fiber_cron::Schedule;
use fiber_log::{Logger, Trigger};
use fiber_runtime::{CronComponent, CronContext, WorkflowExecutionConfig, WorkflowRuntime};
use serde_json::json;
use tokio::sync::{Semaphore, watch};

use crate::{Registry, Workflow, WorkflowTrigger, logging};

pub(crate) struct CronJob {
    pub(crate) workflow: Workflow,
    schedule: Schedule,
    expression: String,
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
                expression: cron.expression.clone(),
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
        logger: &Logger,
        mut drain: watch::Receiver<bool>,
    ) {
        config.wasi.limits.timeout =
            Some(WorkflowTrigger::Cron(&self.expression).timeout_ms(self.workflow.timeout_ms));
        let result = self
            .schedule
            .run_until(
                |scheduled_at| {
                    let mut config = config.clone();
                    async move {
                        let Ok(_permit) = capacity.try_acquire() else {
                            logger
                                .service(
                                    "cron_capacity_exhausted",
                                    json!({
                                        "namespace": self.workflow.namespace_id,
                                        "workflow": self.workflow.workflow_id,
                                        "scheduled_at_unix_ms": scheduled_at,
                                    }),
                                )
                                .await;
                            return;
                        };
                        let context = CronContext {
                            namespace_id: self.workflow.namespace_id.clone(),
                            workflow_id: self.workflow.workflow_id.clone(),
                            scheduled_at_unix_ms: scheduled_at,
                        };
                        let trigger = Trigger::Cron {
                            expression: self.expression.clone(),
                            scheduled_at_unix_ms: scheduled_at,
                        };
                        let Ok(invocation) = logging::begin(logger, &self.workflow, trigger).await
                        else {
                            return;
                        };
                        config.wasi.stdio.output = Some(invocation.output());
                        let result = runtime
                            .execute_cron(&self.component, config, &context)
                            .await;
                        invocation.finish(logging::outcome(result));
                    }
                },
                async {
                    let _ = drain.wait_for(|draining| *draining).await;
                },
            )
            .await;
        if let Err(error) = result {
            logger
                .service(
                    "cron_schedule_stopped",
                    json!({
                        "namespace": self.workflow.namespace_id,
                        "workflow": self.workflow.workflow_id,
                        "error": error.to_string(),
                    }),
                )
                .await;
        }
    }
}
