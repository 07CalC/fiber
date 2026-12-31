use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use fiber_log::{Logger, Trigger};
use fiber_queue::{Delivery, Store, Subscription};
use fiber_runtime::{QueueComponent, WorkflowExecutionConfig, WorkflowRuntime};
use serde_json::json;
use tokio::{
    sync::{Semaphore, watch},
    task::{JoinError, JoinSet},
};

use crate::{Registry, Workflow, WorkflowTrigger, logging};

const LEASE: Duration = Duration::from_secs(30);
const IDLE_DELAY: Duration = Duration::from_millis(100);
const ERROR_DELAY: Duration = Duration::from_secs(1);

/// Maximum simultaneous queue invocations in one service, shared by its subscriptions.
pub const MAX_QUEUE_CONCURRENCY: usize = 16;

pub(crate) struct QueueConsumer {
    pub(crate) workflow: Workflow,
    subscription: Subscription,
    key: String,
    component: Arc<QueueComponent>,
    concurrency: usize,
}

pub(crate) fn compile_consumers(
    registry: &Registry,
    runtime: &WorkflowRuntime,
    store: &Store,
) -> Result<Vec<Arc<QueueConsumer>>> {
    let mut components = HashMap::new();
    registry
        .queue_workflows()
        .iter()
        .map(|queued| {
            let workflow = &queued.workflow;
            let subscription = store
                .namespace(&workflow.namespace_id)
                .subscribe(&queued.key, LEASE)
                .with_context(|| {
                    format!(
                        "Invalid queue subscription for '{}/{}'",
                        workflow.namespace_id, workflow.workflow_id
                    )
                })?;
            let component = match components.entry(&workflow.component_path) {
                Entry::Occupied(entry) => Arc::clone(entry.get()),
                Entry::Vacant(entry) => {
                    let component = runtime.compile_queue(entry.key()).with_context(|| {
                        format!(
                            "Unable to prepare queue workflow '{}/{}' revision '{}'",
                            workflow.namespace_id, workflow.workflow_id, workflow.revision
                        )
                    })?;
                    Arc::clone(entry.insert(Arc::new(component)))
                }
            };
            Ok(Arc::new(QueueConsumer {
                workflow: workflow.clone(),
                subscription,
                key: queued.key.clone(),
                component,
                concurrency: queued.concurrency,
            }))
        })
        .collect()
}

impl QueueConsumer {
    pub(crate) async fn run(
        self: &Arc<Self>,
        runtime: &Arc<WorkflowRuntime>,
        mut config: WorkflowExecutionConfig,
        capacity: &Arc<Semaphore>,
        logger: &Logger,
        mut shutdown: watch::Receiver<bool>,
    ) {
        // A long-lived handler can extend the 30-second lease as it works.
        config.wasi.limits.timeout =
            Some(WorkflowTrigger::Queue(&self.key).timeout_ms(self.workflow.timeout_ms));
        let mut workers = JoinSet::new();
        let drain = shutdown.clone();
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|_| false) => {},
            () = async {
                self.dispatch(runtime, &config, capacity, logger, &mut workers, drain).await;
                while let Some(result) = workers.join_next().await {
                    self.report_worker_result(logger, result).await;
                }
            } => {},
        }
        workers.shutdown().await;
    }

    async fn dispatch(
        self: &Arc<Self>,
        runtime: &Arc<WorkflowRuntime>,
        config: &WorkflowExecutionConfig,
        capacity: &Arc<Semaphore>,
        logger: &Logger,
        workers: &mut JoinSet<()>,
        mut drain: watch::Receiver<bool>,
    ) {
        while !*drain.borrow() {
            while let Some(result) = workers.try_join_next() {
                self.report_worker_result(logger, result).await;
            }
            if workers.len() == self.concurrency {
                if let Some(result) = workers.join_next().await {
                    self.report_worker_result(logger, result).await;
                }
                continue;
            }

            // Only claim a job when both this subscription and the service have
            // capacity to run it, so it does not wait out its lease in memory.
            let Ok(permit) = (tokio::select! {
                biased;
                _ = drain.wait_for(|stopping| *stopping) => return,
                permit = Arc::clone(capacity).acquire_owned() => permit,
            }) else {
                return;
            };
            if *drain.borrow() {
                return;
            }
            let delivery = match self.subscription.claim().await {
                Ok(Some(delivery)) => delivery,
                Ok(None) => {
                    drop(permit);
                    tokio::time::sleep(IDLE_DELAY).await;
                    continue;
                }
                Err(error) => {
                    drop(permit);
                    logger
                        .service(
                            "queue_claim_failed",
                            json!({
                                "namespace": self.workflow.namespace_id,
                                "workflow": self.workflow.workflow_id,
                                "key": self.key,
                                "error": error.to_string(),
                            }),
                        )
                        .await;
                    tokio::time::sleep(ERROR_DELAY).await;
                    continue;
                }
            };

            let consumer = Arc::clone(self);
            let runtime = Arc::clone(runtime);
            let config = config.clone();
            let logger = logger.clone();
            workers.spawn(async move {
                let _permit = permit;
                consumer.execute(&runtime, config, delivery, &logger).await;
            });
        }
    }

    async fn execute(
        &self,
        runtime: &WorkflowRuntime,
        mut config: WorkflowExecutionConfig,
        delivery: Delivery,
        logger: &Logger,
    ) {
        let trigger = Trigger::Queue {
            key: self.key.clone(),
            job_id: delivery.id().to_owned(),
            attempt: delivery.attempt(),
            payload_bytes: delivery.payload().len(),
        };
        let Ok(invocation) = logging::begin(logger, &self.workflow, trigger).await else {
            return;
        };
        config.wasi.stdio.output = Some(invocation.output());
        let result = runtime
            .execute_queue(&self.component, config, delivery)
            .await;
        invocation.finish(logging::outcome(result));
    }

    async fn report_worker_result(&self, logger: &Logger, result: Result<(), JoinError>) {
        if let Err(error) = result {
            logger
                .service(
                    "queue_worker_failed",
                    json!({
                        "namespace": self.workflow.namespace_id,
                        "workflow": self.workflow.workflow_id,
                        "key": self.key,
                        "error": error.to_string(),
                    }),
                )
                .await;
        }
    }
}
