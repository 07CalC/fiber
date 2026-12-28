use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use fiber_events::{Delivery, Error, Publisher, Store, Subscription};
use fiber_runtime::{EventComponent, WorkflowExecutionConfig, WorkflowRuntime};
use tokio::sync::{Semaphore, oneshot};

use crate::{Registry, Workflow};

const IDLE_DELAY: Duration = Duration::from_millis(100);
const ERROR_DELAY: Duration = Duration::from_secs(1);

pub(crate) struct EventSubscriber {
    pub(crate) workflow: Workflow,
    subscription: Subscription,
    component: Arc<EventComponent>,
}

pub(crate) fn publishers(registry: &Registry, store: &Store) -> HashMap<String, Publisher> {
    let mut namespaces = HashMap::<_, HashMap<String, Vec<String>>>::new();
    for workflow in registry
        .workflows()
        .filter(|workflow| workflow.events_enabled)
    {
        namespaces.entry(workflow.namespace_id.clone()).or_default();
    }
    for subscriber in registry.event_workflows() {
        if let Some(subscriptions) = namespaces.get_mut(&subscriber.workflow.namespace_id) {
            subscriptions
                .entry(subscriber.name.clone())
                .or_default()
                .push(subscriber.workflow.workflow_id.clone());
        }
    }
    namespaces
        .into_iter()
        .map(|(namespace, subscriptions)| {
            let publisher = store.publisher(&namespace, subscriptions);
            (namespace, publisher)
        })
        .collect()
}

pub(crate) fn compile_subscribers(
    registry: &Registry,
    runtime: &WorkflowRuntime,
    store: &Store,
) -> Result<Vec<Arc<EventSubscriber>>> {
    let mut components = HashMap::new();
    registry
        .event_workflows()
        .iter()
        .map(|entry| {
            let workflow = &entry.workflow;
            let subscription = store
                .subscribe(&workflow.namespace_id, &workflow.workflow_id, &entry.name)
                .with_context(|| {
                    format!(
                        "Invalid event subscription for '{}/{}'",
                        workflow.namespace_id, workflow.workflow_id
                    )
                })?;
            let component = match components.entry(&workflow.component_path) {
                Entry::Occupied(entry) => Arc::clone(entry.get()),
                Entry::Vacant(entry) => {
                    let component = runtime.compile_event(entry.key()).with_context(|| {
                        format!(
                            "Unable to prepare event workflow '{}/{}' revision '{}'",
                            workflow.namespace_id, workflow.workflow_id, workflow.revision,
                        )
                    })?;
                    Arc::clone(entry.insert(Arc::new(component)))
                }
            };
            Ok(Arc::new(EventSubscriber {
                workflow: workflow.clone(),
                subscription,
                component,
            }))
        })
        .collect()
}

impl EventSubscriber {
    pub(crate) async fn run(
        &self,
        runtime: &WorkflowRuntime,
        mut config: WorkflowExecutionConfig,
        capacity: &Semaphore,
    ) {
        config.wasi.limits.timeout = Some(5_000);
        loop {
            let Ok(permit) = capacity.acquire().await else {
                return;
            };
            let delivery = match self.subscription.claim().await {
                Ok(Some(delivery)) => delivery,
                Ok(None) => {
                    drop(permit);
                    tokio::time::sleep(IDLE_DELAY).await;
                    continue;
                }
                Err(error) => {
                    drop(permit);
                    eprintln!(
                        "Event claim for '{}/{}' failed: {error}",
                        self.workflow.namespace_id, self.workflow.workflow_id
                    );
                    tokio::time::sleep(ERROR_DELAY).await;
                    continue;
                }
            };
            let (send, entered) = oneshot::channel();
            let (outcome, delivery_result) = tokio::join!(
                runtime.execute_event(
                    &self.component,
                    config.clone(),
                    delivery.event().clone(),
                    send
                ),
                settle_delivery(&delivery, entered),
            );
            if let Err(error) = delivery_result {
                eprintln!(
                    "Event delivery for '{}/{}' could not be recorded: {error}",
                    self.workflow.namespace_id, self.workflow.workflow_id
                );
            }
            match outcome {
                Ok(status) if status.is_success() => {}
                Ok(_) => eprintln!(
                    "Event workflow '{}/{}' did not succeed",
                    self.workflow.namespace_id, self.workflow.workflow_id
                ),
                Err(error) => eprintln!(
                    "Event workflow '{}/{}' failed at {:?}",
                    self.workflow.namespace_id,
                    self.workflow.workflow_id,
                    error.stage()
                ),
            }
        }
    }
}

async fn settle_delivery(delivery: &Delivery, entered: oneshot::Receiver<()>) -> Result<(), Error> {
    if entered.await.is_err() {
        return delivery.retry_start().await;
    }

    for _ in 0..2 {
        match delivery.mark_started().await {
            Err(Error::Busy) => tokio::time::sleep(IDLE_DELAY).await,
            result => return result,
        }
    }
    delivery.mark_started().await
}
