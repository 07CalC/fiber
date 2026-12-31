use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use fiber_events::{Delivery, Error, Publisher, Store, Subscription};
use fiber_log::{Logger, Trigger};
use fiber_runtime::{EventComponent, WorkflowExecutionConfig, WorkflowRuntime};
use serde_json::json;
use tokio::sync::{Semaphore, oneshot, watch};

use crate::{Registry, Workflow, logging, registry::BACKGROUND_TIMEOUT_MS};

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
        logger: &Logger,
        mut drain: watch::Receiver<bool>,
    ) {
        config.wasi.limits.timeout = Some(
            self.workflow
                .timeout_ms
                .unwrap_or(BACKGROUND_TIMEOUT_MS)
                .min(BACKGROUND_TIMEOUT_MS),
        );
        while !*drain.borrow() {
            let Ok(permit) = (tokio::select! {
                biased;
                _ = drain.wait_for(|stopping| *stopping) => return,
                permit = capacity.acquire() => permit,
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
                            "event_claim_failed",
                            json!({
                                "namespace": self.workflow.namespace_id,
                                "workflow": self.workflow.workflow_id,
                                "error": error.to_string(),
                            }),
                        )
                        .await;
                    tokio::time::sleep(ERROR_DELAY).await;
                    continue;
                }
            };
            let event = delivery.event();
            let trigger = Trigger::Event {
                name: event.name().to_owned(),
                event_id: event.id().to_owned(),
                attempt: delivery.attempt(),
                published_at_unix_ms: event.published_at_ms(),
                payload_bytes: event.payload().len(),
            };
            let Ok(invocation) = logging::begin(logger, &self.workflow, trigger).await else {
                if let Err(error) = delivery.retry_start().await {
                    logger
                        .service(
                            "event_retry_failed",
                            json!({
                                "namespace": self.workflow.namespace_id,
                                "workflow": self.workflow.workflow_id,
                                "event_id": event.id(),
                                "attempt": delivery.attempt(),
                                "error": error.to_string(),
                            }),
                        )
                        .await;
                }
                continue;
            };
            let mut config = config.clone();
            config.wasi.stdio.output = Some(invocation.output());
            let (send, entered) = oneshot::channel();
            let (outcome, delivery_result) = tokio::join!(
                runtime.execute_event(&self.component, config, event.clone(), send),
                settle_delivery(&delivery, entered),
            );
            let mut outcome = logging::outcome(outcome);
            if let Err(error) = delivery_result {
                outcome["delivery_error"] = json!(error.to_string());
            }
            invocation.finish(outcome);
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
