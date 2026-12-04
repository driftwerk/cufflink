use crate::repo::deployments::Deployment;
use crate::shutdown::Shutdown;
use crate::wasm_runtime::WasmEngine;
use async_nats::Client;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn, Instrument};
use uuid::Uuid;

const DEPLOY_READY_SUBJECT: &str = "cufflink.platform.deploy.ready";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeployReady {
    pub service_id: Uuid,
    pub version: i32,
    pub service_name: String,
}

impl DeployReady {
    pub fn of(deployment: &Deployment, service_name: &str) -> Option<Self> {
        deployment.wasm_hash.as_ref().map(|_| Self {
            service_id: deployment.service_id,
            version: deployment.version,
            service_name: service_name.to_string(),
        })
    }
}

pub async fn publish_deploy_ready(nats: &Client, event: &DeployReady) {
    let payload = match serde_json::to_vec(event) {
        Ok(b) => b,
        Err(e) => {
            warn!(error = %e, "Failed to serialize deploy-ready event");
            return;
        }
    };

    if let Err(e) = crate::nats_conn::publish_bounded(
        nats,
        DEPLOY_READY_SUBJECT.to_string(),
        Some(crate::telemetry::traced_nats_headers()),
        payload.into(),
    )
    .await
    {
        warn!(
            error = %e,
            service = %event.service_name,
            version = event.version,
            "Failed to publish deploy-ready event"
        );
    }
}

pub fn start_listener(
    nats: Client,
    db: deadpool_postgres::Pool,
    engine: Option<WasmEngine>,
    shutdown: &Shutdown,
) {
    let Some(engine) = engine else {
        return;
    };

    let token = shutdown.token();
    shutdown.spawn_loop("deploy_fanout", async move {
        let mut subscriber = match nats.subscribe(DEPLOY_READY_SUBJECT).await {
            Ok(s) => s,
            Err(e) => {
                error!(error = %e, "Failed to subscribe to deploy fan-out subject");
                return;
            }
        };

        info!("Deploy fan-out listener started");

        loop {
            let msg = tokio::select! {
                _ = token.cancelled() => return,
                msg = subscriber.next() => msg,
            };
            let Some(msg) = msg else {
                break;
            };
            prewarm(&db, &engine, &msg)
                .instrument(deploy_ready_span(msg.headers.as_ref()))
                .await;
        }

        warn!("Deploy fan-out listener stopped");
    });
}

fn deploy_ready_span(headers: Option<&async_nats::HeaderMap>) -> tracing::Span {
    crate::telemetry::continuing(
        tracing::info_span!(
            parent: None,
            "deploy_ready",
            otel.status_code = tracing::field::Empty
        ),
        headers,
    )
}

fn unwarmed(report: impl FnOnce()) {
    crate::telemetry::failing(&tracing::Span::current(), report);
}

fn decoded(msg: &async_nats::Message) -> Option<DeployReady> {
    serde_json::from_slice(&msg.payload)
        .inspect_err(|e| unwarmed(|| warn!(error = %e, "Failed to decode deploy-ready event")))
        .ok()
}

async fn prewarm(db: &deadpool_postgres::Pool, engine: &WasmEngine, msg: &async_nats::Message) {
    let Some(event) = decoded(msg) else {
        return;
    };
    let expected = match crate::repo::deployments::execution_context(
        db,
        event.service_id,
        event.version,
    )
    .await
    {
        Ok(Some(context)) => context.wasm_hash,
        Ok(None) => {
            unwarmed(|| {
                warn!(
                    service = %event.service_name,
                    version = event.version,
                    "Deploy-ready event for an unknown deployment"
                )
            });
            return;
        }
        Err(e) => {
            unwarmed(|| warn!(error = %e, "Deployment lookup for deploy-ready event failed"));
            return;
        }
    };
    match engine
        .get_module(event.service_id, event.version, expected.as_deref())
        .await
    {
        Some(_) => info!(
            service = %event.service_name,
            version = event.version,
            "Pre-warmed WASM module from fan-out"
        ),
        None => unwarmed(|| {
            error!(
                service = %event.service_name,
                version = event.version,
                "WASM module not retrievable after deploy-ready event"
            )
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deploy_ready_message_starts_its_own_trace_under_its_listener() {
        assert!(crate::telemetry::support::is_a_root_under_a_task(|| {
            deploy_ready_span(None)
        }));
    }

    #[test]
    fn a_deploy_ready_message_that_warms_nothing_is_an_error_trace_holding_its_line() {
        use crate::telemetry::support::{exported_by, log_trace, span_trace};
        let message = async_nats::Message {
            subject: DEPLOY_READY_SUBJECT.into(),
            reply: None,
            payload: "not an event".into(),
            headers: None,
            status: None,
            description: None,
            length: 12,
        };
        let exported = exported_by(|| {
            assert!(deploy_ready_span(None)
                .in_scope(|| decoded(&message))
                .is_none());
        });
        let ready = exported.span("deploy_ready");
        assert!(matches!(
            ready.status,
            opentelemetry::trace::Status::Error { .. }
        ));
        assert_eq!(
            log_trace(exported.log("Failed to decode deploy-ready event")),
            Some(span_trace(ready))
        );
    }
}
