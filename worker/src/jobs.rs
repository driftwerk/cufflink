use cufflink_platform::middleware::request_id;
use cufflink_platform::nats_manager::pump::PumpExit;
use cufflink_platform::repo::deployments::ExecutionContext;
use cufflink_platform::repo::wasm_jobs::WasmJob;
use cufflink_platform::router::jobs::{enqueued_request_id, enqueued_under};
use cufflink_platform::runs::Running;
use cufflink_telemetry::run::RunEvent;
use cufflink_telemetry::GaugeGuard;
use cufflink_types::event::attribute;
use tracing_opentelemetry::OpenTelemetrySpanExt;

pub const KINDS: [&str; 3] = ["sync", "async", "long"];

pub fn span(kind: &'static str, headers: Option<&async_nats::HeaderMap>) -> tracing::Span {
    opened(
        kind,
        headers.and_then(cufflink_platform::telemetry::context_from_nats_headers),
        &request_id::of_message_or_minted(headers),
    )
}

pub fn enqueued(job: &WasmJob) -> tracing::Span {
    opened(
        "long",
        enqueued_under(job),
        &enqueued_request_id(job).map_or_else(request_id::minted, str::to_owned),
    )
}

fn opened(
    kind: &'static str,
    parent: Option<opentelemetry::Context>,
    request_id: &str,
) -> tracing::Span {
    let span = cufflink_telemetry::scopable_span!(
        parent: None,
        "worker_job",
        otel.name = %format!("worker/{kind}"),
        otel.kind = "consumer",
        job.kind = kind,
    );
    span.record(cufflink_telemetry::scope::REQUEST_ID, request_id);
    if let Some(parent) = parent {
        let _ = span.set_parent(parent);
    }
    span
}

pub fn started(
    root: tracing::Span,
    kind: &'static str,
    context: &ExecutionContext,
    schedule: Option<&str>,
) -> Running {
    let event = match schedule {
        Some(name) => {
            let event = RunEvent::scheduled(root);
            event.set(attribute::SCHEDULE_NAME, name.to_owned());
            event
        }
        None => RunEvent::new(root),
    };
    event.set(attribute::JOB_KIND, kind);
    if let Some(commit) = &context.commit_hash {
        event.set(attribute::COMMIT, commit.clone());
    }
    Running::new(event)
}

pub fn record(kind: &'static str, result: &'static str) {
    metrics::counter!("cufflink_worker_jobs_total", "kind" => kind, "result" => result)
        .increment(1);
}

pub fn in_flight(kind: &'static str) -> GaugeGuard {
    GaugeGuard::enter(metrics::gauge!("cufflink_worker_inflight", "kind" => kind))
}

pub fn ended(consumer: &str, exit: PumpExit) -> eyre::Result<()> {
    match exit {
        PumpExit::Stopped | PumpExit::ShuttingDown => Ok(()),
        PumpExit::ConsumerGone => Err(eyre::eyre!("the {consumer} consumer or its stream is gone")),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use tracing_subscriber::registry::LookupSpan;

    #[test]
    fn a_job_starts_its_own_trace_under_its_pump() {
        let roots = tracing::subscriber::with_default(tracing_subscriber::registry(), || {
            let _pump = tracing::info_span!("task", task = "sync_jobs").entered();
            KINDS.map(|kind| {
                span(kind, None)
                    .with_subscriber(|(id, dispatch)| {
                        dispatch
                            .downcast_ref::<tracing_subscriber::Registry>()
                            .and_then(|registry| registry.span(id))
                            .is_some_and(|span| span.parent().is_none())
                    })
                    .unwrap_or(false)
            })
        });
        assert_eq!(roots, [true; 3]);
    }

    pub(crate) fn request_ids(open: impl IntoIterator<Item = tracing::Span>) -> Vec<String> {
        crate::support::exported_by(|| {
            open.into_iter().for_each(|job| {
                let _job = job.entered();
                cufflink_telemetry::Scope::service("acme", "reports", 1)
                    .running(cufflink_telemetry::Kind::Job, "run")
                    .record_on(&tracing::Span::current());
            })
        })
        .spans
        .iter()
        .filter_map(|span| {
            crate::support::span_attribute(span, cufflink_telemetry::scope::REQUEST_ID)
        })
        .collect()
    }

    pub(crate) fn is_minted(id: &str) -> bool {
        uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.hyphenated().to_string() == id)
    }

    #[test]
    fn a_job_runs_under_the_well_formed_request_id_its_message_carries_or_a_minted_one() {
        let carrying = |id: &str| {
            let mut headers = async_nats::HeaderMap::new();
            headers.insert("x-REQUEST-id", id);
            headers
        };
        let (kept, malformed) = (carrying("req-1"), carrying("req 1"));
        let ids = request_ids(
            [Some(&kept), Some(&malformed), None]
                .into_iter()
                .map(|headers| span("sync", headers)),
        );
        assert_eq!(ids.len(), 3, "{ids:?}");
        assert_eq!(ids[0], "req-1");
        assert!(ids[1..].iter().all(|id| is_minted(id)), "{ids:?}");
        assert_ne!(ids[1], ids[2]);
    }

    #[test]
    fn a_consumer_that_is_gone_is_rebuilt_and_a_stopped_one_is_not() {
        assert!(ended("backup", PumpExit::Stopped).is_ok());
        assert!(ended("backup", PumpExit::ShuttingDown).is_ok());
        assert_eq!(
            ended("backup", PumpExit::ConsumerGone)
                .expect_err("gone")
                .to_string(),
            "the backup consumer or its stream is gone"
        );
    }
}
