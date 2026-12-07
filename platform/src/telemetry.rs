pub use cufflink_telemetry::{failing, init, install_metrics, shutdown};

use cufflink_telemetry::run::{Call, RunEvent};
use cufflink_telemetry::Scope;
use cufflink_types::event::attribute;
use std::cell::Cell;
use std::future::Future;
use std::time::Instant;

pub fn record_pool_gauges(state: &crate::AppState) {
    cufflink_db::pool_status_gauges("platform", &state.platform_db);
    for (slug, status) in state.tenant_sessions.pool_statuses() {
        cufflink_db::record_status_gauges(&format!("tenant:{slug}"), &status);
    }
    for (label, status) in state.tenant_sessions.login_pool_statuses() {
        cufflink_db::record_status_gauges(&label, &status);
    }
}

fn is_id_like(segment: &str) -> bool {
    let b = segment.as_bytes();
    let uuid_shaped = b.len() == 36
        && b.iter().enumerate().all(|(i, &c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        });
    uuid_shaped
        || b.len() >= 25
        || (b.len() >= 16 && b.iter().all(|c| c.is_ascii_hexdigit()))
        || (!segment.is_empty() && b.iter().all(|c| c.is_ascii_digit()))
}

fn is_name_safe(segment: &str) -> bool {
    (1..=64).contains(&segment.len())
        && segment
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
}

pub fn span_name_for_path(method: &str, path: &str) -> String {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    match segments.as_slice() {
        ["health"] | ["metrics"] => format!("{} /{}", method, segments[0]),
        ["api", rest @ ..] if rest.iter().all(|s| is_id_like(s) || is_name_safe(s)) => {
            let sanitized: Vec<&str> = segments
                .iter()
                .map(|s| if is_id_like(s) { ":id" } else { *s })
                .collect();
            format!("{} /{}", method, sanitized.join("/"))
        }
        _ => format!("{} unmatched", method),
    }
}

pub(crate) struct Run {
    event: Option<RunEvent>,
    route: Cell<Option<String>>,
}

tokio::task_local! {
    static RUN: Run;
}

/// Runs `request`, the work of a run, of which `event` holds the facts when
/// it is one that leaves a record: the handlers it invokes add to it. Answers
/// the route name a request's handler resolved.
pub(crate) async fn running<T>(
    event: Option<RunEvent>,
    request: impl Future<Output = T>,
) -> (T, Option<String>) {
    RUN.scope(
        Run {
            event,
            route: Cell::new(None),
        },
        async {
            let answer = request.await;
            (answer, RUN.with(|run| run.route.take()))
        },
    )
    .await
}

/// The current task's run event, when it is one that leaves a record.
pub(crate) fn run_event() -> Option<RunEvent> {
    RUN.try_with(|run| run.event.clone()).ok().flatten()
}

/// Awaits `work`, one of the current run's `call`s, and adds its time to the
/// run's tally.
pub(crate) async fn tallied<T>(call: Call, work: impl Future<Output = T>) -> T {
    tallied_on(run_event().as_ref(), call, work).await
}

/// Awaits `work`, one of `event`'s `call`s, and adds its time to the run's
/// tally.
pub(crate) async fn tallied_on<T>(
    event: Option<&RunEvent>,
    call: Call,
    work: impl Future<Output = T>,
) -> T {
    match event {
        Some(event) => {
            let started = Instant::now();
            let answer = work.await;
            event.tally(call, started.elapsed());
            answer
        }
        None => work.await,
    }
}

fn route_name(scope: &Scope, leaf: &str) -> String {
    match &scope.service {
        Some(service) => format!("{}/{service}/{leaf}", scope.tenant),
        None => format!("{}/{leaf}", scope.tenant),
    }
}

/// What a request resolved to: its scope, the leaf its span and metrics are
/// named by, the route template relative to the service, and the commit of
/// the deployment that serves it.
pub struct Resolved<'a> {
    pub scope: &'a Scope,
    pub leaf: &'a str,
    pub route: &'a str,
    pub commit: Option<&'a str>,
}

pub fn resolve(resolved: Resolved<'_>) {
    let Resolved {
        scope,
        leaf,
        route,
        commit,
    } = resolved;
    let name = route_name(scope, leaf);
    let span = tracing::Span::current();
    scope.record_on(&span);
    span.record("otel.name", name.as_str());
    let _ = RUN.try_with(|run| {
        if let Some(event) = &run.event {
            event.set(attribute::HTTP_ROUTE, route.to_owned());
            crate::runs::record_commit(event, commit);
        }
        run.route.set(Some(name));
    });
}

struct HeaderExtractor<'a>(&'a axum::http::HeaderMap);

impl opentelemetry::propagation::Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}

pub fn request_span(
    method: &axum::http::Method,
    path: &str,
    headers: &axum::http::HeaderMap,
) -> tracing::Span {
    let name = span_name_for_path(method.as_str(), path);
    let span = cufflink_telemetry::scopable_span!(
        parent: None,
        "request",
        otel.name = %name,
        otel.kind = "server",
        otel.status_code = tracing::field::Empty,
        http.method = %method,
        url.path = %path,
    );
    if let Some(id) = crate::middleware::request_id::request_id(headers) {
        span.record(cufflink_telemetry::scope::REQUEST_ID, id);
    }
    let parent =
        opentelemetry::global::get_text_map_propagator(|p| p.extract(&HeaderExtractor(headers)));
    {
        use opentelemetry::trace::TraceContextExt;
        let remote = parent.span().span_context().clone();
        if remote.is_valid() && remote.is_sampled() {
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            let _ = span.set_parent(parent);
        }
    }
    span
}

/// What the span of a request that leaves no run event records of it: a run's
/// own event writes the same attributes when it finishes.
pub fn record_response(span: &tracing::Span, method: &'static str, status: axum::http::StatusCode) {
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    span.set_attribute(attribute::HTTP_REQUEST_METHOD, method);
    span.set_attribute(
        attribute::HTTP_RESPONSE_STATUS_CODE,
        i64::from(status.as_u16()),
    );
    if status.is_server_error() {
        span.record("otel.status_code", "ERROR");
    }
}

pub trait Carrier {
    fn holds(&self, name: &str) -> bool;
    fn clear(&mut self, name: &str);
    fn put(&mut self, name: &str, value: &str);
}

impl Carrier for std::collections::HashMap<String, String> {
    fn holds(&self, name: &str) -> bool {
        self.keys().any(|key| key.eq_ignore_ascii_case(name))
    }

    fn clear(&mut self, name: &str) {
        self.retain(|key, _| !key.eq_ignore_ascii_case(name));
    }

    fn put(&mut self, name: &str, value: &str) {
        self.insert(name.to_string(), value.to_string());
    }
}

impl Carrier for axum::http::HeaderMap {
    fn holds(&self, name: &str) -> bool {
        self.contains_key(name)
    }

    fn clear(&mut self, name: &str) {
        self.remove(name);
    }

    fn put(&mut self, name: &str, value: &str) {
        if let (Ok(name), Ok(value)) = (
            axum::http::HeaderName::from_bytes(name.as_bytes()),
            axum::http::HeaderValue::from_str(value),
        ) {
            self.insert(name, value);
        }
    }
}

struct Injecting<'a, C>(&'a mut C);

impl<C: Carrier> opentelemetry::propagation::Injector for Injecting<'_, C> {
    fn set(&mut self, key: &str, value: String) {
        self.0.put(key, &value);
    }
}

const TRACE_HEADERS: [&str; 2] = ["traceparent", "tracestate"];

pub const PROPAGATED_HEADERS: [&str; 3] = [
    TRACE_HEADERS[0],
    TRACE_HEADERS[1],
    crate::middleware::request_id::HEADER,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestId {
    Replace,
    Keep,
}

pub fn inject_current_context(carrier: &mut impl Carrier, guest: GuestId) {
    use crate::middleware::request_id;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    TRACE_HEADERS.iter().for_each(|name| carrier.clear(name));
    let ctx = tracing::Span::current().context();
    opentelemetry::global::get_text_map_propagator(|p| {
        p.inject_context(&ctx, &mut Injecting(carrier))
    });
    if guest == GuestId::Keep && carrier.holds(request_id::HEADER) {
        return;
    }
    carrier.clear(request_id::HEADER);
    if let Some(id) = cufflink_telemetry::scope::current_request_id() {
        carrier.put(request_id::NAME, &id);
    }
}

pub fn context_from_map(
    headers: &std::collections::HashMap<String, String>,
) -> Option<opentelemetry::Context> {
    struct MapExtractor<'a>(&'a std::collections::HashMap<String, String>);
    impl opentelemetry::propagation::Extractor for MapExtractor<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key).map(|s| s.as_str())
        }
        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(|k| k.as_str()).collect()
        }
    }
    let ctx = opentelemetry::global::get_text_map_propagator(|p| p.extract(&MapExtractor(headers)));
    use opentelemetry::trace::TraceContextExt;
    let remote = ctx.span().span_context().clone();
    (remote.is_valid() && remote.is_sampled()).then_some(ctx)
}

pub fn context_from_nats_headers(
    headers: &async_nats::HeaderMap,
) -> Option<opentelemetry::Context> {
    let carrier: std::collections::HashMap<String, String> = headers
        .iter()
        .filter_map(|(k, vs)| {
            vs.first()
                .map(|v| (k.to_string().to_lowercase(), v.to_string()))
        })
        .collect();
    context_from_map(&carrier)
}

pub fn continuing(span: tracing::Span, headers: Option<&async_nats::HeaderMap>) -> tracing::Span {
    if let Some(parent) = headers.and_then(context_from_nats_headers) {
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        let _ = span.set_parent(parent);
    }
    span
}

pub fn linked(span: tracing::Span, headers: Option<&async_nats::HeaderMap>) -> tracing::Span {
    if let Some(carried) = headers.and_then(context_from_nats_headers) {
        use opentelemetry::trace::TraceContextExt;
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        span.add_link(carried.span().span_context().clone());
    }
    span
}

pub fn traced_nats_headers() -> async_nats::HeaderMap {
    let mut carrier = std::collections::HashMap::new();
    inject_current_context(&mut carrier, GuestId::Replace);
    let mut headers = async_nats::HeaderMap::new();
    for (k, v) in &carrier {
        headers.insert(k.as_str(), v.as_str());
    }
    headers
}

#[cfg(test)]
#[path = "../../telemetry/tests/support/mod.rs"]
pub(crate) mod support;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_span_continues_the_trace_its_headers_carry_and_starts_one_without() {
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let trace = "0af7651916cd43dd8448eb211c80319c";
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(
            "traceparent",
            format!("00-{trace}-00f067aa0ba902b7-01").as_str(),
        );
        let exported = support::exported_by(|| {
            drop(continuing(
                tracing::info_span!(parent: None, "carried"),
                Some(&headers),
            ));
            drop(continuing(tracing::info_span!(parent: None, "bare"), None));
        });
        assert_eq!(
            exported.span("carried").span_context.trace_id().to_string(),
            trace
        );
        assert_ne!(
            exported.span("bare").span_context.trace_id().to_string(),
            trace
        );
        assert_eq!(
            exported.span("bare").parent_span_id,
            opentelemetry::trace::SpanId::INVALID
        );
    }

    fn map(pairs: &[(&str, &str)]) -> std::collections::HashMap<String, String> {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    fn header_map(pairs: &[(&'static str, &'static str)]) -> axum::http::HeaderMap {
        pairs
            .iter()
            .map(|(name, value)| {
                (
                    axum::http::HeaderName::from_static(name),
                    axum::http::HeaderValue::from_static(value),
                )
            })
            .collect()
    }

    fn injected<C: Carrier>(mut carrier: C, guest: GuestId) -> C {
        inject_current_context(&mut carrier, guest);
        TRACE_HEADERS.iter().for_each(|name| carrier.clear(name));
        carrier
    }

    #[test]
    fn a_hop_carries_the_request_id_of_its_scope_and_a_fetch_keeps_a_guests_own() {
        let mut seen = None;
        support::exported_by(|| {
            let scope = Scope::tenant("acme").with_request_id("req-1");
            let _run = cufflink_telemetry::scoped_span!(parent: None, "request", scope).entered();
            seen = Some((
                injected(
                    map(&[
                        ("X-REQUEST-ID", "forged"),
                        ("x-request-id", "forged"),
                        ("x-source", "a"),
                    ]),
                    GuestId::Replace,
                ),
                injected(map(&[("x-Request-ID", "guest-1")]), GuestId::Keep),
                injected(map(&[]), GuestId::Keep),
                injected(header_map(&[("x-request-id", "forged")]), GuestId::Replace),
                injected(header_map(&[("x-request-id", "guest-2")]), GuestId::Keep),
                traced_nats_headers(),
            ));
        });
        let (replaced, kept, bare, replaced_headers, kept_headers, nats) = seen.expect("ran");
        assert_eq!(
            replaced,
            map(&[("X-Request-Id", "req-1"), ("x-source", "a")])
        );
        assert_eq!(kept, map(&[("x-Request-ID", "guest-1")]));
        assert_eq!(bare, map(&[("X-Request-Id", "req-1")]));
        assert_eq!(replaced_headers, header_map(&[("x-request-id", "req-1")]));
        assert_eq!(kept_headers, header_map(&[("x-request-id", "guest-2")]));
        assert_eq!(
            nats.get("X-Request-Id").map(|value| value.as_str()),
            Some("req-1")
        );
    }

    #[test]
    fn outside_a_scope_a_hop_writes_no_id_and_a_platform_hop_still_drops_a_guests() {
        assert_eq!(
            injected(map(&[("X-Request-Id", "forged")]), GuestId::Replace),
            map(&[])
        );
        assert_eq!(
            injected(map(&[("X-Request-Id", "guest-1")]), GuestId::Keep),
            map(&[("X-Request-Id", "guest-1")])
        );
        assert!(traced_nats_headers().get("X-Request-Id").is_none());
        let mut guests = map(&[("Traceparent", "00-1-2-01"), ("TraceState", "a=1")]);
        inject_current_context(&mut guests, GuestId::Keep);
        assert_eq!(guests, map(&[]));
    }

    #[test]
    fn a_hop_replaces_a_guests_trace_headers_on_either_carrier_and_carries_an_unscoped_id() {
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let guests = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let mut seen = None;
        let exported = support::exported_by(|| {
            let request = cufflink_telemetry::scopable_span!(parent: None, "request").entered();
            request.record(cufflink_telemetry::scope::REQUEST_ID, "req-1");
            let mut pairs = map(&[
                ("Traceparent", guests),
                ("TraceState", "vendor=1"),
                ("x-request-id", "forged"),
            ]);
            inject_current_context(&mut pairs, GuestId::Replace);
            let mut headers = header_map(&[
                ("traceparent", guests),
                ("tracestate", "vendor=1"),
                ("x-request-id", "guest-1"),
            ]);
            inject_current_context(&mut headers, GuestId::Keep);
            seen = Some((pairs, headers));
        });
        let (pairs, headers) = seen.expect("ran");
        let ours = format!(
            "00-{}-{}-01",
            exported.span("request").span_context.trace_id(),
            exported.span("request").span_context.span_id()
        );
        assert_eq!(
            pairs,
            map(&[
                ("traceparent", &ours),
                ("tracestate", ""),
                ("X-Request-Id", "req-1")
            ])
        );
        assert_eq!(headers.len(), 3, "{headers:?}");
        assert_eq!(headers["traceparent"], ours.as_str());
        assert_eq!(headers["tracestate"], "");
        assert_eq!(headers["x-request-id"], "guest-1");
    }

    #[test]
    fn a_linked_span_starts_its_own_trace_and_links_the_one_its_headers_carry() {
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let (trace, span) = ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7");
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("traceparent", format!("00-{trace}-{span}-01").as_str());
        let exported = support::exported_by(|| {
            drop(linked(
                tracing::info_span!(parent: None, "carried"),
                Some(&headers),
            ));
            drop(linked(tracing::info_span!(parent: None, "bare"), None));
        });
        let carried = exported.span("carried");
        assert_ne!(carried.span_context.trace_id().to_string(), trace);
        assert_eq!(
            carried.parent_span_id,
            opentelemetry::trace::SpanId::INVALID
        );
        let links: Vec<(String, String)> = carried
            .links
            .iter()
            .map(|link| {
                (
                    link.span_context.trace_id().to_string(),
                    link.span_context.span_id().to_string(),
                )
            })
            .collect();
        assert_eq!(links, [(trace.to_string(), span.to_string())]);
        assert!(exported.span("bare").links.is_empty());
    }

    #[test]
    fn api_paths_keep_method_and_collapse_ids() {
        assert_eq!(
            span_name_for_path("GET", "/api/services/12345/logs"),
            "GET /api/services/:id/logs"
        );
        assert_eq!(span_name_for_path("GET", "/health"), "GET /health");
    }

    #[test]
    fn nothing_under_svc_is_named_from_its_path() {
        for path in [
            "/svc/default/orders-service/_fn/handle_update_status",
            "/svc/default/stock-service/items",
            "/svc/default/stock-service/items/97c9e5c1-3f4a-4d0f-a53a-2273c4be3aad",
            "/svc/default/stock-service/_meta/health",
            "/svc/default/_jobs/97c9e5c1-3f4a-4d0f-a53a-2273c4be3aad",
            "/svc/default",
            "/svc",
        ] {
            assert_eq!(span_name_for_path("POST", path), "POST unmatched", "{path}");
        }
    }

    #[test]
    fn a_resolved_request_is_named_by_its_scope_and_leaf() {
        let service = Scope::service("acme", "notes", 3);
        assert_eq!(route_name(&service, "list_notes"), "acme/notes/list_notes");
        assert_eq!(
            route_name(&service, "_meta/health"),
            "acme/notes/_meta/health"
        );
        assert_eq!(route_name(&Scope::tenant("acme"), "_jobs"), "acme/_jobs");
    }

    #[tokio::test]
    async fn the_route_a_handler_resolves_is_answered_beside_its_response() {
        fn resolved(scope: &Scope) -> Resolved<'_> {
            Resolved {
                scope,
                leaf: "notes",
                route: "/notes",
                commit: None,
            }
        }
        let (answer, route) = running(None, async {
            resolve(resolved(&Scope::service("acme", "notes", 3)));
            404
        })
        .await;
        assert_eq!((answer, route.as_deref()), (404, Some("acme/notes/notes")));

        let (answer, route) = running(None, async { 429 }).await;
        assert_eq!((answer, route), (429, None));

        resolve(resolved(&Scope::tenant("acme")));
        assert!(run_event().is_none());
    }

    #[test]
    fn junk_paths_collapse_to_unmatched() {
        assert_eq!(span_name_for_path("GET", ""), "GET unmatched");
        assert_eq!(
            span_name_for_path("GET", "/wp-admin/setup.php%00"),
            "GET unmatched"
        );
        assert_eq!(
            span_name_for_path("GET", &format!("/svc/{}/svc/_fn/x", "a".repeat(80))),
            "GET unmatched"
        );
        assert_eq!(
            span_name_for_path("GET", "/api/services/../../etc%2fpasswd"),
            "GET unmatched"
        );
    }

    #[test]
    fn id_like_covers_common_identifier_shapes() {
        assert!(is_id_like("97c9e5c1-3f4a-4d0f-a53a-2273c4be3aad"));
        assert!(is_id_like("12345"));
        assert!(is_id_like("01ARZ3NDEKTSV4RRFFQ69G5FAV"));
        assert!(is_id_like("deadbeefcafebabe0123"));
        assert!(!is_id_like("items"));
        assert!(!is_id_like("handle_update_status"));
    }

    fn traceparent_map(header: &str) -> std::collections::HashMap<String, String> {
        std::collections::HashMap::from([("traceparent".to_string(), header.to_string())])
    }

    #[test]
    fn context_from_map_accepts_only_valid_sampled_parents() {
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let valid = "00-97c9e5c13f4a4d0fa53a2273c4be3aad-00f067aa0ba902b7-01";
        assert!(context_from_map(&traceparent_map(valid)).is_some());
        let unsampled = "00-97c9e5c13f4a4d0fa53a2273c4be3aad-00f067aa0ba902b7-00";
        assert!(context_from_map(&traceparent_map(unsampled)).is_none());
        let all_zero = "00-00000000000000000000000000000000-0000000000000000-01";
        assert!(context_from_map(&traceparent_map(all_zero)).is_none());
        assert!(context_from_map(&traceparent_map("garbage")).is_none());
        assert!(context_from_map(&std::collections::HashMap::new()).is_none());
    }

    #[test]
    fn inject_extract_round_trip_preserves_trace_identity() {
        use opentelemetry::trace::{
            SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
        };
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let remote = SpanContext::new(
            TraceId::from_hex("97c9e5c13f4a4d0fa53a2273c4be3aad").unwrap(),
            SpanId::from_hex("00f067aa0ba902b7").unwrap(),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let ctx = opentelemetry::Context::new().with_remote_span_context(remote.clone());
        let mut carrier = std::collections::HashMap::new();
        opentelemetry::global::get_text_map_propagator(|p| {
            p.inject_context(&ctx, &mut Injecting(&mut carrier))
        });
        let round_tripped = context_from_map(&carrier).expect("valid context survives");
        assert_eq!(
            round_tripped.span().span_context().trace_id(),
            remote.trace_id()
        );
    }
}
