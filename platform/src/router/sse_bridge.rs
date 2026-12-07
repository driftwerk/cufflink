use crate::errors::{PlatformError, PlatformResult};
use crate::nats_manager::subjects::{resolve_subject, subject_covers};
use crate::registry::{RegisteredService, ServiceIdentity};
use crate::router::custom::{execute, Execution};
use crate::router::sse::SseSlot;
use crate::router::{charged_guest_text, request_refused};
use crate::runs::{Ended, Running, Settlement};
use crate::wasm_runtime::budget::{ChargedJson, Hold, STEP};
use crate::wasm_runtime::{Class, CompiledModule, GuestOutput, InvocationKind};
use crate::AppState;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use cufflink_telemetry::run::{ErrorClass, Failure, RunEnd, RunEvent};
use cufflink_telemetry::{scoped_span, Kind};
use cufflink_types::host::request::GuestRequest;
use cufflink_types::SseRouteDef;
use futures_util::{FutureExt, StreamExt};
use serde_json::{json, Map, Value};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tracing::Instrument;

const MAX_BUFFERED: usize = 1000;
const MAX_RETAINED_BYTES: usize = STEP;
const MAX_STATE_BYTES: usize = 64 * 1024;
const REDUCER_BUDGET: Duration = Duration::from_secs(5);
const TIMEOUT_SECS: std::ops::RangeInclusive<u64> = 1..=3600;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SseEvent {
    event: Option<String>,
    data: String,
    id: Option<String>,
}

impl SseEvent {
    fn parse(value: &Value) -> Result<Self, String> {
        let field = |key: &str| match &value[key] {
            Value::Null => Ok(None),
            Value::String(text) if !text.contains(['\r', '\n', '\0']) => Ok(Some(text.clone())),
            _ => Err(format!("event {key}")),
        };
        Ok(Self {
            event: field("event")?,
            data: match &value["data"] {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            },
            id: field("id")?,
        })
    }

    fn bytes(&self) -> usize {
        let field = |field: &Option<String>| field.as_ref().map_or(0, String::len);
        std::mem::size_of::<Self>() + self.data.len() + field(&self.event) + field(&self.id)
    }

    fn data_only(data: String) -> Self {
        Self {
            event: None,
            data,
            id: None,
        }
    }

    fn render(&self) -> Event {
        let event = Event::default().data(&self.data);
        let event = match &self.event {
            Some(name) => event.event(name),
            None => event,
        };
        match &self.id {
            Some(id) => event.id(id),
            None => event,
        }
    }
}

fn bytes_of(events: &[SseEvent]) -> usize {
    events.iter().map(SseEvent::bytes).sum()
}

fn events(value: &Value) -> Result<Vec<SseEvent>, String> {
    match value {
        Value::Null => Ok(Vec::new()),
        Value::Array(events) => events.iter().map(SseEvent::parse).collect(),
        _ => Err("events".into()),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SseSpec {
    initial: Vec<SseEvent>,
    state: Value,
    keep_alive: Duration,
    ping: Option<(Duration, SseEvent)>,
    timeout: Duration,
}

impl SseSpec {
    pub(crate) fn parse(value: &Value) -> Result<Self, String> {
        let secs = |value: &Value, key: &str| {
            value[key]
                .as_u64()
                .filter(|secs| TIMEOUT_SECS.contains(secs))
                .map(Duration::from_secs)
                .ok_or_else(|| format!("__sse.{key}"))
        };
        let ping = match &value["ping"] {
            Value::Null => None,
            ping => Some((
                secs(ping, "interval_secs")?,
                SseEvent::parse(&ping["event"])?,
            )),
        };
        Ok(Self {
            initial: events(&value["initial"])?,
            state: value["state"].clone(),
            keep_alive: secs(value, "keep_alive_secs")?,
            ping,
            timeout: secs(value, "timeout_secs")?,
        })
    }

    pub(crate) fn retained(&self) -> usize {
        let ping = self.ping.as_ref().map_or(0, |(_, event)| event.bytes());
        2 * bytes_of(&self.initial) + ping + ChargedJson::tree_bytes(&self.state)
    }

    pub(crate) fn fits_a_stream(&self) -> bool {
        self.retained() <= MAX_RETAINED_BYTES && state_fits(&self.state)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Schedule {
    deadline: Instant,
    ping: Option<(Duration, Instant)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tick {
    Ping,
    Timeout,
}

impl Schedule {
    fn new(start: Instant, timeout: Duration, ping: Option<Duration>) -> Self {
        Self {
            deadline: start + timeout,
            ping: ping.map(|every| (every, start + every)),
        }
    }

    fn next(&self) -> (Instant, Tick) {
        match self.ping {
            Some((_, at)) if at < self.deadline => (at, Tick::Ping),
            _ => (self.deadline, Tick::Timeout),
        }
    }

    fn pinged(self) -> Self {
        Self {
            ping: self.ping.map(|(every, at)| (every, at + every)),
            ..self
        }
    }
}

pub(crate) struct Bridge {
    subscriber: async_nats::Subscriber,
    slot: SseSlot,
}

pub(crate) async fn open(
    state: &AppState,
    sse: &SseRouteDef,
    service: &RegisteredService,
    params: &[(String, String)],
    principal: String,
) -> PlatformResult<Bridge> {
    let subject = sse
        .resolve(&service.tenant_slug, params)
        .map_err(|e| PlatformError::BadRequest(e.to_string()))?;
    if !readable(state, service, &subject).await {
        metrics::counter!("cufflink_sse_rejected_total", "reason" => "subject").increment(1);
        return Err(PlatformError::Forbidden(
            "This stream reads another service's events, which its manifest does not subscribe to"
                .into(),
        ));
    }
    let slot = state.sse_limiter.acquire(principal).ok_or_else(|| {
        metrics::counter!("cufflink_sse_rejected_total", "reason" => "cap").increment(1);
        PlatformError::TooManyRequests("Too many open streams for this principal".into())
    })?;
    let subscriber = state
        .nats
        .subscribe(subject)
        .await
        .map_err(|e| PlatformError::Internal(format!("Failed to subscribe to NATS: {e}")))?;
    Ok(Bridge { subscriber, slot })
}

async fn readable(state: &AppState, service: &RegisteredService, subject: &str) -> bool {
    let named = subject.split('.').nth(2).unwrap_or_default();
    named == service.name
        || state
            .registry
            .get_by_slug(&service.tenant_slug, named)
            .await
            .is_none()
        || service.manifest.subscriptions.iter().any(|subscription| {
            subject_covers(
                &resolve_subject(&subscription.subject, &service.tenant_slug),
                subject,
            )
        })
}

pub(crate) struct Reducer {
    pub state: Arc<AppState>,
    pub compiled: Arc<CompiledModule>,
    pub handler: String,
    pub service: Arc<RegisteredService>,
    pub context: ReducerContext,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ReducerContext {
    auth: Option<Value>,
    posture: Option<Value>,
    caller: Option<Value>,
}

impl ReducerContext {
    pub(crate) fn of(request: &Value) -> Self {
        let key = |key: &str| request.get(key).cloned();
        Self {
            auth: key("auth"),
            posture: key("posture"),
            caller: key("caller"),
        }
    }

    fn request(
        &self,
        service: &ServiceIdentity,
        handler: &str,
        state: &Value,
        message: Value,
    ) -> GuestRequest {
        GuestRequest {
            method: SseRouteDef::REDUCER_METHOD.to_string(),
            handler: handler.to_string(),
            headers: Some(Map::new()),
            body: json!({"state": state, "message": message}),
            body_raw_b64: Some(String::new()),
            tenant: service.tenant_slug.clone(),
            service: service.service_name.clone(),
            auth: self.auth.clone(),
            posture: self.posture.clone(),
            caller: self.caller.clone(),
            ..GuestRequest::default()
        }
    }
}

#[derive(Debug, PartialEq)]
struct Reduction {
    events: Vec<SseEvent>,
    state: Value,
    close: bool,
}

impl Reduction {
    fn read(output: GuestOutput) -> Result<(Self, Hold), String> {
        let GuestOutput { text, mut hold } = output;
        let value = ChargedJson::parse(text.as_bytes(), &mut hold)
            .map_err(|e| e.to_string())?
            .value;
        drop(text);
        let reduction = Self::of(value)?;
        hold.shrink_to(bytes_of(&reduction.events));
        hold.delivered();
        Ok((reduction, hold))
    }

    fn of(value: Value) -> Result<Self, String> {
        if let Some(status) = value.get("__status") {
            return Err(status.as_u64().map_or_else(
                || "the reducer answered an invalid status".to_string(),
                |status| format!("the reducer answered {status}"),
            ));
        }
        Ok(Self {
            events: events(&value["events"])?,
            state: value["state"].clone(),
            close: value["close"].as_bool().unwrap_or(false),
        })
    }
}

impl Reducer {
    async fn reduce(
        &self,
        identity: &ServiceIdentity,
        state: &Value,
        message: &async_nats::Message,
    ) -> Result<(Reduction, Hold), Unreduced> {
        let mut held = self
            .state
            .wasm_engine
            .as_ref()
            .map_or_else(Hold::none, |engine| {
                engine.hold(
                    identity,
                    Class::Interactive,
                    &self.handler,
                    InvocationKind::SseReducer,
                )
            });
        let request = request_text(
            &self.state,
            &self
                .context
                .request(identity, &self.handler, state, message_json(message)),
            &mut held,
        )?;
        let output = execute(
            &self.state,
            Execution {
                service: &self.service,
                handler: &self.handler,
                compiled: self.compiled.clone(),
                request,
                kind: InvocationKind::SseReducer,
                budget: REDUCER_BUDGET,
                class: Class::Interactive,
                admission: None,
            },
        )
        .await
        .map_err(|error| Unreduced::stopped(&error, self.state.shutdown.hard_deadline_reached()))?;
        drop(held);
        Reduction::read(output).map_err(Unreduced::Failed)
    }
}

/// Why a reduction left no state: the platform stopped it, or it failed.
#[derive(Debug)]
enum Unreduced {
    Stopped { ended: Ended, reason: String },
    Failed(String),
}

impl Unreduced {
    fn stopped(error: &PlatformError, at_hard_deadline: bool) -> Self {
        Self::Stopped {
            ended: Ended::errored(error, at_hard_deadline),
            reason: error.to_string(),
        }
    }
}

/// A reducer's request, charged to its hold: one the budget has no room for
/// is refused as a guest's request is, before the reducer runs.
fn request_text(
    state: &AppState,
    request: &GuestRequest,
    held: &mut Hold,
) -> Result<String, Unreduced> {
    charged_guest_text(request, held).map_err(|error| {
        Unreduced::stopped(
            &request_refused(state, "WASM", error),
            state.shutdown.hard_deadline_reached(),
        )
    })
}

impl std::fmt::Display for Unreduced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stopped { reason, .. } | Self::Failed(reason) => f.write_str(reason),
        }
    }
}

fn message_json(message: &async_nats::Message) -> Value {
    let headers: Map<String, Value> = message
        .headers
        .iter()
        .flat_map(|headers| headers.iter())
        .filter_map(|(name, values)| {
            values
                .first()
                .map(|value| (name.to_string(), Value::String(value.to_string())))
        })
        .collect();
    json!({
        "subject": message.subject.as_str(),
        "data": payload(message),
        "headers": headers,
    })
}

fn payload(message: &async_nats::Message) -> Value {
    serde_json::from_slice(&message.payload)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&message.payload).into_owned()))
}

fn overflowed(buffered: usize) -> bool {
    buffered > MAX_BUFFERED
}

fn state_fits(state: &Value) -> bool {
    ChargedJson::measure(state) <= MAX_STATE_BYTES
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Closed {
    Client,
    Timeout,
    Reducer,
    Shutdown,
    Overflow,
    SubscriptionEnded,
}

impl Closed {
    fn label(self) -> &'static str {
        match self {
            Closed::Client => "client",
            Closed::Timeout => "timeout",
            Closed::Reducer => "reducer",
            Closed::Shutdown => "shutdown",
            Closed::Overflow => "overflow",
            Closed::SubscriptionEnded => "subscription_ended",
        }
    }
}

fn counted(result: &'static str) {
    metrics::counter!("cufflink_sse_bridge_events_total", "result" => result).increment(1);
}

struct Active;

impl Active {
    fn enter() -> Self {
        metrics::gauge!("cufflink_sse_bridge_streams_active").increment(1.0);
        Active
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        metrics::gauge!("cufflink_sse_bridge_streams_active").decrement(1.0);
    }
}

type Sender = mpsc::Sender<(Event, Arc<Hold>)>;

impl Bridge {
    pub(crate) fn stream(
        self,
        spec: SseSpec,
        reducer: Option<Reducer>,
        state: &AppState,
    ) -> Response {
        let Bridge {
            mut subscriber,
            slot,
        } = self;
        let buffered: Vec<async_nats::Message> =
            std::iter::from_fn(|| subscriber.next().now_or_never().flatten())
                .take(MAX_BUFFERED + 1)
                .collect();
        let keep_alive = spec.keep_alive;
        let (tx, rx) = mpsc::channel(32);
        let shutdown = state.shutdown.token();
        state.shutdown.spawn_loop("sse_bridge", async move {
            let _slot = slot;
            let _active = Active::enter();
            let closed = run(subscriber, buffered, spec, reducer, &tx, shutdown).await;
            metrics::counter!("cufflink_sse_bridge_closed_total", "reason" => closed.label())
                .increment(1);
        });
        let events = ReceiverStream::new(rx).map(|(event, _charge)| Ok::<_, Infallible>(event));
        Sse::new(events)
            .keep_alive(KeepAlive::new().interval(keep_alive))
            .into_response()
    }
}

async fn run(
    mut subscriber: async_nats::Subscriber,
    buffered: Vec<async_nats::Message>,
    spec: SseSpec,
    reducer: Option<Reducer>,
    tx: &Sender,
    shutdown: tokio_util::sync::CancellationToken,
) -> Closed {
    if !send_all(tx, &spec.initial, &uncharged()).await {
        return Closed::Client;
    }
    if overflowed(buffered.len()) {
        return overflow(buffered.len());
    }
    let mut delivery = Delivery {
        state: spec.state,
        reducer,
    };
    for message in &buffered {
        if let Some(closed) = delivery.deliver(message, tx).await {
            return closed;
        }
    }
    let mut schedule = Schedule::new(
        Instant::now(),
        spec.timeout,
        spec.ping.as_ref().map(|(every, _)| *every),
    );
    loop {
        let (at, tick) = schedule.next();
        tokio::select! {
            _ = tx.closed() => return Closed::Client,
            _ = shutdown.cancelled() => return Closed::Shutdown,
            _ = tokio::time::sleep_until(at) => match (tick, &spec.ping) {
                (Tick::Ping, Some((_, event))) => {
                    if !send_all(tx, std::slice::from_ref(event), &uncharged()).await {
                        return Closed::Client;
                    }
                    schedule = schedule.pinged();
                }
                _ => return Closed::Timeout,
            },
            next = subscriber.next() => match next {
                Some(message) => {
                    if let Some(closed) = delivery.deliver(&message, tx).await {
                        return closed;
                    }
                }
                None => return Closed::SubscriptionEnded,
            },
        }
    }
}

fn overflow(buffered: usize) -> Closed {
    crate::telemetry::failing(&close_span(Closed::Overflow), || {
        tracing::warn!(
            buffered,
            "Event stream closed: more messages arrived while its handler ran than can be buffered"
        )
    });
    (0..buffered).for_each(|_| counted("dropped"));
    Closed::Overflow
}

fn close_span(closed: Closed) -> tracing::Span {
    tracing::info_span!(
        parent: None,
        "sse_close",
        reason = closed.label(),
        otel.status_code = tracing::field::Empty,
    )
}

fn uncharged() -> Arc<Hold> {
    Arc::new(Hold::none())
}

async fn send_all(tx: &Sender, events: &[SseEvent], charge: &Arc<Hold>) -> bool {
    for event in events {
        if tx.send((event.render(), Arc::clone(charge))).await.is_err() {
            return false;
        }
    }
    true
}

struct Delivery {
    state: Value,
    reducer: Option<Reducer>,
}

impl Delivery {
    async fn deliver(&mut self, message: &async_nats::Message, tx: &Sender) -> Option<Closed> {
        let Some(reducer) = &self.reducer else {
            counted("forwarded");
            let event = SseEvent::data_only(String::from_utf8_lossy(&message.payload).into_owned());
            return (!send_all(tx, &[event], &uncharged()).await).then_some(Closed::Client);
        };
        let identity = reducer.service.identity();
        let span = reduction_span(&identity, &reducer.handler, message);
        let run = reduction_run(&span);
        let (reduction, _) = crate::telemetry::running(
            Some(run.event().clone()),
            reducer
                .reduce(&identity, &self.state, message)
                .instrument(span.clone()),
        )
        .await;
        let Reduced {
            events,
            hold,
            closed,
        } = settled(&reducer.handler, &span, run, &mut self.state, reduction)?;
        drop(span);
        if !send_all(tx, &events, &Arc::new(hold)).await {
            return Some(Closed::Client);
        }
        closed
    }
}

fn reduction_span(
    identity: &ServiceIdentity,
    handler: &str,
    message: &async_nats::Message,
) -> tracing::Span {
    crate::telemetry::linked(
        scoped_span!(
            parent: None,
            "sse_event",
            identity
                .scope(None)
                .running(Kind::SseReducer, handler)
                .with_request_id(crate::middleware::request_id::of_message_or_minted(
                    message.headers.as_ref()
                )),
            otel.name = %format!("{}/{}/{}", identity.tenant_slug, identity.service_name, handler),
            otel.kind = "consumer",
            otel.status_code = tracing::field::Empty,
            messaging.subject = %message.subject,
        ),
        message.headers.as_ref(),
    )
}

fn reduction_run(span: &tracing::Span) -> Running {
    Running::abandoned_as(RunEvent::new(span.clone()), RunEnd::Reduced)
}

struct Reduced {
    events: Vec<SseEvent>,
    hold: Hold,
    closed: Option<Closed>,
}

fn failed(run: Running, class: ErrorClass, message: String) {
    run.finish(RunEnd::Failed(Failure { class, message }));
}

fn settled(
    handler: &str,
    span: &tracing::Span,
    run: Running,
    state: &mut Value,
    reduction: Result<(Reduction, Hold), Unreduced>,
) -> Option<Reduced> {
    match reduction {
        Ok((
            Reduction {
                events,
                state: next,
                close,
            },
            hold,
        )) => {
            counted("reduced");
            let closed = if state_fits(&next) {
                run.finish(RunEnd::Reduced);
                *state = next;
                close.then_some(Closed::Reducer)
            } else {
                span.in_scope(|| {
                    tracing::warn!(
                        handler,
                        "Event stream closed: the reducer's state is over {MAX_STATE_BYTES} bytes"
                    )
                });
                failed(
                    run,
                    ErrorClass::StateOverLimit,
                    format!("the reducer's state is over {MAX_STATE_BYTES} bytes"),
                );
                Some(Closed::Reducer)
            };
            Some(Reduced {
                events,
                hold,
                closed,
            })
        }
        Err(error) => {
            counted("reducer_error");
            span.in_scope(
                || tracing::warn!(handler, %error, "Event-stream reducer failed; message dropped"),
            );
            match error {
                Unreduced::Stopped { ended, .. } => {
                    run.finish(ended.end(Settlement::Settled));
                }
                Unreduced::Failed(_) => failed(
                    run,
                    ErrorClass::ReducerFailed,
                    "the reducer failed; its message is dropped".to_owned(),
                ),
            }
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wasm_runtime::budget::testing::{self, MIB};

    fn parsed(raw: &str) -> Result<Reduction, String> {
        Reduction::read(GuestOutput {
            text: raw.to_string(),
            hold: Hold::none(),
        })
        .map(|(reduction, _)| reduction)
    }

    #[tokio::test]
    async fn a_reduction_holds_only_its_events_and_no_room() {
        let (ledger, mut hold) = testing::hold(64 * MIB);
        let text = json!({"events": [{"data": "x".repeat(4096)}], "state": {"a": 1}}).to_string();
        hold.force(text.len());
        hold.make_room(|| 8 * MIB).await;
        assert!(ledger.delivering() > 0);
        let (reduction, hold) = Reduction::read(GuestOutput { text, hold }).expect("reads");
        assert_eq!(ledger.delivering(), 0);
        assert_eq!(ledger.in_use(), bytes_of(&reduction.events));
        drop(hold);
        assert_eq!(ledger.in_use(), 0);
    }

    #[tokio::test]
    async fn a_queued_event_stays_charged_until_it_is_read() {
        let (ledger, mut hold) = testing::hold(64 * MIB);
        hold.force(MIB);
        let (tx, mut rx) = mpsc::channel(4);
        let events = [
            SseEvent::data_only("a".into()),
            SseEvent::data_only("b".into()),
        ];
        assert!(send_all(&tx, &events, &Arc::new(hold)).await);
        assert_eq!(ledger.in_use(), MIB);
        drop(rx.recv().await);
        assert_eq!(ledger.in_use(), MIB, "one is still queued");
        drop(rx.recv().await);
        assert_eq!(ledger.in_use(), 0);
    }

    #[test]
    fn a_stream_may_hold_a_small_opening() {
        let spec = |initial: usize, state: Value| {
            SseSpec::parse(&json!({
                "initial": [{"data": "x".repeat(initial)}],
                "state": state,
                "keep_alive_secs": 15,
                "timeout_secs": 60,
            }))
            .expect("parses")
        };
        let filler = bytes_of(&[SseEvent::data_only(String::new())]);
        let at_limit = (MAX_RETAINED_BYTES - 2 * filler) / 2;
        assert!(spec(at_limit, Value::Null).fits_a_stream());
        assert!(!spec(at_limit + 1, Value::Null).fits_a_stream());
        assert!(!spec(1, json!("x".repeat(MAX_STATE_BYTES))).fits_a_stream());
        assert!(spec(1, json!("x".repeat(MAX_STATE_BYTES - 2))).fits_a_stream());
        let dense = json!(vec![json!(0); 32 * 1024 - 1]);
        assert!(state_fits(&dense));
        assert!(
            !spec(1, dense).fits_a_stream(),
            "what it retains is measured, not its text"
        );
    }

    #[test]
    fn a_reduction_carries_the_principal_of_its_route() {
        let service = ServiceIdentity {
            tenant_id: uuid::Uuid::nil(),
            tenant_slug: "acme".into(),
            service_id: uuid::Uuid::nil(),
            service_name: "books".into(),
            schema: "books".into(),
        };
        let message = json!({"subject": "dw.acme.books.created", "data": {"id": 7}, "headers": {}});
        let route = json!({
            "method": "GET",
            "handler": "stream",
            "auth": {"sub": "u-1"},
            "posture": null,
            "caller": {"service": "pricing", "on_behalf_of": null, "depth": 1},
            "client_ip": "203.0.113.7",
        });
        assert_eq!(
            ReducerContext::of(&route)
                .request(&service, "reduce", &json!({"seen": 1}), message.clone())
                .to_value()
                .expect("request"),
            json!({
                "method": SseRouteDef::REDUCER_METHOD,
                "handler": "reduce",
                "headers": {},
                "body": {"state": {"seen": 1}, "message": message},
                "body_raw_b64": "",
                "tenant": "acme",
                "service": "books",
                "auth": {"sub": "u-1"},
                "posture": null,
                "caller": {"service": "pricing", "on_behalf_of": null, "depth": 1},
            })
        );
        assert_eq!(
            crate::router::guest_text(&ReducerContext::of(&route).request(
                &service,
                "reduce",
                &json!({"seen": 1}),
                message.clone()
            ))
            .expect("text"),
            r#"{"auth":{"sub":"u-1"},"body":{"message":{"data":{"id":7},"headers":{},"subject":"dw.acme.books.created"},"state":{"seen":1}},"body_raw_b64":"","caller":{"depth":1,"on_behalf_of":null,"service":"pricing"},"handler":"reduce","headers":{},"method":"SSE_EVENT","posture":null,"service":"books","tenant":"acme"}"#,
            "the bytes a reducer always read"
        );
        assert_eq!(
            ReducerContext::of(&json!({"method": "GET"}))
                .request(&service, "reduce", &Value::Null, Value::Null)
                .to_value()
                .expect("request"),
            json!({
                "method": SseRouteDef::REDUCER_METHOD,
                "handler": "reduce",
                "headers": {},
                "body": {"state": null, "message": null},
                "body_raw_b64": "",
                "tenant": "acme",
                "service": "books",
            })
        );
    }

    #[test]
    fn specs_parse_with_bounded_timings_and_safe_events() {
        let spec = SseSpec::parse(&json!({
            "initial": [{"data": {"type": "snapshot"}}, {"event": "note", "data": "text", "id": "1"}],
            "state": {"done": []},
            "keep_alive_secs": 15,
            "ping": {"interval_secs": 30, "event": {"data": {"type": "ping"}}},
            "timeout_secs": 300,
        }))
        .expect("spec");
        assert_eq!(
            spec.initial,
            vec![
                SseEvent::data_only(r#"{"type":"snapshot"}"#.into()),
                SseEvent {
                    event: Some("note".into()),
                    data: "text".into(),
                    id: Some("1".into()),
                },
            ]
        );
        assert_eq!(spec.timeout, Duration::from_secs(300));
        assert_eq!(
            spec.ping.map(|(every, _)| every),
            Some(Duration::from_secs(30))
        );
        for bad in [
            json!({"keep_alive_secs": 15, "timeout_secs": 0}),
            json!({"keep_alive_secs": 15, "timeout_secs": 3601}),
            json!({"keep_alive_secs": 0, "timeout_secs": 30}),
            json!({"keep_alive_secs": 15, "timeout_secs": 30, "ping": {"interval_secs": 0, "event": {"data": 1}}}),
            json!({"keep_alive_secs": 15, "timeout_secs": 30, "initial": [{"event": "a\nb", "data": 1}]}),
            json!({"keep_alive_secs": 15, "timeout_secs": 30, "initial": [{"id": "a\0", "data": 1}]}),
            json!({"keep_alive_secs": 15, "timeout_secs": 30, "initial": {"data": 1}}),
        ] {
            assert!(SseSpec::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn reductions_come_from_the_reducers_json() {
        assert_eq!(
            parsed(
                r#"{"events":[{"data":{"type":"all_completed"}}],"state":{"n":2},"close":true}"#
            ),
            Ok(Reduction {
                events: vec![SseEvent::data_only(r#"{"type":"all_completed"}"#.into())],
                state: json!({"n": 2}),
                close: true,
            })
        );
        assert_eq!(
            parsed(r#"{"events":[],"state":null}"#).map(|r| r.close),
            Ok(false)
        );
        assert!(parsed(r#"{"__status":400,"__body":{"error":"x"}}"#).is_err());
        assert!(parsed("not json").is_err());
        assert!(parsed(r#"{"events":[{"event":"a\rb","data":1}]}"#).is_err());
    }

    #[test]
    fn the_buffer_and_the_reducer_state_are_bounded() {
        assert!(!overflowed(MAX_BUFFERED));
        assert!(overflowed(MAX_BUFFERED + 1));
        let sized = |len: usize| Value::String("x".repeat(len - 2));
        assert!(state_fits(&sized(MAX_STATE_BYTES)));
        assert!(!state_fits(&sized(MAX_STATE_BYTES + 1)));
    }

    #[test]
    fn the_schedule_pings_until_the_deadline_which_wins_a_tie() {
        let start = Instant::now();
        let secs = Duration::from_secs;
        let schedule = Schedule::new(start, secs(3), Some(secs(1)));
        assert_eq!(schedule.next(), (start + secs(1), Tick::Ping));
        let schedule = schedule.pinged();
        assert_eq!(schedule.next(), (start + secs(2), Tick::Ping));
        let schedule = schedule.pinged();
        assert_eq!(schedule.next(), (start + secs(3), Tick::Timeout));
        let quiet = Schedule::new(start, secs(300), None);
        assert_eq!(quiet.next(), (start + secs(300), Tick::Timeout));
    }

    #[test]
    fn a_reduced_message_is_a_root_linked_to_the_trace_it_carries() {
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let (trace, parent) = ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7");
        let mut message = message("{}");
        if let Some(headers) = message.headers.as_mut() {
            headers.insert("traceparent", format!("00-{trace}-{parent}-01").as_str());
        }
        let mut state = json!({"seen": 0});
        let exported =
            reduced_under_a_request(&message, &mut state, Ok(reduction(json!({"seen": 1}))));
        assert_eq!(state, json!({"seen": 1}));
        assert!(exported.runs().is_empty());
        let event = exported.span("acme/receipts/on_progress");
        assert_eq!(event.parent_span_id, opentelemetry::trace::SpanId::INVALID);
        assert_ne!(event.span_context.trace_id().to_string(), trace);
        assert_eq!(
            event
                .links
                .iter()
                .map(|link| link.span_context.span_id().to_string())
                .collect::<Vec<_>>(),
            [parent]
        );
        assert_eq!(event.status, opentelemetry::trace::Status::Unset);
    }

    #[test]
    fn a_reduction_carries_the_well_formed_request_id_of_its_message_or_mints_one() {
        use crate::telemetry::support::span_attribute;
        let carried = |id: Option<&str>| {
            let mut message = message("{}");
            if let Some(id) = id {
                message
                    .headers
                    .get_or_insert_with(Default::default)
                    .insert("X-Request-Id", id);
            }
            let exported = reduced_under_a_request(
                &message,
                &mut json!({"seen": 0}),
                Ok(reduction(json!({"seen": 1}))),
            );
            span_attribute(
                exported.span("acme/receipts/on_progress"),
                cufflink_telemetry::scope::REQUEST_ID,
            )
        };
        let minted = |id: Option<String>| id.is_some_and(|id| uuid::Uuid::parse_str(&id).is_ok());
        assert_eq!(carried(Some("req-1")).as_deref(), Some("req-1"));
        assert!(minted(carried(Some("req 1"))));
        assert!(minted(carried(None)));
    }

    #[test]
    fn a_failed_or_oversized_reduction_marks_its_message_as_an_error() {
        use crate::telemetry::support::{log_attribute, log_trace, span_trace};
        let mut state = json!({"seen": 0});
        let failed = reduced_under_a_request(
            &message("{}"),
            &mut state,
            Err(Unreduced::Failed("the reducer answered 500".into())),
        );
        let oversized = reduced_under_a_request(
            &message("{}"),
            &mut state,
            Ok(reduction(json!("x".repeat(MAX_STATE_BYTES)))),
        );
        assert_eq!(state, json!({"seen": 0}));
        for (exported, line, class) in [
            (
                &failed,
                "Event-stream reducer failed; message dropped".to_string(),
                "reducer_failed",
            ),
            (
                &oversized,
                format!("Event stream closed: the reducer's state is over {MAX_STATE_BYTES} bytes"),
                "state_over_limit",
            ),
        ] {
            let event = exported.span("acme/receipts/on_progress");
            assert!(matches!(
                event.status,
                opentelemetry::trace::Status::Error { .. }
            ));
            assert_eq!(log_trace(exported.log(&line)), Some(span_trace(event)));
            let run = exported.run();
            assert_eq!(log_trace(run), Some(span_trace(event)));
            assert_eq!(log_attribute(run, "error.type").as_deref(), Some(class));
            assert_eq!(
                log_attribute(run, "cufflink.outcome").as_deref(),
                Some("failed")
            );
        }
    }

    #[test]
    fn a_reduction_the_platform_stopped_ends_as_any_run_it_stops() {
        use crate::router::map_execution_error;
        use crate::telemetry::support::log_attribute;
        use crate::wasm_runtime::ExecutionError;
        let deadline = || ExecutionError::DeadlineExceeded {
            budget: Duration::from_secs(5),
        };
        let stopped = |error, at_hard_deadline| {
            let mut state = json!({"seen": 0});
            let exported = reduced_under_a_request(
                &message("{}"),
                &mut state,
                Err(Unreduced::stopped(
                    &map_execution_error("WASM", error),
                    at_hard_deadline,
                )),
            );
            assert_eq!(state, json!({"seen": 0}));
            exported
        };
        assert!(stopped(ExecutionError::NotStarted, false).runs().is_empty());
        for (error, at_hard_deadline, outcome, error_type, severity) in [
            (
                ExecutionError::ShuttingDown,
                false,
                "cancelled",
                "interrupted",
                "INFO",
            ),
            (
                ExecutionError::Cancelled,
                false,
                "cancelled",
                "cancelled",
                "INFO",
            ),
            (deadline(), true, "cancelled", "interrupted", "INFO"),
            (deadline(), false, "failed", "deadline_exceeded", "ERROR"),
            (
                ExecutionError::Trap("unreachable".into()),
                false,
                "failed",
                "trap",
                "ERROR",
            ),
        ] {
            let exported = stopped(error, at_hard_deadline);
            let run = exported.run();
            assert_eq!(run.severity_text(), Some(severity), "{error_type}");
            assert_eq!(
                log_attribute(run, "cufflink.outcome").as_deref(),
                Some(outcome),
                "{error_type}"
            );
            assert_eq!(
                log_attribute(run, "error.type").as_deref(),
                Some(error_type)
            );
        }
    }

    #[tokio::test]
    async fn a_request_the_budget_has_no_room_for_is_refused_for_capacity() {
        use crate::telemetry::support::log_attribute;
        let state = AppState::minimal(crate::wasm_runtime::tests::budgeted("enforce", "64")).await;
        let engine = state.wasm_engine.as_ref().expect("an engine");
        let identity = crate::schedules::tests::identity("acme", "receipts");
        let hold = || {
            engine.hold(
                &identity,
                Class::Interactive,
                "on_progress",
                InvocationKind::SseReducer,
            )
        };
        let mut filled = hold();
        filled.grow(60 * MIB).expect("the budget");
        let request = GuestRequest {
            body: json!("x".repeat(8 * MIB)),
            ..GuestRequest::default()
        };
        let refused = request_text(&state, &request, &mut hold());
        assert!(matches!(refused, Err(Unreduced::Stopped { .. })));
        let mut seen = json!({"seen": 0});
        let exported = reduced_under_a_request(
            &message("{}"),
            &mut seen,
            refused.map(|_| reduction(json!({}))),
        );
        let run = exported.run();
        assert_eq!(
            log_attribute(run, "cufflink.outcome").as_deref(),
            Some("failed")
        );
        assert_eq!(log_attribute(run, "error.type").as_deref(), Some("503"));
        drop(filled);
    }

    #[test]
    fn an_overflowing_stream_closes_in_an_error_trace_of_its_own() {
        use crate::telemetry::support::{exported_by, log_trace, span_trace};
        let exported = exported_by(|| {
            let _request = tracing::info_span!("request").entered();
            assert_eq!(overflow(MAX_BUFFERED + 1), Closed::Overflow);
        });
        let close = exported.span("sse_close");
        assert_eq!(close.parent_span_id, opentelemetry::trace::SpanId::INVALID);
        assert!(matches!(
            close.status,
            opentelemetry::trace::Status::Error { .. }
        ));
        assert!(close
            .attributes
            .iter()
            .any(|attribute| attribute.key.as_str() == "reason"
                && attribute.value.as_str() == "overflow"));
        assert_eq!(
            log_trace(exported.log(
                "Event stream closed: more messages arrived while its handler ran than can be buffered"
            )),
            Some(span_trace(close))
        );
    }

    fn reduction(state: Value) -> (Reduction, Hold) {
        (
            Reduction {
                events: Vec::new(),
                state,
                close: false,
            },
            Hold::none(),
        )
    }

    fn reduced_under_a_request(
        message: &async_nats::Message,
        state: &mut Value,
        reduction: Result<(Reduction, Hold), Unreduced>,
    ) -> crate::telemetry::support::Exported {
        let identity = crate::schedules::tests::identity("acme", "receipts");
        crate::telemetry::support::exported_by(|| {
            let _request = tracing::info_span!("request").entered();
            let span = reduction_span(&identity, "on_progress", message);
            drop(settled(
                "on_progress",
                &span,
                reduction_run(&span),
                state,
                reduction,
            ));
        })
    }

    fn message(payload: &str) -> async_nats::Message {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("receipt-id", "q1");
        async_nats::Message {
            subject: "dw.acme.receipts.pdf.progress.L7".into(),
            reply: None,
            payload: payload.to_string().into(),
            headers: Some(headers),
            status: None,
            description: None,
            length: payload.len(),
        }
    }

    #[test]
    fn reducers_see_json_payloads_parsed_and_others_as_text() {
        assert_eq!(
            message_json(&message(r#"{"receipt_id":"q1","status":"completed"}"#)),
            json!({
                "subject": "dw.acme.receipts.pdf.progress.L7",
                "data": {"receipt_id": "q1", "status": "completed"},
                "headers": {"receipt-id": "q1"},
            })
        );
        assert_eq!(
            message_json(&message("plain")),
            json!({
                "subject": "dw.acme.receipts.pdf.progress.L7",
                "data": "plain",
                "headers": {"receipt-id": "q1"},
            })
        );
    }
}
