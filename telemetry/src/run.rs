use crate::scope::Scope;
use cufflink_types::event::{attribute, cut, Allowance, Fields, Value as GuestValue};
use opentelemetry::trace::Status;
use opentelemetry::{Key, KeyValue, Value};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tracing::{Level, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use uuid::Uuid;

pub const TARGET: &str = "cufflink::run";
pub const GUEST_TARGET: &str = "cufflink::guest";
pub const ATTRIBUTES: &str = "cufflink.attributes";
pub const MAX_ERROR_MESSAGE_BYTES: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOutcome {
    Ok,
    Refused,
    Failed,
    Cancelled,
}

impl RunOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Refused => "refused",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub const fn level(self) -> Level {
        match self {
            Self::Failed => Level::ERROR,
            Self::Ok | Self::Refused | Self::Cancelled => Level::INFO,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Status(u16),
    Trap,
    OutOfMemory,
    DeadlineExceeded,
    FuelExhausted,
    Runtime,
    InvalidAnswer,
    Database,
    Pool,
    Internal,
    Enqueue,
    Interrupted,
    Cancelled,
    ReducerFailed,
    StateOverLimit,
}

impl std::fmt::Display for ErrorClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Status(status) => return status.fmt(f),
            Self::Trap => "trap",
            Self::OutOfMemory => "out_of_memory",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::FuelExhausted => "fuel_exhausted",
            Self::Runtime => "runtime",
            Self::InvalidAnswer => "invalid_answer",
            Self::Database => "database",
            Self::Pool => "pool",
            Self::Internal => "internal",
            Self::Enqueue => "enqueue",
            Self::Interrupted => "interrupted",
            Self::Cancelled => "cancelled",
            Self::ReducerFailed => "reducer_failed",
            Self::StateOverLimit => "state_over_limit",
        };
        f.write_str(name)
    }
}

/// A failure the platform describes in its own words: never a driver's
/// `Debug`, never a guest's body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub class: ErrorClass,
    pub message: String,
}

/// How the handler of a message or job settled it, as the platform decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settled {
    /// The handler answered and the delivery is settled as handled; the
    /// answered status still decides between `ok`, `refused` and `failed`.
    Handled,
    /// The guest gave the message up or asked for it later, or its payload
    /// was not one the handler takes.
    Refused,
    /// The handler could not do the work; `message` is the platform's own
    /// text for the failure, when it has one.
    Failed {
        class: ErrorClass,
        message: Option<String>,
    },
    Interrupted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunEnd {
    Http {
        status: u16,
        failure: Option<Failure>,
    },
    Cancelled,
    Delivery {
        settled: Settled,
        answered: Option<u16>,
        dead_lettered: bool,
    },
    Failed(Failure),
    /// A schedule fire whose job carries the run: the span is finished and
    /// the job's own record is the fire's.
    Enqueued {
        job_id: Uuid,
    },
    /// An event-stream reduction that succeeded: its span is finished and
    /// only a failed reduction is recorded.
    Reduced,
    /// The handler never ran: nothing is recorded.
    NotStarted,
}

#[derive(Debug, Clone, PartialEq)]
struct Verdict {
    outcome: RunOutcome,
    class: Option<ErrorClass>,
    message: Option<String>,
}

impl Verdict {
    const fn of(outcome: RunOutcome) -> Self {
        Self {
            outcome,
            class: None,
            message: None,
        }
    }

    fn failed(class: ErrorClass, message: Option<&str>) -> Self {
        Self {
            outcome: RunOutcome::Failed,
            class: Some(class),
            message: message.map(|message| cut(message, MAX_ERROR_MESSAGE_BYTES).into_owned()),
        }
    }

    const fn cancelled(class: ErrorClass) -> Self {
        Self {
            outcome: RunOutcome::Cancelled,
            class: Some(class),
            message: None,
        }
    }
}

impl Settled {
    fn verdict(&self, answered: Option<u16>) -> Verdict {
        match (self, answered) {
            (Self::Handled, Some(400..=499)) | (Self::Refused, _) => {
                Verdict::of(RunOutcome::Refused)
            }
            (Self::Handled, Some(status @ 500..)) => {
                Verdict::failed(ErrorClass::Status(status), None)
            }
            (Self::Handled, _) => Verdict::of(RunOutcome::Ok),
            (Self::Failed { class, message }, _) => Verdict::failed(*class, message.as_deref()),
            (Self::Interrupted, _) => Verdict::cancelled(ErrorClass::Interrupted),
        }
    }
}

impl RunEnd {
    fn verdict(&self) -> Option<Verdict> {
        match self {
            Self::Http { status, .. } if *status < 400 => Some(Verdict::of(RunOutcome::Ok)),
            Self::Http { status, .. } if *status < 500 => Some(Verdict::of(RunOutcome::Refused)),
            Self::Http { status, failure } => Some(match failure {
                Some(Failure { class, message }) => Verdict::failed(*class, Some(message)),
                None => Verdict::failed(ErrorClass::Status(*status), None),
            }),
            Self::Cancelled => Some(Verdict::cancelled(ErrorClass::Cancelled)),
            Self::Delivery {
                settled, answered, ..
            } => Some(settled.verdict(*answered)),
            Self::Failed(Failure { class, message }) => {
                Some(Verdict::failed(*class, Some(message)))
            }
            Self::Enqueued { .. } | Self::Reduced => Some(Verdict::of(RunOutcome::Ok)),
            Self::NotStarted => None,
        }
    }

    fn attributes(&self) -> Vec<KeyValue> {
        match self {
            Self::Http { status, .. } => vec![KeyValue::new(
                attribute::HTTP_RESPONSE_STATUS_CODE,
                i64::from(*status),
            )],
            Self::Delivery {
                answered,
                dead_lettered,
                ..
            } => answered
                .map(|status| KeyValue::new(attribute::ANSWERED_STATUS, i64::from(status)))
                .into_iter()
                .chain(
                    dead_lettered.then(|| KeyValue::new(attribute::DELIVERY_DEAD_LETTERED, true)),
                )
                .collect(),
            Self::Enqueued { job_id } => {
                vec![KeyValue::new(attribute::JOB_ID, job_id.to_string())]
            }
            Self::Cancelled | Self::Failed(_) | Self::Reduced | Self::NotStarted => Vec::new(),
        }
    }

    const fn records(&self) -> bool {
        !matches!(
            self,
            Self::Enqueued { .. } | Self::Reduced | Self::NotStarted
        )
    }
}

/// An outbound call a run makes, tallied by count and total time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    Db,
    Http,
    Service,
}

impl Call {
    pub const ALL: [Self; 3] = [Self::Db, Self::Http, Self::Service];

    const fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::Db => (attribute::DB_CALLS, attribute::DB_DURATION_MS),
            Self::Http => (attribute::HTTP_CALLS, attribute::HTTP_DURATION_MS),
            Self::Service => (
                attribute::SERVICE_CALLS,
                attribute::SERVICE_CALL_DURATION_MS,
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Tally {
    calls: usize,
    elapsed: Duration,
}

#[derive(Debug)]
struct RunFacts {
    attributes: BTreeMap<Key, Value>,
    guest: Fields,
    tallies: [Tally; Call::ALL.len()],
    published: usize,
    waited: Duration,
    idle: bool,
    warned: bool,
    ended: Option<Instant>,
    finished: bool,
}

impl Drop for RunFacts {
    fn drop(&mut self) {
        debug_assert!(
            self.finished || std::thread::panicking(),
            "a run's event was dropped without being finished"
        );
    }
}

/// The facts of one run of a handler, gathered while it runs and emitted
/// once, as one record and as its root span's attributes, by
/// [`RunEvent::finish`]. Clones share the facts.
#[derive(Debug, Clone)]
pub struct RunEvent {
    root: Span,
    started: Instant,
    scheduled: bool,
    facts: Arc<Mutex<RunFacts>>,
}

fn millis(elapsed: Duration) -> f64 {
    elapsed.as_micros() as f64 / 1000.0
}

fn guest_value(value: &GuestValue) -> Value {
    match value {
        GuestValue::Str(text) => text.clone().into(),
        GuestValue::I64(number) => (*number).into(),
        GuestValue::F64(number) => (*number).into(),
        GuestValue::Bool(flag) => (*flag).into(),
    }
}

fn json(value: &Value) -> serde_json::Value {
    match value {
        Value::Bool(flag) => (*flag).into(),
        Value::I64(number) => (*number).into(),
        Value::F64(number) => (*number).into(),
        Value::String(text) => text.as_str().into(),
        other => other.to_string().into(),
    }
}

fn is_platforms(key: &Key) -> bool {
    attribute::RUN.contains(&key.as_str()) || key.as_str().starts_with(attribute::CLAIM_PREFIX)
}

impl RunEvent {
    pub fn new(root: Span) -> Self {
        Self::starting(root, false)
    }

    /// A schedule's run, inline or as the job a fire enqueued: the one kind
    /// of run [`RunEvent::idle`] can leave unrecorded.
    pub fn scheduled(root: Span) -> Self {
        Self::starting(root, true)
    }

    fn starting(root: Span, scheduled: bool) -> Self {
        Self {
            root,
            started: Instant::now(),
            scheduled,
            facts: Arc::new(Mutex::new(RunFacts {
                attributes: BTreeMap::new(),
                guest: Fields::new(Allowance::Run),
                tallies: [Tally::default(); Call::ALL.len()],
                published: 0,
                waited: Duration::ZERO,
                idle: false,
                warned: false,
                ended: None,
                finished: false,
            })),
        }
    }

    fn facts(&self) -> MutexGuard<'_, RunFacts> {
        self.facts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Sets one of the platform's attributes (`event::attribute::RUN`, or a
    /// claim). [`RunEvent::finish`]'s own value of an attribute it works out
    /// replaces one set here.
    pub fn set(&self, key: impl Into<Key>, value: impl Into<Value>) {
        let key = key.into();
        debug_assert!(is_platforms(&key), "{key} is not a run attribute");
        self.facts().attributes.insert(key, value.into());
    }

    pub fn guest<T>(&self, write: impl FnOnce(&mut Fields) -> T) -> T {
        write(&mut self.facts().guest)
    }

    pub fn tally(&self, call: Call, elapsed: Duration) {
        let mut facts = self.facts();
        let tally = &mut facts.tallies[call as usize];
        tally.calls += 1;
        tally.elapsed += elapsed;
    }

    pub fn published(&self) {
        self.facts().published += 1;
    }

    pub fn waited(&self, wait: Duration) {
        self.facts().waited += wait;
    }

    /// Marks the run idle, and answers whether the mark can leave it
    /// unrecorded, which only a scheduled run's can.
    pub fn idle(&self) -> bool {
        self.facts().idle = true;
        self.scheduled
    }

    pub fn logged(&self, level: Level) {
        if level <= Level::WARN {
            self.facts().warned = true;
        }
    }

    /// Marks the end of the run's work: its duration runs to the first mark,
    /// or to [`RunEvent::finish`] when nothing marked it.
    pub fn ended(&self) {
        self.facts().ended.get_or_insert_with(Instant::now);
    }

    fn elapsed(&self, facts: &RunFacts) -> Duration {
        facts
            .ended
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(self.started)
    }

    pub fn finish(self, end: RunEnd) {
        let mut facts = self.facts();
        if std::mem::replace(&mut facts.finished, true) {
            return;
        }
        let Some(verdict) = end.verdict() else {
            return;
        };
        let elapsed = self.elapsed(&facts);
        let attributes = facts.attributes(&verdict, &end, elapsed);
        let records = end.records()
            && !(self.scheduled
                && facts.idle
                && verdict.outcome == RunOutcome::Ok
                && !facts.warned
                && facts.guest.dropped() == 0);
        let body = records.then(|| self.body(&facts, &end, &verdict, elapsed));
        drop(facts);

        attributes
            .iter()
            .for_each(|kv| self.root.set_attribute(kv.key.clone(), kv.value.clone()));
        if verdict.outcome == RunOutcome::Failed {
            self.root.set_status(Status::error(""));
        }
        if let Some(body) = body {
            emit(&self.root, verdict.outcome.level(), &body, &attributes);
        }
    }

    fn body(&self, facts: &RunFacts, end: &RunEnd, verdict: &Verdict, elapsed: Duration) -> String {
        let text = |key: &'static str| {
            facts
                .attributes
                .get(&Key::from_static_str(key))
                .map(Value::as_str)
        };
        let subject = match text(attribute::HTTP_REQUEST_METHOD) {
            Some(method) => {
                let route = text(attribute::HTTP_ROUTE).unwrap_or(Cow::Borrowed("unmatched"));
                match end {
                    RunEnd::Http { status, .. } => format!("{method} {route} {status}"),
                    _ => format!("{method} {route}"),
                }
            }
            None => self.handler(),
        };
        let reason = verdict
            .message
            .as_deref()
            .map(|message| format!(": {message}"))
            .unwrap_or_default();
        format!(
            "{subject} {} {:.1}ms{reason}",
            verdict.outcome.as_str(),
            millis(elapsed)
        )
    }

    fn handler(&self) -> String {
        let scope = Scope::of(&self.root);
        let kind = scope.as_ref().and_then(|scope| scope.kind).map_or_else(
            || {
                self.root
                    .metadata()
                    .map_or("run", |metadata| metadata.name())
            },
            crate::Kind::as_str,
        );
        match scope.and_then(|scope| scope.handler) {
            Some(handler) => format!("{kind} {handler}"),
            None => kind.to_owned(),
        }
    }
}

impl RunFacts {
    fn attributes(&self, verdict: &Verdict, end: &RunEnd, elapsed: Duration) -> Vec<KeyValue> {
        let count = |key: &'static str, count: usize| {
            (count > 0).then(|| KeyValue::new(key, i64::try_from(count).unwrap_or(i64::MAX)))
        };
        let tallies = Call::ALL
            .into_iter()
            .zip(self.tallies)
            .filter(|(_, tally)| tally.calls > 0)
            .flat_map(|(call, tally)| {
                let (calls, elapsed) = call.names();
                [
                    count(calls, tally.calls),
                    Some(KeyValue::new(elapsed, millis(tally.elapsed))),
                ]
            });
        let finished = [
            Some(KeyValue::new(attribute::EVENT, "run")),
            Some(KeyValue::new(attribute::OUTCOME, verdict.outcome.as_str())),
            Some(KeyValue::new(attribute::DURATION_MS, millis(elapsed))),
            Some(KeyValue::new(attribute::PLATFORM_VERSION, crate::release())),
        ]
        .into_iter()
        .chain(end.attributes().into_iter().map(Some))
        .chain(tallies)
        .chain([
            count(attribute::NATS_PUBLISHED, self.published),
            (!self.waited.is_zero())
                .then(|| KeyValue::new(attribute::WASM_WAIT_MS, millis(self.waited))),
            count(attribute::EVENT_DROPPED, self.guest.dropped()),
            count(attribute::EVENT_TRUNCATED, self.guest.truncated()),
            self.idle.then(|| KeyValue::new(attribute::IDLE, true)),
            verdict
                .class
                .map(|class| KeyValue::new(attribute::ERROR_TYPE, class.to_string())),
            verdict
                .message
                .clone()
                .map(|message| KeyValue::new(attribute::ERROR_MESSAGE, message)),
            self.guest
                .error_code()
                .map(|code| KeyValue::new(attribute::ERROR_CODE, code.to_owned())),
        ])
        .flatten()
        .map(|kv| (kv.key, kv.value));
        self.attributes
            .clone()
            .into_iter()
            .chain(finished)
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .map(|(key, value)| KeyValue::new(key, value))
            .chain(
                self.guest
                    .iter()
                    .map(|(key, value)| KeyValue::new(key.to_owned(), guest_value(value))),
            )
            .collect()
    }
}

fn encoded(attributes: impl Iterator<Item = (String, serde_json::Value)>) -> String {
    serde_json::Value::Object(attributes.collect()).to_string()
}

fn emit(root: &Span, level: Level, body: &str, attributes: &[KeyValue]) {
    let attributes = encoded(
        attributes
            .iter()
            .map(|kv| (kv.key.to_string(), json(&kv.value))),
    );
    let attributes = attributes.as_str();
    if level == Level::ERROR {
        tracing::error!(target: TARGET, parent: root, { cufflink.attributes = attributes }, "{body}");
    } else {
        tracing::info!(target: TARGET, parent: root, { cufflink.attributes = attributes }, "{body}");
    }
}

/// Logs a guest's line with the fields it carries, target
/// [`GUEST_TARGET`], in the current span.
pub fn guest_line(level: Level, message: &str, fields: &Fields) {
    let attributes = encoded(
        fields
            .iter()
            .map(|(key, value)| (key.to_owned(), json(&guest_value(value)))),
    );
    let attributes = attributes.as_str();
    match level {
        Level::ERROR => {
            tracing::error!(target: GUEST_TARGET, { cufflink.attributes = attributes }, "{message}")
        }
        Level::WARN => {
            tracing::warn!(target: GUEST_TARGET, { cufflink.attributes = attributes }, "{message}")
        }
        Level::INFO => {
            tracing::info!(target: GUEST_TARGET, { cufflink.attributes = attributes }, "{message}")
        }
        Level::DEBUG | Level::TRACE => {
            tracing::debug!(target: GUEST_TARGET, { cufflink.attributes = attributes }, "{message}")
        }
    }
}

#[cfg(test)]
mod tests;
