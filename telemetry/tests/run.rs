mod support;

use cufflink_telemetry::run::{
    guest_line, Call, ErrorClass, Failure, RunEnd, RunEvent, Settled, ATTRIBUTES, GUEST_TARGET,
    TARGET,
};
use cufflink_telemetry::scope::REQUEST_ID;
use cufflink_telemetry::{scopable_span, scoped_span, Kind, Scope};
use cufflink_types::event::{attribute, Allowance, Value as GuestValue, MAX_VALUE_BYTES};
use opentelemetry::logs::{AnyValue, Severity};
use opentelemetry::trace::Status;
use opentelemetry::Value;
use opentelemetry_sdk::logs::SdkLogRecord;
use opentelemetry_sdk::trace::SpanData;
use std::collections::BTreeSet;
use std::time::Duration;
use support::{exported_by, log_trace, span_trace, Exported};
use tracing::{info, warn, Level};
use uuid::Uuid;

fn orders() -> Scope {
    Scope::service("acme", "orders", 3)
}

fn request() -> tracing::Span {
    let span = scopable_span!("request", http.method = "POST");
    span.record(REQUEST_ID, "req-1");
    orders()
        .running(Kind::Route, "update_order")
        .record_on(&span);
    span
}

fn subscription() -> tracing::Span {
    scoped_span!(
        "subscription",
        orders()
            .running(Kind::Subscription, "on_order_created")
            .with_request_id("req-2")
    )
}

fn schedule() -> tracing::Span {
    scoped_span!("schedule", orders().running(Kind::Schedule, "sweep"))
}

fn attribute_of<'a>(record: &'a SdkLogRecord, name: &str) -> Option<&'a AnyValue> {
    record
        .attributes_iter()
        .find(|(key, _)| key.as_str() == name)
        .map(|(_, value)| value)
}

fn text(value: &str) -> Option<AnyValue> {
    Some(AnyValue::from(value.to_owned()))
}

fn body(record: &SdkLogRecord) -> String {
    match record.body() {
        Some(AnyValue::String(body)) => body.as_str().to_owned(),
        other => panic!("a text body, not {other:?}"),
    }
}

fn span_value<'a>(span: &'a SpanData, name: &str) -> Option<&'a Value> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == name)
        .map(|kv| &kv.value)
}

#[test]
fn a_run_leaves_one_typed_record_in_its_root_span_and_the_same_attributes_on_it() {
    let exported = exported_by(|| {
        let root = request();
        let event = RunEvent::new(root.clone());
        event.set(attribute::HTTP_REQUEST_METHOD, "POST");
        event.set(attribute::HTTP_ROUTE, "/orders/:id");
        event.set(attribute::USER_ID, "user-7");
        event.set(format!("{}org_id", attribute::CLAIM_PREFIX), 42_i64);
        event.set(attribute::COMMIT, "4f2a9c1");
        event.tally(Call::Db, Duration::from_millis(2));
        event.tally(Call::Db, Duration::from_millis(3));
        event.published();
        event.waited(Duration::from_micros(1500));
        event.guest(|fields| {
            fields.apply(br#"{"order.id": "o-1", "order.total": 12.5, "order.lines": 3, "order.rush": true}"#)
        });
        root.in_scope(|| {
            event.finish(RunEnd::Http {
                status: 200,
                failure: None,
            })
        });
    });

    let record = exported.run();
    let root = exported.span("request");
    assert_eq!(record.severity_number(), Some(Severity::Info));
    assert_eq!(log_trace(record), Some(span_trace(root)));
    let said = body(record);
    assert!(said.starts_with("POST /orders/:id 200 ok "), "{said}");
    assert!(said.ends_with("ms"), "{said}");

    [
        (attribute::EVENT, text("run")),
        (attribute::OUTCOME, text("ok")),
        (attribute::TENANT, text("acme")),
        (attribute::SERVICE, text("orders")),
        (attribute::VERSION, text("v3")),
        (attribute::HANDLER, text("update_order")),
        (attribute::KIND, text("route")),
        (REQUEST_ID, text("req-1")),
        (attribute::HTTP_REQUEST_METHOD, text("POST")),
        (attribute::HTTP_ROUTE, text("/orders/:id")),
        (
            attribute::HTTP_RESPONSE_STATUS_CODE,
            Some(AnyValue::Int(200)),
        ),
        (attribute::USER_ID, text("user-7")),
        ("cufflink.claim.org_id", Some(AnyValue::Int(42))),
        (attribute::COMMIT, text("4f2a9c1")),
        (
            attribute::PLATFORM_VERSION,
            text(cufflink_telemetry::release()),
        ),
        (attribute::DB_CALLS, Some(AnyValue::Int(2))),
        (attribute::DB_DURATION_MS, Some(AnyValue::Double(5.0))),
        (attribute::NATS_PUBLISHED, Some(AnyValue::Int(1))),
        (attribute::WASM_WAIT_MS, Some(AnyValue::Double(1.5))),
        ("order.id", text("o-1")),
        ("order.total", Some(AnyValue::Double(12.5))),
        ("order.lines", Some(AnyValue::Int(3))),
        ("order.rush", Some(AnyValue::Boolean(true))),
        (attribute::HTTP_CALLS, None),
        (attribute::SERVICE_CALLS, None),
        (attribute::EVENT_DROPPED, None),
        (attribute::IDLE, None),
        (attribute::ERROR_TYPE, None),
        (ATTRIBUTES, None),
    ]
    .into_iter()
    .for_each(|(name, expected)| {
        assert_eq!(attribute_of(record, name), expected.as_ref(), "{name}")
    });
    assert!(matches!(
        attribute_of(record, attribute::DURATION_MS),
        Some(AnyValue::Double(_))
    ));

    [
        (attribute::OUTCOME, Value::from("ok")),
        (attribute::HTTP_RESPONSE_STATUS_CODE, Value::I64(200)),
        (attribute::DB_CALLS, Value::I64(2)),
        (attribute::DB_DURATION_MS, Value::F64(5.0)),
        ("cufflink.claim.org_id", Value::I64(42)),
        ("order.total", Value::F64(12.5)),
        ("order.rush", Value::Bool(true)),
        (REQUEST_ID, Value::from("req-1")),
    ]
    .into_iter()
    .for_each(|(name, expected)| assert_eq!(span_value(root, name), Some(&expected), "{name}"));
    assert_eq!(root.status, Status::Unset);

    let line = exported
        .lines
        .iter()
        .find(|line| line["target"] == TARGET)
        .expect("a stdout line");
    let carried: serde_json::Value = serde_json::from_str(
        line["fields"][ATTRIBUTES]
            .as_str()
            .expect("the attributes as text"),
    )
    .expect("a JSON object");
    assert_eq!(carried[attribute::OUTCOME], "ok");
    assert_eq!(carried["order.total"], 12.5);
    assert_eq!(carried[attribute::DB_CALLS], 2);
    assert_eq!(line["fields"]["message"], said.as_str());
}

#[test]
fn a_failed_run_is_an_error_naming_its_class_and_the_platforms_message() {
    let exported = exported_by(|| {
        let event = RunEvent::new(subscription());
        event
            .guest(|fields| fields.set("order.id", GuestValue::Str("o-1".into())))
            .expect("a guest field");
        event.finish(RunEnd::Failed(Failure {
            class: ErrorClass::Trap,
            message: "WASM handler trapped".into(),
        }));
    });

    let record = exported.run();
    assert_eq!(record.severity_number(), Some(Severity::Error));
    let said = body(record);
    assert!(
        said.starts_with("subscription on_order_created failed ")
            && said.ends_with("ms: WASM handler trapped"),
        "{said}"
    );
    assert_eq!(
        attribute_of(record, attribute::OUTCOME),
        text("failed").as_ref()
    );
    assert_eq!(
        attribute_of(record, attribute::ERROR_TYPE),
        text("trap").as_ref()
    );
    assert_eq!(
        attribute_of(record, attribute::ERROR_MESSAGE),
        text("WASM handler trapped").as_ref()
    );
    assert_eq!(attribute_of(record, "order.id"), text("o-1").as_ref());
    assert_eq!(attribute_of(record, REQUEST_ID), text("req-2").as_ref());
    assert!(matches!(
        exported.span("subscription").status,
        Status::Error { .. }
    ));
}

#[test]
fn a_delivery_names_its_answer_and_a_guest_error_code_any_outcome() {
    let exported = exported_by(|| {
        let event = RunEvent::new(subscription());
        event
            .guest(|fields| {
                fields.set(
                    attribute::ERROR_CODE,
                    GuestValue::Str("order_closed".into()),
                )
            })
            .expect("an error code");
        event.finish(RunEnd::Delivery {
            settled: Settled::Refused,
            answered: Some(422),
            dead_lettered: true,
        });
    });

    let record = exported.run();
    assert_eq!(record.severity_number(), Some(Severity::Info));
    [
        (attribute::OUTCOME, text("refused")),
        (attribute::ANSWERED_STATUS, Some(AnyValue::Int(422))),
        (
            attribute::DELIVERY_DEAD_LETTERED,
            Some(AnyValue::Boolean(true)),
        ),
        (attribute::ERROR_CODE, text("order_closed")),
        (attribute::ERROR_TYPE, None),
    ]
    .into_iter()
    .for_each(|(name, expected)| {
        assert_eq!(attribute_of(record, name), expected.as_ref(), "{name}")
    });
}

#[test]
fn what_finish_works_out_replaces_what_was_set_and_each_attribute_is_written_once() {
    let exported = exported_by(|| {
        let root = request();
        let event = RunEvent::new(root.clone());
        event.set(attribute::OUTCOME, "failed");
        event.set(attribute::HTTP_RESPONSE_STATUS_CODE, 503_i64);
        event.set(attribute::HTTP_ROUTE, "/orders/:id");
        root.in_scope(|| {
            event.finish(RunEnd::Http {
                status: 200,
                failure: None,
            })
        });
    });

    let record = exported.run();
    let span = exported.span("request");
    [
        (attribute::OUTCOME, Value::from("ok")),
        (attribute::HTTP_RESPONSE_STATUS_CODE, Value::I64(200)),
        (attribute::HTTP_ROUTE, Value::from("/orders/:id")),
    ]
    .into_iter()
    .for_each(|(name, expected)| {
        let written = |keys: Vec<&str>| keys.into_iter().filter(|key| *key == name).count();
        assert_eq!(
            written(
                record
                    .attributes_iter()
                    .map(|(key, _)| key.as_str())
                    .collect()
            ),
            1,
            "{name}"
        );
        assert_eq!(
            written(span.attributes.iter().map(|kv| kv.key.as_str()).collect()),
            1,
            "{name}"
        );
        assert_eq!(span_value(span, name), Some(&expected), "{name}");
    });
    assert_eq!(
        attribute_of(record, attribute::OUTCOME),
        text("ok").as_ref()
    );
}

fn idle_schedule(end: RunEnd, mark: impl FnOnce(&RunEvent)) -> Exported {
    exported_by(|| {
        let root = schedule();
        let event = RunEvent::scheduled(root.clone());
        assert!(event.idle());
        mark(&event);
        root.in_scope(|| event.finish(end));
    })
}

fn handled() -> RunEnd {
    RunEnd::Delivery {
        settled: Settled::Handled,
        answered: Some(200),
        dead_lettered: false,
    }
}

#[test]
fn an_idle_scheduled_run_that_ends_ok_leaves_no_record_but_its_span() {
    let exported = idle_schedule(handled(), |_| {});
    assert!(exported.runs().is_empty());
    assert_eq!(
        span_value(exported.span("schedule"), attribute::IDLE),
        Some(&Value::Bool(true))
    );
}

#[test]
fn idle_never_hides_a_fault() {
    let failing = RunEnd::Delivery {
        settled: Settled::Handled,
        answered: Some(500),
        dead_lettered: false,
    };
    let recorded = [
        idle_schedule(failing, |_| {}),
        idle_schedule(handled(), |event| event.logged(Level::WARN)),
        idle_schedule(handled(), |event| event.logged(Level::ERROR)),
        idle_schedule(handled(), |event| {
            event.guest(|fields| fields.apply(b"[]"));
        }),
    ];
    recorded.iter().for_each(|exported| {
        assert_eq!(
            attribute_of(exported.run(), attribute::IDLE),
            Some(&AnyValue::Boolean(true))
        )
    });
    assert!(idle_schedule(handled(), |event| event.logged(Level::INFO))
        .runs()
        .is_empty());
}

#[test]
fn idle_only_marks_a_run_that_is_not_scheduled() {
    let exported = exported_by(|| {
        let event = RunEvent::new(subscription());
        assert!(!event.idle());
        event.finish(handled());
    });
    assert_eq!(
        attribute_of(exported.run(), attribute::IDLE),
        Some(&AnyValue::Boolean(true))
    );
}

#[test]
fn an_enqueued_fire_and_a_run_never_started_leave_no_record() {
    let job_id = Uuid::new_v4();
    let exported = exported_by(|| {
        let enqueued = schedule();
        RunEvent::scheduled(enqueued.clone()).finish(RunEnd::Enqueued { job_id });
        RunEvent::new(subscription()).finish(RunEnd::NotStarted);
    });
    assert!(exported.runs().is_empty());
    assert_eq!(
        span_value(exported.span("schedule"), attribute::JOB_ID),
        Some(&Value::from(job_id.to_string()))
    );
    assert_eq!(
        span_value(exported.span("subscription"), attribute::OUTCOME),
        None
    );
}

#[test]
fn a_run_is_finished_once_whichever_clone_finishes_it() {
    let exported = exported_by(|| {
        let event = RunEvent::new(subscription());
        let held = event.clone();
        event.finish(handled());
        held.finish(RunEnd::Cancelled);
    });
    assert_eq!(
        attribute_of(exported.run(), attribute::OUTCOME),
        text("ok").as_ref()
    );
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "dropped without being finished")]
fn a_run_dropped_without_being_finished_is_a_bug() {
    drop(RunEvent::new(tracing::Span::none()));
}

#[test]
fn a_structured_guest_line_is_exported_with_typed_attributes() {
    let exported = exported_by(|| {
        let _root = subscription().entered();
        warn!(
            target: GUEST_TARGET,
            { cufflink.attributes = r#"{"order.id":"o-1","order.lines":3,"order.total":2.5}"# },
            "order rejected"
        );
        warn!(target: GUEST_TARGET, { cufflink.attributes = "not json" }, "kept as text");
        info!(
            target: GUEST_TARGET,
            lines = 3_u64,
            ratio = 0.5,
            rush = true,
            huge = u128::MAX,
            "typed fields"
        );
    });

    let line = exported.log("order rejected");
    assert_eq!(line.severity_number(), Some(Severity::Warn));
    assert_eq!(line.severity_text(), Some("WARN"));
    [
        ("order.id", text("o-1")),
        ("order.lines", Some(AnyValue::Int(3))),
        ("order.total", Some(AnyValue::Double(2.5))),
        (attribute::HANDLER, text("on_order_created")),
        (REQUEST_ID, text("req-2")),
        (ATTRIBUTES, None),
    ]
    .into_iter()
    .for_each(|(name, expected)| assert_eq!(attribute_of(line, name), expected.as_ref(), "{name}"));
    assert_eq!(
        log_trace(line),
        Some(span_trace(exported.span("subscription")))
    );
    assert_eq!(
        attribute_of(exported.log("kept as text"), ATTRIBUTES),
        text("not json").as_ref()
    );
    let typed = exported.log("typed fields");
    [
        ("lines", Some(AnyValue::Int(3))),
        ("ratio", Some(AnyValue::Double(0.5))),
        ("rush", Some(AnyValue::Boolean(true))),
        ("huge", text(&u128::MAX.to_string())),
    ]
    .into_iter()
    .for_each(|(name, expected)| {
        assert_eq!(attribute_of(typed, name), expected.as_ref(), "{name}")
    });
}

#[test]
fn a_guest_line_carries_its_fields_typed_at_its_level() {
    let exported = exported_by(|| {
        let _root = subscription().entered();
        let mut fields = cufflink_types::event::Fields::new(Allowance::Line);
        fields
            .set("order.id", GuestValue::Str("o-1".into()))
            .expect("set");
        fields.set("order.lines", GuestValue::I64(3)).expect("set");
        fields
            .set("order.total", GuestValue::F64(2.5))
            .expect("set");
        fields
            .set("order.rush", GuestValue::Bool(true))
            .expect("set");
        [Level::ERROR, Level::WARN, Level::INFO, Level::DEBUG]
            .into_iter()
            .for_each(|level| guest_line(level, &format!("{level} line"), &fields));
    });

    [
        ("ERROR line", Severity::Error),
        ("WARN line", Severity::Warn),
        ("INFO line", Severity::Info),
        ("DEBUG line", Severity::Debug),
    ]
    .into_iter()
    .for_each(|(message, severity)| {
        let line = exported.log(message);
        assert_eq!(line.severity_number(), Some(severity), "{message}");
        assert_eq!(
            line.target().map(|target| target.as_ref()),
            Some(GUEST_TARGET)
        );
        [
            ("order.id", text("o-1")),
            ("order.lines", Some(AnyValue::Int(3))),
            ("order.total", Some(AnyValue::Double(2.5))),
            ("order.rush", Some(AnyValue::Boolean(true))),
            (REQUEST_ID, text("req-2")),
            (ATTRIBUTES, None),
        ]
        .into_iter()
        .for_each(|(name, expected)| {
            assert_eq!(
                attribute_of(line, name),
                expected.as_ref(),
                "{message}: {name}"
            )
        });
    });
}

const LOKI_LIMIT: usize = 128;

/// The platform's attributes on the widest record a root's run can leave,
/// with every guest key used and one guest value cut. Its root span holds
/// them too, each once, and drops none.
fn widest(root: fn() -> tracing::Span, set: &[(String, Value)], end: RunEnd) -> usize {
    let exported = exported_by(|| {
        let root = root();
        let event = RunEvent::new(root.clone());
        set.iter()
            .for_each(|(name, value)| event.set(name.clone(), value.clone()));
        Call::ALL
            .into_iter()
            .for_each(|call| event.tally(call, Duration::from_millis(1)));
        event.published();
        event.waited(Duration::from_millis(1));
        event.idle();
        event.guest(|fields| {
            (0..Allowance::Run.keys()).for_each(|at| {
                let length = if at == 0 { 2 * MAX_VALUE_BYTES } else { 80 };
                fields
                    .set(&format!("guest.k{at}"), GuestValue::Str("x".repeat(length)))
                    .expect("within the allowance");
            });
            fields
                .set("guest.one_more", GuestValue::Bool(true))
                .expect_err("past it");
            fields
                .set(
                    attribute::ERROR_CODE,
                    GuestValue::Str("order_closed".into()),
                )
                .expect("an error code");
        });
        root.in_scope(|| event.finish(end));
    });
    let record = exported.run();
    let [span] = &exported.spans[..] else {
        panic!("{} spans", exported.spans.len())
    };
    let keys = span
        .attributes
        .iter()
        .map(|kv| kv.key.as_str())
        .collect::<BTreeSet<_>>();
    assert_eq!(keys.len(), span.attributes.len(), "{}", span.name);
    assert_eq!(span.dropped_attributes_count, 0, "{}", span.name);
    assert_eq!(
        attribute_of(record, attribute::EVENT_TRUNCATED),
        Some(&AnyValue::Int(1))
    );
    assert_eq!(log_trace(record), Some(span_trace(span)));
    record.attributes_iter().count() - Allowance::Run.keys()
}

#[test]
fn the_widest_record_of_each_kind_stays_within_lokis_entries() {
    let named = |pairs: &[(&str, Value)]| {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect::<Vec<_>>()
    };
    let claims = (0..8).map(|at| {
        (
            format!("{}claim_{at}", attribute::CLAIM_PREFIX),
            Value::from("x".repeat(256)),
        )
    });
    let caller = named(&[
        (attribute::USER_ID, Value::from("user-7")),
        (attribute::AUTH_METHOD, Value::from("jwt")),
        (attribute::AUTH_API_KEY_ID, Value::from("key-1")),
        (attribute::AUTH_SERVICE_ACCOUNT, Value::Bool(false)),
        (attribute::CALLER_SERVICE, Value::from("billing")),
        (attribute::CALLER_DELEGATED, Value::Bool(true)),
    ]);
    let always = named(&[(attribute::COMMIT, Value::from("4f2a9c1"))]);
    let failure = || Failure {
        class: ErrorClass::Internal,
        message: "x".repeat(600),
    };

    let http = [
        always.clone(),
        caller,
        claims.collect(),
        named(&[
            (attribute::HTTP_REQUEST_METHOD, Value::from("POST")),
            (attribute::HTTP_ROUTE, Value::from("/orders/:id")),
            (attribute::USER_AGENT_ORIGINAL, Value::from("x".repeat(256))),
        ]),
    ]
    .concat();
    let message = [
        always.clone(),
        named(&[
            (attribute::MESSAGING_SYSTEM, Value::from("nats")),
            (
                attribute::MESSAGING_DESTINATION_NAME,
                Value::from("orders.created"),
            ),
            (
                attribute::MESSAGING_CONSUMER_GROUP_NAME,
                Value::from("orders_on_created"),
            ),
            (attribute::MESSAGING_MESSAGE_ID, Value::from("m-1")),
            (attribute::DELIVERY_ATTEMPT, Value::I64(3)),
        ]),
    ]
    .concat();
    let job = [
        always,
        named(&[
            (attribute::SCHEDULE_NAME, Value::from("sweep")),
            (
                attribute::SCHEDULE_FIRE_AT,
                Value::from("2026-01-01T00:00:00Z"),
            ),
            (attribute::SCHEDULE_CATCH_UP, Value::Bool(true)),
            (attribute::JOB_ID, Value::from(Uuid::nil().to_string())),
            (attribute::JOB_KIND, Value::from("async")),
            (attribute::USER_ID, Value::from("user-7")),
        ]),
    ]
    .concat();

    let http = widest(
        request,
        &http,
        RunEnd::Http {
            status: 500,
            failure: Some(failure()),
        },
    );
    let message = widest(
        subscription,
        &message,
        RunEnd::Delivery {
            settled: Settled::Failed {
                class: ErrorClass::DeadlineExceeded,
                message: Some("WASM execution timed out after 30s".into()),
            },
            answered: Some(500),
            dead_lettered: true,
        },
    );
    let job = widest(schedule, &job, RunEnd::Failed(failure()));
    assert_eq!(http, 43, "section 3's widest run");
    assert!(message <= 32 && job <= 39, "{message} {job}");
    let entries =
        http + Allowance::Run.keys() + attribute::RESOURCE.len() + attribute::LOKI_OWN.len();
    assert!(
        entries <= LOKI_LIMIT,
        "the widest record holds {entries} entries"
    );
}
