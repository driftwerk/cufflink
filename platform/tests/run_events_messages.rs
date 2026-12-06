use cufflink_testkit as common;

use common::otlp::{Capture, Signal};
use common::{infra, until_loops, PlatformProcess, Tenant, TestDb};
use serde_json::{json, Value};
use std::time::Duration;

const SERVICE: &str = "loan-service";
const SETTINGS: &[(&str, &str)] = &[("CONSUMER_RECONCILE_INTERVAL_SECS", "1")];

struct World {
    capture: Capture,
    platform: PlatformProcess,
    tenant: Tenant,
    js: async_nats::jetstream::Context,
    _db: TestDb,
}

async fn world() -> Option<World> {
    let infra = infra().await?;
    let nats_url = infra.require_nats()?;
    let capture = Capture::start().await.expect("capture");
    let mut db = infra.create_database().await;
    let settings: Vec<_> = SETTINGS.iter().copied().chain(capture.env()).collect();
    let platform = PlatformProcess::start(&db.url, Some(nats_url), &settings).await;
    platform.wait_ready().await;
    let js = async_nats::jetstream::new(async_nats::connect(nats_url).await.expect("nats"));
    Some(World {
        tenant: db.mint_tenant().await,
        capture,
        platform,
        js,
        _db: db,
    })
}

fn subscription(leaf: &str, handler: &str, delivery: Value) -> Value {
    let mut subscription = json!({
        "subject": format!("dw.{{tenant}}.loan-service.{leaf}"),
        "handler": handler,
        "handler_type": "wasm",
    });
    if let (Some(subscription), Some(delivery)) =
        (subscription.as_object_mut(), delivery.as_object())
    {
        subscription.extend(delivery.clone());
    }
    subscription
}

fn loans(subscriptions: Vec<Value>, schedules: Vec<Value>) -> Value {
    let mut manifest = common::wasm_manifest(SERVICE, &[]);
    manifest["subscriptions"] = json!(subscriptions);
    manifest["schedules"] = json!(schedules);
    manifest
}

fn is_run(signal: &Signal) -> bool {
    signal.attribute("cufflink.event") == Some("run")
}

impl World {
    async fn deploy(&self, manifest: &Value) {
        let (status, body) = self
            .platform
            .deploy_module(&self.tenant, manifest, &common::guest::module_bytes())
            .await;
        assert_eq!(status, 200, "{body}");
        let loops = ["subscriptions", "schedules"]
            .iter()
            .filter_map(|declared| manifest[declared].as_array())
            .map(Vec::len)
            .sum::<usize>();
        until_loops(&[&self.platform], loops as f64)
            .await
            .expect("in time");
    }

    async fn publish(&self, leaf: &str, headers: &[(&str, &str)]) {
        let headers = headers.iter().fold(
            async_nats::HeaderMap::new(),
            |mut headers, (name, value)| {
                headers.insert(*name, *value);
                headers
            },
        );
        self.js
            .publish_with_headers(
                format!("dw.{}.loan-service.{leaf}", self.tenant.slug),
                headers,
                "{}".into(),
            )
            .await
            .expect("publish")
            .await
            .expect("stored");
    }

    async fn run(&self, what: &str, wanted: impl Fn(&Signal) -> bool) -> Signal {
        self.capture
            .log(what, |record| is_run(record) && wanted(record))
            .await
            .expect("exported")
    }

    fn runs(&self, wanted: impl Fn(&Signal) -> bool) -> usize {
        self.capture
            .logs()
            .iter()
            .filter(|record| is_run(record) && wanted(record))
            .count()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumed_message_leaves_one_run_record_under_its_publishers_request_id() {
    let Some(w) = world().await else {
        return;
    };
    w.deploy(&loans(
        vec![subscription("lent", "say", json!({}))],
        Vec::new(),
    ))
    .await;
    w.publish(
        "lent",
        &[("X-Request-Id", "req-lent-1"), ("Nats-Msg-Id", "lent-1")],
    )
    .await;

    let run = w
        .run("the message's run record", |record| {
            record.attribute("cufflink.kind") == Some("subscription")
        })
        .await;
    let subject = format!("dw.{}.loan-service.lent", w.tenant.slug);
    for (name, value) in [
        ("request.id", "req-lent-1"),
        ("cufflink.handler", "say"),
        ("cufflink.outcome", "ok"),
        ("messaging.system", "nats"),
        ("messaging.destination.name", subject.as_str()),
        ("messaging.message.id", "lent-1"),
        ("cufflink.delivery.attempt", "1"),
        ("cufflink.answered.status", "200"),
    ] {
        assert_eq!(run.attribute(name), Some(value), "{name} of {run:?}");
    }
    assert!(run.attribute("messaging.consumer.group.name").is_some());
    assert_eq!(run.severity, "INFO");
    let delivery = w
        .capture
        .span("the message's span", |span| span.span_id == run.span_id)
        .await
        .expect("exported");
    assert_eq!(
        delivery.parent_span_id, "",
        "the record is in its root span"
    );
    assert_eq!(delivery.attribute("messaging.message.id"), Some("lent-1"));

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        w.runs(|record| record.attribute("cufflink.kind") == Some("subscription")),
        1
    );
    assert!(
        !w.capture
            .logs()
            .iter()
            .any(|record| record.text.contains("completed:")
                || record.text.starts_with("Executing WASM")),
        "a run leaves its record and no lines of its own"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_that_failed_under_ack_always_is_acknowledged_and_recorded_failed() {
    let Some(w) = world().await else {
        return;
    };
    w.deploy(&loans(
        vec![subscription(
            "settled",
            "fail_500",
            json!({"ack": "always"}),
        )],
        Vec::new(),
    ))
    .await;
    w.publish("settled", &[]).await;

    let run = w
        .run("the failed message's run record", |record| {
            record.attribute("cufflink.handler") == Some("fail_500")
        })
        .await;
    for (name, value) in [
        ("cufflink.outcome", "failed"),
        ("error.type", "500"),
        ("cufflink.answered.status", "500"),
        ("cufflink.delivery.attempt", "1"),
    ] {
        assert_eq!(run.attribute(name), Some(value), "{name} of {run:?}");
    }
    assert_eq!(run.attribute("cufflink.error.message"), None);
    assert_eq!(run.attribute("cufflink.delivery.dead_lettered"), None);
    assert_eq!(run.severity, "ERROR");
    let delivery = w
        .capture
        .span("the failed message's span", |span| {
            span.span_id == run.span_id
        })
        .await
        .expect("exported");
    assert_eq!(delivery.status, "ERROR");

    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        w.runs(|record| record.attribute("cufflink.handler") == Some("fail_500")),
        1,
        "an acknowledged message is not delivered again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_platform_handler_that_fails_logs_its_cause_beside_its_failed_record() {
    let Some(w) = world().await else {
        return;
    };
    w.deploy(&loans(
        vec![json!({
            "subject": "dw.{tenant}.loan-service.returned",
            "handler": "remove_loans",
            "handler_type": "delete_cascade",
            "config": {"table": "loans", "foreign_key": "book_id"},
        })],
        Vec::new(),
    ))
    .await;
    w.publish("returned", &[("X-Request-Id", "req-returned-1")])
        .await;

    let run = w
        .run("the platform handler's run record", |record| {
            record.attribute("cufflink.handler") == Some("remove_loans")
        })
        .await;
    for (name, value) in [
        ("cufflink.outcome", "failed"),
        ("error.type", "runtime"),
        ("request.id", "req-returned-1"),
    ] {
        assert_eq!(run.attribute(name), Some(value), "{name} of {run:?}");
    }
    assert_eq!(run.attribute("cufflink.error.message"), None);
    let cause = w
        .capture
        .log("the handler's cause", |record| {
            record.text == "A platform handler failed"
        })
        .await
        .expect("exported");
    assert_eq!(cause.severity, "ERROR");
    assert_eq!(cause.attribute("error"), Some("Event missing data.id"));
    assert_eq!(cause.attribute("handler_type"), Some("delete_cascade"));
    assert_eq!(cause.span_id, run.span_id, "the cause is in the run's span");
    assert_eq!(cause.attribute("request.id"), Some("req-returned-1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_fire_leaves_a_record_and_a_fire_run_as_a_job_leaves_its_span() {
    let Some(w) = world().await else {
        return;
    };
    let every =
        |name: &str| json!({"name": name, "handler": "say", "spec": {"kind": "every", "secs": 10}});
    let mut swept = every("sweep");
    swept["job"] = json!({"timeout_secs": 60, "max_attempts": 1});
    w.deploy(&loans(Vec::new(), vec![every("tick"), swept]))
        .await;

    let run = w
        .run("the inline fire's run record", |record| {
            record.attribute("cufflink.schedule.name") == Some("tick")
        })
        .await;
    for (name, value) in [
        ("cufflink.kind", "schedule"),
        ("cufflink.outcome", "ok"),
        ("cufflink.schedule.catch_up", "false"),
    ] {
        assert_eq!(run.attribute(name), Some(value), "{name} of {run:?}");
    }
    assert!(run
        .attribute("cufflink.schedule.fire_at")
        .is_some_and(|at| chrono::DateTime::parse_from_rfc3339(at).is_ok()));

    let fire = w
        .capture
        .span("the span of the fire run as a job", |span| {
            span.attribute("cufflink.schedule.name") == Some("sweep")
        })
        .await
        .expect("exported");
    assert!(fire
        .attribute("cufflink.job.id")
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok()));
    assert_eq!(fire.status, "UNSET");
    assert_eq!(
        w.runs(|record| record.attribute("cufflink.schedule.name") == Some("sweep")),
        0,
        "the job's record, on the worker, is the fire's"
    );
}
