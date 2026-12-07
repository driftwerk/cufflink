use cufflink_testkit as common;

use base64::Engine as _;
use common::keycloak::MockKeycloak;
use common::otlp::{Capture, Signal};
use common::{infra, until, until_loops, PlatformProcess, Tenant, TestDb};
use cufflink_platform::repo::tenants::NewTenant;
use cufflink_test_guests::Profile;
use cufflink_types::event::attribute;
use reqwest::Method;
use serde_json::{json, Value};
use std::time::Duration;

const ORDERS: &str = "orders";
const COMMIT: &str = "cfe69d4";
const AGENT: &str = "probe/1.0";
const EMAIL: &str = "ada@example.com";
const NAME: &str = "Ada Example";
const WIDE_EVENTS_IMPORTS: [&str; 4] = [
    "cufflink_event_set",
    "cufflink_event_idle",
    "cufflink_log_fields",
    "cufflink_run_headers",
];

struct World {
    capture: Capture,
    keycloak: MockKeycloak,
    platform: PlatformProcess,
    tenant: Tenant,
    realm: String,
    js: async_nats::jetstream::Context,
    db: TestDb,
}

fn events_guest() -> Option<Vec<u8>> {
    common::sdk::sdk_guest("events", Profile::Debug)
}

fn route(method: &str, path: &str, handler: &str, posture: Value) -> Value {
    json!({"method": method, "path": path, "handler": handler, "posture": posture})
}

fn public(routes: &[(&str, &str)]) -> Vec<Value> {
    routes
        .iter()
        .map(|(leaf, handler)| {
            route(
                "POST",
                &format!("/orders/{{id}}/{leaf}"),
                handler,
                json!({"kind": "public", "reason": "integration test"}),
            )
        })
        .collect()
}

fn events_routes() -> Vec<Value> {
    public(&[
        ("refuse", "refused"),
        ("fail", "failed"),
        ("wait", "slow"),
        ("flood", "flood"),
        ("publish", "publish"),
        ("enqueue", "enqueue"),
        ("gather", "gather"),
        ("lookup", "lookup"),
    ])
    .into_iter()
    .chain([route(
        "POST",
        "/orders/{id}/confirm",
        "ok",
        json!({"kind": "authenticated"}),
    )])
    .collect()
}

fn old_routes() -> Vec<Value> {
    public(&[("say", "say")])
}

fn subscription(leaf: &str, handler: &str, delivery: Value) -> Value {
    let mut subscription = json!({
        "subject": format!("dw.{{tenant}}.{ORDERS}.{leaf}"),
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

fn every(name: &str, handler: &str) -> Value {
    json!({"name": name, "handler": handler, "spec": {"kind": "every", "secs": 10}})
}

fn orders(routes: Vec<Value>, subscriptions: Vec<Value>, schedules: Vec<Value>) -> Value {
    let mut manifest = common::wasm_manifest(ORDERS, &[]);
    manifest["routing"] = json!("strict");
    manifest["custom_routes"] = json!(routes);
    manifest["observability"] = json!({"claims": ["org_id"]});
    manifest["subscriptions"] = json!(subscriptions);
    manifest["schedules"] = json!(schedules);
    manifest
}

fn is_run(record: &Signal) -> bool {
    record.attribute(attribute::EVENT) == Some("run")
}

fn assert_fields(signal: &Signal, fields: &[(&str, &str)]) {
    for (name, value) in fields {
        assert_eq!(signal.attribute(name), Some(*value), "{name} of {signal:?}");
    }
}

fn assert_absent(signal: &Signal, names: &[&str]) {
    for name in names {
        assert_eq!(signal.attribute(name), None, "{name} of {signal:?}");
    }
}

fn echoed(response: &reqwest::Response) -> String {
    response
        .headers()
        .get("x-request-id")
        .and_then(|id| id.to_str().ok())
        .expect("the request id is echoed")
        .to_owned()
}

impl World {
    async fn start() -> Option<Self> {
        Self::start_with(&[]).await
    }

    async fn start_with(extra: &[(&str, &str)]) -> Option<Self> {
        let infra = infra().await?;
        let nats_url = infra.require_nats()?;
        let capture = Capture::start().await.expect("capture");
        let keycloak = MockKeycloak::start().await;
        let mut db = infra.create_database().await;
        let settings: Vec<_> = [
            ("KEYCLOAK_URL", keycloak.url.as_str()),
            ("KEYCLOAK_ISSUER", keycloak.issuer_base.as_str()),
            ("CONSUMER_RECONCILE_INTERVAL_SECS", "1"),
        ]
        .into_iter()
        .chain(extra.iter().copied())
        .chain(capture.env())
        .collect();
        let platform = PlatformProcess::start(&db.url, Some(nats_url), &settings).await;
        platform.wait_ready().await;
        let realm = format!("realm-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let tenant = db
            .mint_tenant_with(NewTenant {
                keycloak_url: Some(&keycloak.url),
                keycloak_realm: Some(&realm),
                ..Default::default()
            })
            .await;
        let js = async_nats::jetstream::new(async_nats::connect(nats_url).await.expect("nats"));
        Some(Self {
            capture,
            keycloak,
            platform,
            tenant,
            realm,
            js,
            db,
        })
    }

    async fn deploy(&self, manifest: &Value, wasm: &[u8]) {
        let response = self
            .platform
            .http
            .post(format!("{}/api/services/deploy", self.platform.base_url))
            .header("authorization", self.key())
            .json(&json!({
                "manifest": manifest,
                "wasm_base64": base64::engine::general_purpose::STANDARD.encode(wasm),
                "commit_hash": COMMIT,
                "api_version": 1,
            }))
            .send()
            .await
            .expect("deploy request");
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        assert_eq!(status, 200, "{body}");
        let loops = ["subscriptions", "schedules"]
            .iter()
            .filter_map(|declared| manifest[declared].as_array())
            .map(Vec::len)
            .sum::<usize>();
        if loops > 0 {
            until_loops(&[&self.platform], loops as f64)
                .await
                .expect("in time");
        }
    }

    fn key(&self) -> String {
        format!("ApiKey {}", self.tenant.api_key)
    }

    fn bearer(&self) -> String {
        let claims = json!({
            "sub": "ada",
            "email": EMAIL,
            "name": NAME,
            "org_id": "acme",
        });
        format!("Bearer {}", self.keycloak.token(&self.realm, claims))
    }

    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.platform
            .http
            .request(method, format!("{}{path}", self.platform.base_url))
            .header("user-agent", AGENT)
    }

    fn svc(&self, path: &str) -> String {
        format!("/svc/{}/{ORDERS}{path}", self.tenant.slug)
    }

    async fn post(&self, path: &str, authorization: &str) -> reqwest::Response {
        self.post_as(path, authorization, &[]).await
    }

    async fn post_as(
        &self,
        path: &str,
        authorization: &str,
        headers: &[(&str, &str)],
    ) -> reqwest::Response {
        headers
            .iter()
            .fold(
                self.request(Method::POST, &self.svc(path))
                    .header("authorization", authorization),
                |request, (name, value)| request.header(*name, *value),
            )
            .json(&json!({}))
            .send()
            .await
            .expect("request")
    }

    async fn publish(&self, leaf: &str) {
        self.js
            .publish(
                format!("dw.{}.{ORDERS}.{leaf}", self.tenant.slug),
                "{}".into(),
            )
            .await
            .expect("publish")
            .await
            .expect("stored");
    }

    async fn record(&self, handler: &str) -> Signal {
        self.run(&format!("the run record of {handler}"), |record| {
            record.attribute(attribute::HANDLER) == Some(handler)
        })
        .await
    }

    async fn run(&self, what: &str, wanted: impl Fn(&Signal) -> bool) -> Signal {
        self.capture
            .log(what, |record| is_run(record) && wanted(record))
            .await
            .expect("exported")
    }

    async fn span_of(&self, record: &Signal) -> Signal {
        self.capture
            .span("the root span of a run", |span| {
                span.span_id == record.span_id
            })
            .await
            .expect("exported")
    }

    fn runs(&self) -> Vec<Signal> {
        self.capture.logs().into_iter().filter(is_run).collect()
    }

    fn count(&self, wanted: impl Fn(&Signal) -> bool) -> usize {
        self.runs().iter().filter(|record| wanted(record)).count()
    }

    async fn metric(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
        self.platform.metric(name, labels).await.unwrap_or(0.0)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answered_request_leaves_one_record_carried_by_its_request_span() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(events_routes(), Vec::new(), Vec::new()), &wasm)
        .await;
    let response = w.post("/orders/7/confirm", &w.bearer()).await;
    assert_eq!(response.status(), 200);
    let request_id = echoed(&response);

    let record = w.record("ok").await;
    let fields = [
        (attribute::KIND, "route"),
        (attribute::SERVICE, ORDERS),
        (attribute::TENANT, w.tenant.slug.as_str()),
        (attribute::OUTCOME, "ok"),
        (attribute::HTTP_REQUEST_METHOD, "POST"),
        (attribute::HTTP_ROUTE, "/orders/:id/confirm"),
        (attribute::HTTP_RESPONSE_STATUS_CODE, "200"),
        (attribute::USER_AGENT_ORIGINAL, AGENT),
        (attribute::COMMIT, COMMIT),
        (attribute::AUTH_METHOD, "jwt"),
        (attribute::USER_ID, "ada"),
        ("cufflink.claim.org_id", "acme"),
        (attribute::REQUEST_ID, request_id.as_str()),
        (attribute::DB_CALLS, "1"),
        ("order.id", "o-7"),
        ("order.total", "12.5"),
    ];
    assert_eq!(record.severity, "INFO");
    assert_fields(&record, &fields);
    assert_absent(
        &record,
        &[
            attribute::ERROR_TYPE,
            attribute::ERROR_MESSAGE,
            attribute::EVENT_DROPPED,
        ],
    );
    for measured in [
        attribute::DURATION_MS,
        attribute::DB_DURATION_MS,
        attribute::WASM_WAIT_MS,
    ] {
        assert!(
            record
                .attribute(measured)
                .and_then(|ms| ms.parse::<f64>().ok())
                .is_some(),
            "{measured} of {record:?}"
        );
    }

    let span = w.span_of(&record).await;
    assert_eq!(span.trace_id, record.trace_id);
    assert_eq!(span.text, format!("{}/{ORDERS}/orders", w.tenant.slug));
    assert_eq!(span.status, "UNSET");
    assert_fields(&span, &fields);

    let query = w
        .capture
        .span("the guest's query", |query| {
            query.text == "db.v2.query" && query.trace_id == record.trace_id
        })
        .await
        .expect("exported");
    assert_fields(
        &query,
        &[
            ("db.system.name", "postgresql"),
            ("db.operation.name", "query"),
            ("db.response.returned_rows", "1"),
        ],
    );
    assert_absent(&query, &[attribute::ERROR_TYPE]);

    let line = w
        .capture
        .log("the guest's line", |record| {
            record.text == "order confirmed"
        })
        .await
        .expect("exported");
    assert_eq!(line.severity, "INFO");
    assert_eq!(line.trace_id, record.trace_id);
    assert_fields(
        &line,
        &[
            ("order.id", "o-7"),
            (attribute::REQUEST_ID, request_id.as_str()),
        ],
    );

    assert_eq!(w.runs().len(), 1, "{:?}", w.runs());
    let signals = w.capture.logs().into_iter().chain(w.capture.spans());
    for signal in signals {
        assert!(
            !signal.text.contains("Executing WASM handler"),
            "the line a run replaces is gone: {signal:?}"
        );
        assert!(
            signal
                .attributes
                .values()
                .all(|value| !value.contains(EMAIL) && !value.contains(NAME)),
            "a token's email and name are never recorded: {signal:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_request_is_an_info_record_with_its_domain_code() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(events_routes(), Vec::new(), Vec::new()), &wasm)
        .await;
    assert_eq!(w.post("/orders/7/refuse", &w.key()).await.status(), 422);

    let record = w.record("refused").await;
    assert_eq!(record.severity, "INFO");
    assert_fields(
        &record,
        &[
            (attribute::OUTCOME, "refused"),
            (attribute::HTTP_ROUTE, "/orders/:id/refuse"),
            (attribute::HTTP_RESPONSE_STATUS_CODE, "422"),
            (attribute::AUTH_METHOD, "api_key"),
            (attribute::ERROR_CODE, "order_closed"),
        ],
    );
    assert_absent(&record, &[attribute::ERROR_TYPE, attribute::ERROR_MESSAGE]);
    assert_eq!(w.span_of(&record).await.status, "UNSET");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_request_names_its_class_keeps_the_guests_fields_and_marks_its_span() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(events_routes(), Vec::new(), Vec::new()), &wasm)
        .await;
    assert_eq!(w.post("/orders/7/fail", &w.key()).await.status(), 500);

    let record = w.record("failed").await;
    assert_eq!(record.severity, "ERROR");
    assert_fields(
        &record,
        &[
            (attribute::OUTCOME, "failed"),
            (attribute::HTTP_RESPONSE_STATUS_CODE, "500"),
            (attribute::ERROR_TYPE, "trap"),
            ("order.id", "o-7"),
        ],
    );
    assert!(
        record
            .attribute(attribute::ERROR_MESSAGE)
            .is_some_and(|message| message.contains("execution error")),
        "{record:?}"
    );
    let span = w.span_of(&record).await;
    assert_eq!(span.status, "ERROR");
    assert_eq!(span.attribute(attribute::ERROR_TYPE), Some("trap"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_query_names_its_error_type_on_its_span() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(events_routes(), Vec::new(), Vec::new()), &wasm)
        .await;
    assert_eq!(w.post("/orders/7/lookup", &w.key()).await.status(), 500);

    let record = w.record("lookup").await;
    assert_fields(&record, &[(attribute::DB_CALLS, "1")]);
    let query = w
        .capture
        .span("the guest's failing query", |query| {
            query.text == "db.v2.query" && query.trace_id == record.trace_id
        })
        .await
        .expect("exported");
    assert_fields(
        &query,
        &[
            ("db.system.name", "postgresql"),
            ("db.operation.name", "query"),
            (attribute::ERROR_TYPE, "undefined_table"),
        ],
    );
    assert_absent(&query, &["db.response.returned_rows"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crud_request_tallies_its_statements() {
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(
        &orders(old_routes(), Vec::new(), Vec::new()),
        &common::guest::module_bytes(),
    )
    .await;
    let created = w
        .request(Method::POST, &w.svc("/items"))
        .header("authorization", w.key())
        .json(&json!({"title": "first"}))
        .send()
        .await
        .expect("request");
    assert_eq!(created.status(), 200);

    let record = w
        .run("the run record of a create", |record| {
            record.attribute(attribute::KIND) == Some("crud")
        })
        .await;
    assert_fields(
        &record,
        &[
            (attribute::OUTCOME, "ok"),
            (attribute::HTTP_REQUEST_METHOD, "POST"),
            (attribute::HTTP_ROUTE, "/items"),
            (attribute::COMMIT, COMMIT),
        ],
    );
    assert!(
        record
            .attribute(attribute::DB_CALLS)
            .and_then(|calls| calls.parse::<u64>().ok())
            .is_some_and(|calls| calls >= 1),
        "{record:?}"
    );
    assert!(record.attribute(attribute::DB_DURATION_MS).is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unresolved_request_is_refused_unscoped_and_probes_leave_nothing() {
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(
        &orders(old_routes(), Vec::new(), Vec::new()),
        &common::guest::module_bytes(),
    )
    .await;
    assert_eq!(w.post("/nowhere", &w.key()).await.status(), 404);
    for path in [
        "/health".to_owned(),
        "/ready".to_owned(),
        "/metrics".to_owned(),
        "/api/version".to_owned(),
        "/api/runner/native".to_owned(),
        w.svc("/_meta/health"),
    ] {
        w.request(Method::GET, &path)
            .header("authorization", w.key())
            .send()
            .await
            .expect("probe");
    }
    assert_eq!(w.post("/orders/7/say", &w.key()).await.status(), 200);
    w.record("say").await;

    let [unresolved, _] = &w.runs()[..] else {
        panic!(
            "the unresolved request and the marker alone: {:?}",
            w.runs()
        );
    };
    assert_fields(
        unresolved,
        &[
            (attribute::OUTCOME, "refused"),
            (attribute::HTTP_RESPONSE_STATUS_CODE, "404"),
            (attribute::HTTP_REQUEST_METHOD, "POST"),
        ],
    );
    assert_absent(
        unresolved,
        &[
            attribute::HTTP_ROUTE,
            attribute::SERVICE,
            attribute::HANDLER,
            attribute::KIND,
        ],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_dropped_before_its_answer_is_cancelled() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(events_routes(), Vec::new(), Vec::new()), &wasm)
        .await;
    let dropped = w
        .request(Method::POST, &w.svc("/orders/7/wait"))
        .header("authorization", w.key())
        .json(&json!({}))
        .timeout(Duration::from_millis(500))
        .send()
        .await;
    assert!(dropped.is_err_and(|error| error.is_timeout()));

    let record = w.record("slow").await;
    assert_eq!(record.severity, "INFO");
    assert_fields(
        &record,
        &[
            (attribute::OUTCOME, "cancelled"),
            (attribute::ERROR_TYPE, "cancelled"),
        ],
    );
    assert_absent(&record, &[attribute::HTTP_RESPONSE_STATUS_CODE]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumed_message_leaves_one_run_record_under_its_publishers_request_id() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(
        &orders(
            events_routes(),
            vec![subscription("placed", "consume", json!({}))],
            Vec::new(),
        ),
        &wasm,
    )
    .await;
    let published = w
        .post_as(
            "/orders/7/publish",
            &w.key(),
            &[("x-request-id", "test-req-1")],
        )
        .await;
    assert_eq!(published.status(), 200);

    let publisher = w.record("publish").await;
    assert_fields(&publisher, &[(attribute::NATS_PUBLISHED, "1")]);
    let run = w.record("consume").await;
    let subject = format!("dw.{}.{ORDERS}.placed", w.tenant.slug);
    assert_fields(
        &run,
        &[
            (attribute::REQUEST_ID, "test-req-1"),
            (attribute::KIND, "subscription"),
            (attribute::OUTCOME, "ok"),
            (attribute::MESSAGING_SYSTEM, "nats"),
            (attribute::MESSAGING_DESTINATION_NAME, subject.as_str()),
            (attribute::DELIVERY_ATTEMPT, "1"),
            (attribute::ANSWERED_STATUS, "200"),
            ("order.id", "o-7"),
        ],
    );
    assert!(
        run.attribute(attribute::MESSAGING_CONSUMER_GROUP_NAME)
            .is_some(),
        "{run:?}"
    );
    assert_eq!(run.severity, "INFO");
    let delivery = w.span_of(&run).await;
    assert_eq!(
        delivery.attribute(attribute::KIND),
        Some("subscription"),
        "the record is in the delivery's span"
    );
    assert_eq!(
        delivery.trace_id, publisher.trace_id,
        "the delivery continues the publisher's trace"
    );

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        w.count(|record| record.attribute(attribute::KIND) == Some("subscription")),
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
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(
        &orders(
            events_routes(),
            vec![subscription(
                "settled",
                "consume_always",
                json!({"ack": "always"}),
            )],
            Vec::new(),
        ),
        &wasm,
    )
    .await;
    w.publish("settled").await;

    let run = w.record("consume_always").await;
    assert_fields(
        &run,
        &[
            (attribute::OUTCOME, "failed"),
            (attribute::ERROR_TYPE, "500"),
            (attribute::ANSWERED_STATUS, "500"),
            (attribute::DELIVERY_ATTEMPT, "1"),
        ],
    );
    assert_absent(
        &run,
        &[attribute::ERROR_MESSAGE, attribute::DELIVERY_DEAD_LETTERED],
    );
    assert_eq!(run.severity, "ERROR");
    assert_eq!(w.span_of(&run).await.status, "ERROR");

    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        w.count(|record| record.attribute(attribute::HANDLER) == Some("consume_always")),
        1,
        "an acknowledged message is not delivered again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_platform_handler_that_fails_logs_its_cause_beside_its_failed_record() {
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(
        &orders(
            old_routes(),
            vec![json!({
                "subject": format!("dw.{{tenant}}.{ORDERS}.returned"),
                "handler": "remove_items",
                "handler_type": "delete_cascade",
                "config": {"table": "items", "foreign_key": "title"},
            })],
            Vec::new(),
        ),
        &common::guest::module_bytes(),
    )
    .await;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-Request-Id", "req-returned-1");
    w.js.publish_with_headers(
        format!("dw.{}.{ORDERS}.returned", w.tenant.slug),
        headers,
        "{}".into(),
    )
    .await
    .expect("publish")
    .await
    .expect("stored");

    let run = w.record("remove_items").await;
    assert_fields(
        &run,
        &[
            (attribute::OUTCOME, "failed"),
            (attribute::ERROR_TYPE, "runtime"),
            (attribute::REQUEST_ID, "req-returned-1"),
        ],
    );
    assert_absent(&run, &[attribute::ERROR_MESSAGE]);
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
    assert_eq!(
        cause.attribute(attribute::REQUEST_ID),
        Some("req-returned-1")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_fire_leaves_a_record_and_a_fire_run_as_a_job_leaves_its_span() {
    let Some(w) = World::start().await else {
        return;
    };
    let mut swept = every("sweep", "say");
    swept["job"] = json!({"timeout_secs": 60, "max_attempts": 1});
    w.deploy(
        &orders(old_routes(), Vec::new(), vec![every("tick", "say"), swept]),
        &common::guest::module_bytes(),
    )
    .await;

    let run = w
        .run("the inline fire's run record", |record| {
            record.attribute(attribute::SCHEDULE_NAME) == Some("tick")
        })
        .await;
    assert_fields(
        &run,
        &[
            (attribute::KIND, "schedule"),
            (attribute::OUTCOME, "ok"),
            (attribute::SCHEDULE_CATCH_UP, "false"),
        ],
    );
    assert!(run
        .attribute(attribute::SCHEDULE_FIRE_AT)
        .is_some_and(|at| chrono::DateTime::parse_from_rfc3339(at).is_ok()));

    let fire = w
        .capture
        .span("the span of the fire run as a job", |span| {
            span.attribute(attribute::SCHEDULE_NAME) == Some("sweep")
        })
        .await
        .expect("exported");
    assert!(fire
        .attribute(attribute::JOB_ID)
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok()));
    assert_eq!(fire.status, "UNSET");
    assert_eq!(
        w.count(|record| record.attribute(attribute::SCHEDULE_NAME) == Some("sweep")),
        0,
        "the job's record, on the worker, is the fire's"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_fire_that_ends_well_leaves_no_record_and_a_failing_one_does() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    let mut as_job = every("sweep_job", "sweep_job");
    as_job["job"] = json!({"timeout_secs": 60, "max_attempts": 1});
    w.deploy(
        &orders(
            events_routes(),
            Vec::new(),
            vec![
                every("sweep", "sweep"),
                every("sweep_failing", "sweep_failing"),
                as_job,
            ],
        ),
        &wasm,
    )
    .await;

    let failing = w
        .run("the failing idle fire's record", |record| {
            record.attribute(attribute::SCHEDULE_NAME) == Some("sweep_failing")
        })
        .await;
    assert_eq!(failing.severity, "ERROR");
    assert_fields(
        &failing,
        &[
            (attribute::OUTCOME, "failed"),
            (attribute::IDLE, "true"),
            (attribute::ANSWERED_STATUS, "500"),
        ],
    );

    let swept = [("schedule", "sweep"), ("result", "ok")];
    until("two idle fires", Duration::from_secs(60), async || {
        w.metric("cufflink_schedule_runs_total", &swept).await >= 2.0
    })
    .await
    .expect("in time");
    for schedule in ["sweep", "sweep_job"] {
        w.capture
            .span(&format!("the span of a fire of {schedule}"), |span| {
                span.attribute(attribute::SCHEDULE_NAME) == Some(schedule)
            })
            .await
            .expect("exported");
    }
    assert_eq!(
        w.count(|record| matches!(
            record.attribute(attribute::SCHEDULE_NAME),
            Some("sweep" | "sweep_job")
        )),
        0,
        "{:?}",
        w.runs()
    );
}

async fn upstream() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("addr"));
    tokio::spawn(async move {
        let app = axum::Router::new().route("/stock", axum::routing::get(|| async { "7" }));
        let _ = axum::serve(listener, app).await;
    });
    base
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_tallies_each_fetch_of_a_batch() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(events_routes(), Vec::new(), Vec::new()), &wasm)
        .await;
    let url = format!("{}/stock", upstream().await);
    let gathered = w
        .request(Method::POST, &w.svc("/orders/7/gather"))
        .header("authorization", w.key())
        .json(&json!({"url": url}))
        .send()
        .await
        .expect("request");
    assert_eq!(gathered.status(), 200);
    let body: Value = gathered.json().await.expect("json");
    assert_eq!(body["fetched"], 2, "{body}");

    let record = w.record("gather").await;
    assert_fields(&record, &[(attribute::HTTP_CALLS, "2")]);
    assert!(
        record
            .attribute(attribute::HTTP_DURATION_MS)
            .and_then(|ms| ms.parse::<f64>().ok())
            .is_some(),
        "{record:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guest_past_its_limits_keeps_what_fits_and_counts_what_it_lost() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(events_routes(), Vec::new(), Vec::new()), &wasm)
        .await;
    assert_eq!(w.post("/orders/7/flood", &w.key()).await.status(), 200);

    let record = w.record("flood").await;
    let flooded = record
        .attributes
        .keys()
        .filter(|key| key.starts_with("flood."))
        .count();
    assert_eq!(flooded, 46, "{record:?}");
    assert_eq!(record.attribute("order.id"), Some("o-7"));
    let note = record.attribute("order.note").expect("the cut value");
    assert_eq!(note.len(), 256);
    assert!(note.ends_with('…'), "{note}");
    assert_fields(
        &record,
        &[
            (attribute::EVENT_DROPPED, "17"),
            (attribute::EVENT_TRUNCATED, "1"),
        ],
    );
    assert_absent(&record, &["cufflink.x", "user_id", "order_id"]);

    let tenant = w.tenant.slug.as_str();
    for (reason, count) in [("count", 14.0), ("reserved", 1.0), ("collision", 2.0)] {
        assert_eq!(
            w.metric(
                "cufflink_guest_event_fields_dropped_total",
                &[("tenant", tenant), ("service", ORDERS), ("reason", reason)],
            )
            .await,
            count,
            "{reason}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_a_guest_enqueues_with_its_run_headers_carries_the_request_id_and_trace() {
    let Some(wasm) = events_guest() else {
        return;
    };
    let kek = base64::engine::general_purpose::STANDARD.encode([6u8; 32]);
    let sealed = [
        ("CUFFLINK_SECRETS_KEK", kek.as_str()),
        ("CUFFLINK_SECRETS_KEK_ID", "test"),
    ];
    let Some(w) = World::start_with(&sealed).await else {
        return;
    };
    let admin = format!("ApiKey {}", w.db.mint_admin_key().await);
    let (status, body) = w
        .platform
        .send(
            Method::PUT,
            &format!("/api/tenants/{}/policies", w.tenant.slug),
            &admin,
            Some(&json!({"policies": {
                "outbox": {"mode": "enforce"},
                "db_roles": {"mode": "warn", "config": {}},
            }})),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    w.deploy(
        &orders(
            events_routes(),
            vec![subscription("enqueued", "consume", json!({}))],
            Vec::new(),
        ),
        &wasm,
    )
    .await;
    let (status, body) = w
        .platform
        .send(
            Method::POST,
            &format!(
                "/api/tenants/{}/services/{ORDERS}/db-role/verify",
                w.tenant.slug
            ),
            &admin,
            None,
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["report"]["verified"], true, "{body}");

    let enqueued = w
        .post_as(
            "/orders/7/enqueue",
            &w.key(),
            &[("x-request-id", "test-req-8")],
        )
        .await;
    assert_eq!(enqueued.status(), 200);

    let enqueuer = w.record("enqueue").await;
    assert_fields(&enqueuer, &[(attribute::REQUEST_ID, "test-req-8")]);
    let consumer = w.record("consume").await;
    assert_fields(
        &consumer,
        &[
            (attribute::REQUEST_ID, "test-req-8"),
            (attribute::OUTCOME, "ok"),
        ],
    );
    assert_eq!(
        consumer.trace_id, enqueuer.trace_id,
        "the consumer continues the trace the row was enqueued under"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_guest_imports_nothing_new_and_keeps_its_lines_beside_its_record() {
    let old = common::guest::module_bytes();
    let engine = wasmtime::Engine::default();
    let imports = |wasm: &[u8]| -> Vec<String> {
        wasmtime::Module::from_binary(&engine, wasm)
            .expect("a module")
            .imports()
            .map(|import| import.name().to_owned())
            .collect()
    };
    let declares = |wasm: &[u8]| {
        cufflink_types::wasm_features::declared(wasm)
            .expect("its features")
            .contains(cufflink_types::features::WIDE_EVENTS)
    };
    assert!(!declares(&old));
    assert!(imports(&old)
        .iter()
        .all(|name| !WIDE_EVENTS_IMPORTS.contains(&name.as_str())));
    let Some(plain) = common::sdk::sdk_guest("db-v2", Profile::Debug) else {
        return;
    };
    assert!(!declares(&plain));
    assert!(imports(&plain)
        .iter()
        .all(|name| !WIDE_EVENTS_IMPORTS.contains(&name.as_str())));
    let Some(wide) = events_guest() else {
        return;
    };
    assert!(
        declares(&wide),
        "the platform refuses it without wide_events"
    );

    let Some(w) = World::start().await else {
        return;
    };
    w.deploy(&orders(old_routes(), Vec::new(), Vec::new()), &old)
        .await;
    let response = w.post("/orders/7/say", &w.key()).await;
    assert_eq!(response.status(), 200);
    let request_id = echoed(&response);

    let record = w.record("say").await;
    assert_fields(
        &record,
        &[
            (attribute::OUTCOME, "ok"),
            (attribute::HTTP_ROUTE, "/orders/:id/say"),
            (attribute::REQUEST_ID, request_id.as_str()),
            (attribute::DB_CALLS, "1"),
            (attribute::COMMIT, COMMIT),
        ],
    );
    let said = format!("[wasm] {}", common::guest::SAID);
    let line = w
        .capture
        .log("the old guest's line", |record| record.text == said)
        .await
        .expect("exported");
    assert_eq!(line.severity, "INFO");
    assert_eq!(line.trace_id, record.trace_id);
    assert_fields(&line, &[(attribute::REQUEST_ID, request_id.as_str())]);
}
