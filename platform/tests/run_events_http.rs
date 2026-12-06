use cufflink_testkit as common;

use base64::Engine as _;
use common::keycloak::MockKeycloak;
use common::otlp::{Capture, Signal};
use common::{infra, PlatformProcess, Tenant, TestDb};
use cufflink_platform::repo::tenants::NewTenant;
use cufflink_types::event::attribute;
use reqwest::Method;
use serde_json::{json, Value};
use std::time::Duration;

const ORDERS: &str = "orders";
const COMMIT: &str = "cfe69d4";
const AGENT: &str = "probe/1.0";
const EMAIL: &str = "ada@example.com";
const NAME: &str = "Ada Example";

const GUEST: &str = r#"
(module
  (import "env" "util_sleep_ms" (func $sleep_ms (param i32) (result i32)))
  (memory (export "memory") 1)
  (global $heap (mut i32) (i32.const 1024))
  (data (i32.const 0) "{\"ok\":true}")
  (data (i32.const 64) "{\"__status\":422,\"__body\":{\"error\":\"order closed\"}}")
  (func $alloc (export "alloc") (param $n i32) (result i32)
    (local $p i32) (local $pages i32)
    (local.set $p (global.get $heap))
    (global.set $heap (i32.add (local.get $p) (local.get $n)))
    (local.set $pages (i32.shr_u (i32.add (global.get $heap) (i32.const 65535)) (i32.const 16)))
    (if (i32.gt_u (local.get $pages) (memory.size))
      (then (drop (memory.grow (i32.sub (local.get $pages) (memory.size))))))
    (local.get $p))
  (func $respond (param $src i32) (param $len i32) (result i32)
    (local $out i32)
    (local.set $out (call $alloc (i32.add (local.get $len) (i32.const 4))))
    (i32.store (local.get $out) (local.get $len))
    (memory.copy (i32.add (local.get $out) (i32.const 4)) (local.get $src) (local.get $len))
    (local.get $out))
  (func (export "ok") (param i32 i32) (result i32)
    (call $respond (i32.const 0) (i32.const 11)))
  (func (export "refused") (param i32 i32) (result i32)
    (call $respond (i32.const 64) (i32.const 50)))
  (func (export "failed") (param i32 i32) (result i32)
    (unreachable))
  (func (export "slow") (param i32 i32) (result i32)
    (drop (call $sleep_ms (i32.const 3000)))
    (call $respond (i32.const 0) (i32.const 11)))
)
"#;

struct World {
    capture: Capture,
    keycloak: MockKeycloak,
    platform: PlatformProcess,
    tenant: Tenant,
    realm: String,
    _db: TestDb,
}

fn route(method: &str, path: &str, handler: &str, posture: Value) -> Value {
    json!({"method": method, "path": path, "handler": handler, "posture": posture})
}

fn orders() -> Value {
    let public = json!({"kind": "public", "reason": "integration test"});
    let mut manifest = common::wasm_manifest(ORDERS, &[]);
    manifest["routing"] = json!("strict");
    manifest["custom_routes"] = json!([
        route(
            "POST",
            "/orders/{id}/confirm",
            "ok",
            json!({"kind": "authenticated"})
        ),
        route("POST", "/orders/{id}/refuse", "refused", public.clone()),
        route("POST", "/orders/{id}/fail", "failed", public.clone()),
        route("POST", "/orders/{id}/wait", "slow", public),
    ]);
    manifest["observability"] = json!({"claims": ["org_id"]});
    manifest
}

impl World {
    async fn start() -> Option<Self> {
        let infra = infra().await?;
        let nats_url = infra.require_nats()?;
        let capture = Capture::start().await.expect("capture");
        let keycloak = MockKeycloak::start().await;
        let mut db = infra.create_database().await;
        let settings: Vec<_> = [
            ("KEYCLOAK_URL", keycloak.url.as_str()),
            ("KEYCLOAK_ISSUER", keycloak.issuer_base.as_str()),
        ]
        .into_iter()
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
        let world = Self {
            capture,
            keycloak,
            platform,
            tenant,
            realm,
            _db: db,
        };
        world.deploy().await;
        Some(world)
    }

    async fn deploy(&self) {
        let response = self
            .platform
            .http
            .post(format!("{}/api/services/deploy", self.platform.base_url))
            .header("authorization", self.key())
            .json(&json!({
                "manifest": orders(),
                "wasm_base64": base64::engine::general_purpose::STANDARD
                    .encode(wat::parse_str(GUEST).expect("the guest compiles")),
                "commit_hash": COMMIT,
                "api_version": 1,
            }))
            .send()
            .await
            .expect("deploy request");
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        assert_eq!(status, 200, "{body}");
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
        self.request(Method::POST, &self.svc(path))
            .header("authorization", authorization)
            .json(&json!({}))
            .send()
            .await
            .expect("request")
    }

    async fn record(&self, handler: &str) -> Signal {
        self.capture
            .log(&format!("the run record of {handler}"), |record| {
                is_run(record) && record.attribute(attribute::HANDLER) == Some(handler)
            })
            .await
            .expect("exported")
    }

    async fn span_of(&self, record: &Signal) -> Signal {
        self.capture
            .span("the request span of a run", |span| {
                span.span_id == record.span_id
            })
            .await
            .expect("exported")
    }

    fn runs(&self) -> Vec<Signal> {
        self.capture.logs().into_iter().filter(is_run).collect()
    }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answered_request_leaves_one_record_carried_by_its_request_span() {
    let Some(w) = World::start().await else {
        return;
    };
    let response = w.post("/orders/7/confirm", &w.bearer()).await;
    assert_eq!(response.status(), 200);
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|id| id.to_str().ok())
        .expect("the request id is echoed")
        .to_owned();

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
    ];
    assert_eq!(record.severity, "INFO");
    assert_fields(&record, &fields);
    assert_absent(&record, &[attribute::ERROR_TYPE, attribute::ERROR_MESSAGE]);
    assert!(
        record
            .attribute(attribute::DURATION_MS)
            .and_then(|ms| ms.parse::<f64>().ok())
            .is_some(),
        "{record:?}"
    );

    let span = w.span_of(&record).await;
    assert_eq!(span.trace_id, record.trace_id);
    assert_eq!(span.text, format!("{}/{ORDERS}/orders", w.tenant.slug));
    assert_eq!(span.status, "UNSET");
    assert_fields(&span, &fields);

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
async fn a_refused_request_is_an_info_record_without_an_error_class() {
    let Some(w) = World::start().await else {
        return;
    };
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
        ],
    );
    assert_absent(&record, &[attribute::ERROR_TYPE, attribute::ERROR_MESSAGE]);
    assert_eq!(w.span_of(&record).await.status, "UNSET");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_request_names_its_class_and_marks_its_span() {
    let Some(w) = World::start().await else {
        return;
    };
    assert_eq!(w.post("/orders/7/fail", &w.key()).await.status(), 500);

    let record = w.record("failed").await;
    assert_eq!(record.severity, "ERROR");
    assert_fields(
        &record,
        &[
            (attribute::OUTCOME, "failed"),
            (attribute::HTTP_RESPONSE_STATUS_CODE, "500"),
            (attribute::ERROR_TYPE, "trap"),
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
async fn a_crud_request_tallies_its_statements() {
    let Some(w) = World::start().await else {
        return;
    };
    let created = w
        .request(Method::POST, &w.svc("/items"))
        .header("authorization", w.key())
        .json(&json!({"title": "first"}))
        .send()
        .await
        .expect("request");
    assert_eq!(created.status(), 200);

    let record = w
        .capture
        .log("the run record of a create", |record| {
            is_run(record) && record.attribute(attribute::KIND) == Some("crud")
        })
        .await
        .expect("exported");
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
    assert_eq!(w.post("/orders/7/refuse", &w.key()).await.status(), 422);
    w.record("refused").await;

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
    let Some(w) = World::start().await else {
        return;
    };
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
