use cufflink_testkit as common;

use axum::http::HeaderMap;
use axum::routing::get;
use axum::Router;
use common::otlp::{Capture, Signal};
use common::request_id::is_minted;
use common::service_identity::{self, Claims, KEYS};
use common::{infra, PlatformProcess, Tenant, TestDb};
use cufflink_test_guests::Profile;
use reqwest::Method;
use serde_json::{json, Value};

const REQUEST_ID: &str = "request.id";
const SERVICE_IDENTITY: &str = cufflink_platform::auth::service_identity::HEADER;
fn token(tenant_id: uuid::Uuid) -> String {
    service_identity::token(&Claims {
        target_service: "notes".into(),
        path: "/_meta/health".into(),
        ..service_identity::claims(tenant_id)
    })
}

struct World {
    capture: Capture,
    platform: PlatformProcess,
    tenant: Tenant,
    db: TestDb,
}

impl World {
    async fn start(settings: &[(&str, &str)]) -> Option<Self> {
        let infra = infra().await?;
        let nats_url = infra.require_nats()?;
        let capture = Capture::start().await.expect("capture");
        let mut db = infra.create_database().await;
        let settings: Vec<_> = settings.iter().copied().chain(capture.env()).collect();
        let platform = PlatformProcess::start(&db.url, Some(nats_url), &settings).await;
        platform.wait_ready().await;
        Some(Self {
            tenant: db.mint_tenant().await,
            capture,
            platform,
            db,
        })
    }

    async fn deploy(&self, manifest: &Value, wasm: &[u8]) {
        let (status, body) = self
            .platform
            .deploy_module(&self.tenant, manifest, wasm)
            .await;
        assert_eq!(status, 200, "{body}");
    }

    async fn sent(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> reqwest::Response {
        let request = headers.iter().fold(
            self.platform
                .http
                .request(
                    method,
                    format!("{}/svc/{}{path}", self.platform.base_url, self.tenant.slug),
                )
                .header("authorization", format!("ApiKey {}", self.tenant.api_key)),
            |request, (name, value)| request.header(*name, *value),
        );
        match body {
            Some(body) => request.json(body),
            None => request,
        }
        .send()
        .await
        .expect("request")
    }

    async fn called(&self, path: &str, request_id: &str, body: &Value) -> Value {
        let response = self
            .sent(
                Method::POST,
                path,
                &[("x-request-id", request_id)],
                Some(body),
            )
            .await;
        assert_eq!(response.status().as_u16(), 200, "{path}");
        assert_eq!(echoed(&response).as_deref(), Some(request_id));
        response.json().await.expect("json body")
    }

    async fn span(&self, name: &str, kind: &str) -> Signal {
        self.capture
            .span(&format!("the span {name} of kind {kind}"), |span| {
                span.text == name && span.attribute("cufflink.kind") == Some(kind)
            })
            .await
            .expect("exported")
    }

    fn named(&self, service: &str, leaf: &str) -> String {
        format!("{}/{service}/{leaf}", self.tenant.slug)
    }
}

fn echoed(response: &reqwest::Response) -> Option<String> {
    let echoed: Vec<String> = response
        .headers()
        .get_all("x-request-id")
        .iter()
        .map(|value| value.to_str().expect("text").to_owned())
        .collect();
    match &echoed[..] {
        [one] => Some(one.clone()),
        [] => None,
        many => panic!("{} ids echoed: {many:?}", many.len()),
    }
}

async fn upstream() -> String {
    let app = Router::new().route(
        "/echo",
        get(|headers: HeaderMap| async move {
            headers
                .get_all("x-request-id")
                .iter()
                .map(|value| value.to_str().unwrap_or_default().to_owned())
                .collect::<Vec<_>>()
                .join(",")
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("addr"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    base
}

fn text(bytes: &Value) -> String {
    String::from_utf8(
        bytes
            .as_array()
            .unwrap_or_else(|| panic!("no body: {bytes}"))
            .iter()
            .map(|byte| u8::try_from(byte.as_u64().expect("byte")).expect("byte"))
            .collect(),
    )
    .expect("utf8")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outbox_event_carries_its_request_id_and_trace_to_its_consumer() {
    let Some(w) = World::start(&[("CONSUMER_RECONCILE_INTERVAL_SECS", "1")]).await else {
        return;
    };
    let admin = format!("ApiKey {}", w.db.mint_admin_key().await);
    let (status, body) = w
        .platform
        .send(
            Method::PUT,
            &format!("/api/tenants/{}/policies", w.tenant.slug),
            &admin,
            Some(&json!({"policies": {"outbox": {"mode": "enforce"}}})),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let mut manifest = common::wasm_manifest("notes", &[]);
    manifest["subscriptions"] = json!([{
        "subject": "dw.{tenant}.notes.items.created", "handler": "say", "handler_type": "wasm",
    }]);
    w.deploy(&manifest, &common::guest::module_bytes()).await;
    common::until_loops(&[&w.platform], 1.0)
        .await
        .expect("in time");

    let response = w
        .sent(
            Method::POST,
            "/notes/items",
            &[("x-request-id", "test-req-1")],
            Some(&json!({"title": "first"})),
        )
        .await;
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(echoed(&response).as_deref(), Some("test-req-1"));

    let request = w.span(&w.named("notes", "items"), "crud").await;
    assert_eq!(request.attribute(REQUEST_ID), Some("test-req-1"));
    let delivery = w.span(&w.named("notes", "say"), "subscription").await;
    assert_eq!(delivery.attribute(REQUEST_ID), Some("test-req-1"));
    assert_eq!(
        delivery.trace_id, request.trace_id,
        "the consumer continues the trace the row was written under"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_in_process_service_call_carries_its_callers_request_id_over_a_guests_own() {
    let Some(wasm) = common::sdk::sdk_guest("service-call", Profile::Debug) else {
        return;
    };
    let Some(w) = World::start(&[]).await else {
        return;
    };
    let routes = [("relay", "/relay"), ("echo", "/echo")];
    for service in ["caller-svc", "target-svc"] {
        w.deploy(&common::wasm_manifest(service, &routes), &wasm)
            .await;
    }

    let relayed = w
        .called(
            "/caller-svc/_fn/relay",
            "test-req-2",
            &json!({
                "service": "target-svc", "method": "POST", "path": "/_fn/echo",
                "headers": {"X-Request-Id": "forged"}, "body": {},
            }),
        )
        .await;
    assert_eq!(relayed["status"], 200, "{relayed}");

    let caller = w.span(&w.named("caller-svc", "relay"), "route").await;
    let callee = w.span(&w.named("target-svc", "echo"), "route").await;
    assert_eq!(caller.attribute(REQUEST_ID), Some("test-req-2"));
    let calls = w
        .capture
        .log("the caller's run record", |record| {
            record.attribute("cufflink.event") == Some("run")
                && record.attribute("cufflink.service") == Some("caller-svc")
        })
        .await
        .expect("exported");
    assert_eq!(calls.attribute("cufflink.service_calls"), Some("1"));
    assert!(
        calls
            .attribute("cufflink.service_call.duration_ms")
            .and_then(|ms| ms.parse::<f64>().ok())
            .is_some(),
        "{calls:?}"
    );
    assert_eq!(callee.attribute(REQUEST_ID), Some("test-req-2"));
    assert_eq!(callee.trace_id, caller.trace_id);

    let record = w
        .capture
        .log("the callee's run record", |record| {
            record.attribute("cufflink.event") == Some("run")
                && record.attribute("cufflink.service") == Some("target-svc")
        })
        .await
        .expect("exported");
    assert_eq!(record.attribute(REQUEST_ID), Some("test-req-2"));
    assert_eq!(record.attribute("cufflink.handler"), Some("echo"));
    assert_eq!(
        record.attribute("cufflink.caller.service"),
        Some("caller-svc")
    );
    assert_eq!(record.span_id, callee.span_id, "the callee's own record");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_carries_the_request_id_unless_the_guest_set_its_own() {
    let Some(wasm) = common::sdk::sdk_guest("http-v2", Profile::Debug) else {
        return;
    };
    let Some(w) = World::start(&[]).await else {
        return;
    };
    w.deploy(
        &common::wasm_manifest("receipts", &[("fetch", "/fetch"), ("legacy", "/legacy")]),
        &wasm,
    )
    .await;
    let echo = format!("{}/echo", upstream().await);

    let fetched = |headers: Value| json!({"method": "GET", "url": echo, "headers": headers});
    let carried = w
        .called("/receipts/_fn/fetch", "test-req-3", &fetched(json!([])))
        .await;
    assert_eq!(text(&carried["body"]), "test-req-3", "{carried}");
    let own = w
        .called(
            "/receipts/_fn/fetch",
            "test-req-3",
            &fetched(json!([["x-REQUEST-id", "guest-own"]])),
        )
        .await;
    assert_eq!(text(&own["body"]), "guest-own", "{own}");
    let legacy = w
        .called("/receipts/_fn/legacy", "test-req-4", &json!({"url": echo}))
        .await;
    assert_eq!(legacy["body"], "test-req-4", "{legacy}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_malformed_incoming_id_is_replaced_and_the_response_echoes_the_replacement() {
    let Some(w) = World::start(&[]).await else {
        return;
    };
    let long = "x".repeat(65);
    for sent in [long.as_str(), "<script>", "req 1", ""] {
        let response = w
            .sent(
                Method::GET,
                "/notes/_meta/health",
                &[("x-request-id", sent)],
                None,
            )
            .await;
        let id = echoed(&response).expect("an id");
        assert!(is_minted(&id), "{sent:?} answered {id}");
    }
    let kept = w
        .sent(
            Method::GET,
            "/notes/_meta/health",
            &[("x-request-id", "edge-7f3a:1")],
            None,
        )
        .await;
    assert_eq!(echoed(&kept).as_deref(), Some("edge-7f3a:1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_mint_only_a_service_call_keeps_its_id() {
    let Some(w) = World::start(&[
        ("CUFFLINK_REQUEST_ID_INBOUND", "mint"),
        ("CUFFLINK_SERVICE_IDENTITY_KEYS", KEYS),
    ])
    .await
    else {
        return;
    };
    let world = &w;
    let health = |headers: Vec<(&'static str, String)>| async move {
        let headers: Vec<(&str, &str)> = headers
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let response = world
            .sent(Method::GET, "/notes/_meta/health", &headers, None)
            .await;
        echoed(&response).expect("an id")
    };
    for forged in [None, Some("cfsi1.k.p.s".to_owned())] {
        let id = health(
            std::iter::once(("x-request-id", "test-req-5".to_owned()))
                .chain(forged.map(|token| (SERVICE_IDENTITY, token)))
                .collect(),
        )
        .await;
        assert!(is_minted(&id), "{id}");
    }
    assert_eq!(
        health(vec![
            ("x-request-id", "test-req-6".to_owned()),
            (SERVICE_IDENTITY, token(w.tenant.id)),
        ])
        .await,
        "test-req-6"
    );
}
