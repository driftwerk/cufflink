use crate::auth::extractor::AuthMethod;
use crate::auth::AuthUser;
use crate::router::postures::ServiceCaller;
use crate::runs::Running;
use crate::telemetry::{record_response, run_event, running, span_name_for_path};
use axum::{
    extract::Request,
    http::{header, HeaderMap, Method, StatusCode},
    middleware::Next,
    response::Response,
};
use cufflink_telemetry::run::{Failure, RunEnd, RunEvent};
use cufflink_telemetry::GaugeGuard;
use cufflink_types::event::{attribute, cut, MAX_VALUE_BYTES};
use opentelemetry::KeyValue;
use std::future::Future;
use std::time::Instant;
use tracing::Span;
use uuid::Uuid;

const MAX_USER_AGENT_BYTES: usize = 256;

/// The request layer: serves each request as a run and records its
/// duration under the route its handler resolved.
pub async fn http(request: Request, next: Next) -> Response {
    let method = method_label(request.method());
    let unresolved = span_name_for_path(request.method().as_str(), request.uri().path());
    let started = Instant::now();
    let _in_flight = GaugeGuard::enter(metrics::gauge!("cufflink_http_requests_in_flight"));
    let (response, resolved) = serve(&Span::current(), request, |request| next.run(request)).await;
    let route = resolved.unwrap_or(unresolved);
    metrics::histogram!(
        "cufflink_http_request_duration_seconds",
        "method" => method,
        "route" => route,
        "status_class" => status_class(response.status()),
    )
    .record(started.elapsed().as_secs_f64());
    response
}

/// Serves `request` through `inner` as one run under `root`, the request's
/// span: a request that leaves a record finishes its event with the answer,
/// or as [`Running`] finishes one dropped first. Answers the route name the
/// handler resolved.
pub(crate) async fn serve<F>(
    root: &Span,
    request: Request,
    inner: impl FnOnce(Request) -> F,
) -> (Response, Option<String>)
where
    F: Future<Output = Response>,
{
    let method = request_method(request.method());
    let finishing = Finishing {
        root: root.clone(),
        method,
        run: emits(request.uri().path())
            .then(|| Running::new(opened(root, method, request.headers()))),
    };
    let event = finishing.run.as_ref().map(|run| run.event().clone());
    let (response, route) = running(event, inner(request)).await;
    finishing.answered(&response);
    (response, route)
}

/// Whether a request to `path` is a run that leaves a record: one under
/// `/svc/` other than a service's `_meta/health` probe.
pub(crate) fn emits(path: &str) -> bool {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    match segments.as_slice() {
        ["svc", _, _, "_meta", "health"] => false,
        ["svc", ..] => true,
        _ => false,
    }
}

fn opened(root: &Span, method: &'static str, headers: &HeaderMap) -> RunEvent {
    let event = RunEvent::new(root.clone());
    event.set(attribute::HTTP_REQUEST_METHOD, method);
    if let Some(agent) = headers.get(header::USER_AGENT) {
        let agent = String::from_utf8_lossy(agent.as_bytes());
        event.set(
            attribute::USER_AGENT_ORIGINAL,
            cut(&agent, MAX_USER_AGENT_BYTES).into_owned(),
        );
    }
    event
}

struct Finishing {
    root: Span,
    method: &'static str,
    run: Option<Running>,
}

impl Finishing {
    fn answered(self, response: &Response) {
        match self.run {
            Some(run) => run.finish(RunEnd::Http {
                status: response.status().as_u16(),
                failure: response.extensions().get::<Failure>().cloned(),
            }),
            None => record_response(&self.root, self.method, response.status()),
        }
    }
}

/// Who called the current request, as the platform verified it: never a
/// name, an email or a username.
pub(crate) struct Caller<'a> {
    pub user: Option<&'a AuthUser>,
    pub partner: Option<Uuid>,
    pub call: Option<&'a ServiceCaller>,
}

impl Caller<'_> {
    /// Records the caller on the current run, with each of `claims` its
    /// token carries as a string, a number or a bool.
    pub(crate) fn record(&self, claims: &[String]) {
        if let Some(event) = run_event() {
            self.attributes(claims)
                .into_iter()
                .for_each(|kv| event.set(kv.key, kv.value));
        }
    }

    fn attributes(&self, claims: &[String]) -> Vec<KeyValue> {
        let method = match (self.call, self.partner, self.user.map(|u| &u.auth_method)) {
            (Some(_), _, _) => Some(("service", None)),
            (None, Some(partner), _) => Some(("api_key", Some(partner))),
            (None, None, Some(AuthMethod::ApiKey { id, .. })) => Some(("api_key", Some(*id))),
            (None, None, Some(AuthMethod::Jwt)) => Some(("jwt", None)),
            (None, None, None) => None,
        };
        let token = self
            .user
            .and_then(|user| user.token_info.as_ref())
            .map(|info| &info.claims);
        method
            .into_iter()
            .flat_map(|(method, key)| {
                [
                    Some(KeyValue::new(attribute::AUTH_METHOD, method)),
                    key.map(|key| KeyValue::new(attribute::AUTH_API_KEY_ID, key.to_string())),
                ]
            })
            .chain([
                self.user
                    .map(|user| KeyValue::new(attribute::USER_ID, user.subject.clone())),
                self.user
                    .filter(|user| user.is_service_account)
                    .map(|_| KeyValue::new(attribute::AUTH_SERVICE_ACCOUNT, true)),
                self.call
                    .map(|call| KeyValue::new(attribute::CALLER_SERVICE, call.service.clone())),
                self.call
                    .filter(|call| call.delegated.is_some())
                    .map(|_| KeyValue::new(attribute::CALLER_DELEGATED, true)),
            ])
            .flatten()
            .chain(claims.iter().filter_map(|name| {
                token
                    .and_then(|claims| claims.get(name))
                    .and_then(claim_value)
                    .map(|value| KeyValue::new(format!("{}{name}", attribute::CLAIM_PREFIX), value))
            }))
            .collect()
    }
}

fn claim_value(claim: &serde_json::Value) -> Option<opentelemetry::Value> {
    match claim {
        serde_json::Value::String(text) => Some(cut(text, MAX_VALUE_BYTES).into_owned().into()),
        serde_json::Value::Bool(flag) => Some((*flag).into()),
        serde_json::Value::Number(number) => number
            .as_i64()
            .map(Into::into)
            .or_else(|| number.as_f64().map(Into::into)),
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            None
        }
    }
}

fn known_method(method: &Method) -> Option<&'static str> {
    match *method {
        Method::GET => Some("GET"),
        Method::POST => Some("POST"),
        Method::PUT => Some("PUT"),
        Method::DELETE => Some("DELETE"),
        Method::PATCH => Some("PATCH"),
        Method::HEAD => Some("HEAD"),
        Method::OPTIONS => Some("OPTIONS"),
        Method::CONNECT => Some("CONNECT"),
        Method::TRACE => Some("TRACE"),
        _ => None,
    }
}

fn method_label(method: &Method) -> &'static str {
    known_method(method).unwrap_or("other")
}

fn request_method(method: &Method) -> &'static str {
    known_method(method).unwrap_or("_OTHER")
}

fn status_class(status: StatusCode) -> &'static str {
    match status.as_u16() / 100 {
        1 => "1xx",
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        _ => "5xx",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn measured(app: axum::Router, path: &str) -> (String, String) {
        use tower::ServiceExt;
        let recorder = cufflink_telemetry::metrics_builder()
            .expect("builder")
            .build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(
                    app.layer(axum::middleware::from_fn(http)).oneshot(
                        Request::get(path)
                            .body(axum::body::Body::empty())
                            .expect("request"),
                    ),
                )
                .expect("answered");
        });
        let rendered = handle.render();
        let label = |name: &str| {
            rendered
                .lines()
                .find(|line| line.starts_with("cufflink_http_request_duration_seconds_count"))
                .and_then(|line| line.split_once(&format!("{name}=\"")))
                .and_then(|(_, rest)| rest.split_once('"'))
                .map(|(value, _)| value.to_string())
                .unwrap_or_else(|| panic!("no {name} label in {rendered}"))
        };
        (label("route"), label("status_class"))
    }

    fn resolved(status: StatusCode) -> axum::Router {
        axum::Router::new().route(
            "/svc/{tenant}/{service}/{table}",
            axum::routing::get(move || async move {
                crate::telemetry::resolve(crate::telemetry::Resolved {
                    scope: &cufflink_telemetry::Scope::service("acme", "notes", 3),
                    leaf: "notes",
                    route: "/notes",
                    commit: None,
                });
                status
            }),
        )
    }

    #[test]
    fn a_request_is_labelled_by_the_route_its_handler_resolved() {
        for (status, class) in [
            (StatusCode::OK, "2xx"),
            (StatusCode::NOT_FOUND, "4xx"),
            (StatusCode::INTERNAL_SERVER_ERROR, "5xx"),
        ] {
            assert_eq!(
                measured(resolved(status), "/svc/acme/notes/notes"),
                ("acme/notes/notes".to_string(), class.to_string())
            );
        }
    }

    #[test]
    fn an_answer_given_before_a_handler_resolved_is_unmatched_with_its_status() {
        let limited = resolved(StatusCode::OK).layer(axum::middleware::from_fn(
            |_: Request, _: Next| async { StatusCode::TOO_MANY_REQUESTS },
        ));
        assert_eq!(
            measured(limited, "/svc/acme/notes/notes"),
            ("GET unmatched".to_string(), "4xx".to_string())
        );
        assert_eq!(
            measured(resolved(StatusCode::OK), "/svc/acme/zzz-9f3c"),
            ("GET unmatched".to_string(), "4xx".to_string())
        );
        assert_eq!(
            measured(resolved(StatusCode::OK), "/api/services"),
            ("GET /api/services".to_string(), "4xx".to_string())
        );
    }

    mod runs {
        use super::*;
        use crate::telemetry::support::{self, log_attribute, span_attribute, Exported};
        use opentelemetry::trace::Status;
        use opentelemetry_sdk::trace::SpanData;
        use std::time::Duration;

        fn resolving(leaf: &'static str, answer: Response) -> Response {
            crate::telemetry::resolve(crate::telemetry::Resolved {
                scope: &cufflink_telemetry::Scope::service("acme", "notes", 3),
                leaf,
                route: &format!("/{leaf}"),
                commit: Some("cfe69d4"),
            });
            answer
        }

        async fn panics() -> Response {
            use axum::response::IntoResponse;
            resolving("panics", StatusCode::OK.into_response());
            panic!("the handler panics")
        }

        fn app() -> axum::Router {
            use axum::response::IntoResponse;
            use axum::routing::get;
            axum::Router::new()
                .route(
                    "/svc/{tenant}/{service}/ok",
                    get(|| async { resolving("ok", StatusCode::OK.into_response()) }),
                )
                .route(
                    "/svc/{tenant}/{service}/trap",
                    get(|| async {
                        resolving(
                            "trap",
                            crate::errors::PlatformError::Execution {
                                class: cufflink_telemetry::run::ErrorClass::Trap,
                                message: "WASM execution error: WASM trap: unreachable".into(),
                                unanswered: None,
                            }
                            .into_response(),
                        )
                    }),
                )
                .route(
                    "/svc/{tenant}/{service}/_meta/health",
                    get(|| async { resolving("_meta/health", StatusCode::OK.into_response()) }),
                )
                .route(
                    "/svc/{tenant}/{service}/slow",
                    get(|| async {
                        resolving("slow", StatusCode::OK.into_response());
                        std::future::pending::<Response>().await
                    }),
                )
                .route("/svc/{tenant}/{service}/panics", get(panics))
                .layer(axum::middleware::from_fn(http))
                .layer(
                    tower_http::trace::TraceLayer::new_for_http().make_span_with(
                        |request: &Request| {
                            crate::telemetry::request_span(
                                request.method(),
                                request.uri().path(),
                                request.headers(),
                            )
                        },
                    ),
                )
        }

        fn exported(path: &str, serve: impl AsyncFnOnce(Request)) -> Exported {
            let request = Request::get(path)
                .header(header::USER_AGENT, "probe/1.0")
                .body(axum::body::Body::empty())
                .expect("request");
            support::exported_by(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .expect("runtime");
                runtime.block_on(serve(request));
            })
        }

        fn served(path: &str) -> Exported {
            use tower::ServiceExt;
            exported(path, async |request| {
                let _ =
                    tokio::time::timeout(Duration::from_millis(50), app().oneshot(request)).await;
            })
        }

        fn panicked(path: &str) -> Exported {
            use tower::ServiceExt;
            exported(path, async |request| {
                let joined = tokio::spawn(app().oneshot(request)).await;
                assert!(joined.is_err_and(|error| error.is_panic()));
            })
        }

        fn records(exported: &Exported) -> Vec<&opentelemetry_sdk::logs::SdkLogRecord> {
            exported
                .logs
                .iter()
                .filter(|record| log_attribute(record, attribute::EVENT).as_deref() == Some("run"))
                .collect()
        }

        fn statuses(span: &SpanData) -> usize {
            span.attributes
                .iter()
                .filter(|kv| kv.key.as_str() == attribute::HTTP_RESPONSE_STATUS_CODE)
                .count()
        }

        #[test]
        fn a_run_finishes_its_event_once_on_its_request_span() {
            let exported = served("/svc/acme/notes/ok");
            let span = exported.span("acme/notes/ok");
            assert_eq!(statuses(span), 1);
            let [record] = records(&exported)[..] else {
                panic!("one run record");
            };
            assert_eq!(
                record
                    .attributes_iter()
                    .find(|(key, _)| key.as_str() == attribute::HTTP_RESPONSE_STATUS_CODE)
                    .map(|(_, value)| value),
                Some(&opentelemetry::logs::AnyValue::Int(200))
            );
            assert_eq!(
                span_attribute(span, attribute::HTTP_RESPONSE_STATUS_CODE).as_deref(),
                Some("200")
            );
            for (name, value) in [
                (attribute::HTTP_REQUEST_METHOD, "GET"),
                (attribute::HTTP_ROUTE, "/ok"),
                (attribute::OUTCOME, "ok"),
                (attribute::COMMIT, "cfe69d4"),
                (attribute::USER_AGENT_ORIGINAL, "probe/1.0"),
            ] {
                assert_eq!(
                    log_attribute(record, name).as_deref(),
                    Some(value),
                    "{name}"
                );
                assert_eq!(span_attribute(span, name).as_deref(), Some(value), "{name}");
            }
            assert_eq!(span.status, Status::Unset);
        }

        #[test]
        fn a_failed_run_names_its_class_and_marks_its_span() {
            let exported = served("/svc/acme/notes/trap");
            let span = exported.span("acme/notes/trap");
            let [record] = records(&exported)[..] else {
                panic!("one run record");
            };
            assert_eq!(record.severity_text(), Some("ERROR"));
            for (name, value) in [
                (attribute::OUTCOME, "failed"),
                (attribute::ERROR_TYPE, "trap"),
                (
                    attribute::ERROR_MESSAGE,
                    "WASM execution error: WASM trap: unreachable",
                ),
            ] {
                assert_eq!(
                    log_attribute(record, name).as_deref(),
                    Some(value),
                    "{name}"
                );
            }
            assert_eq!(statuses(span), 1);
            assert!(matches!(span.status, Status::Error { .. }));
        }

        #[test]
        fn a_health_probe_leaves_no_record_and_its_span_keeps_its_status() {
            let exported = served("/svc/acme/notes/_meta/health");
            assert!(records(&exported).is_empty());
            let span = exported.span("acme/notes/_meta/health");
            assert_eq!(statuses(span), 1);
            assert_eq!(
                span_attribute(span, attribute::HTTP_RESPONSE_STATUS_CODE).as_deref(),
                Some("200")
            );
        }

        #[test]
        fn a_request_dropped_before_its_answer_is_cancelled() {
            let exported = served("/svc/acme/notes/slow");
            let [record] = records(&exported)[..] else {
                panic!("one run record");
            };
            assert_eq!(record.severity_text(), Some("INFO"));
            assert_eq!(
                log_attribute(record, attribute::OUTCOME).as_deref(),
                Some("cancelled")
            );
            assert_eq!(
                log_attribute(record, attribute::ERROR_TYPE).as_deref(),
                Some("cancelled")
            );
            assert_eq!(statuses(exported.span("acme/notes/slow")), 0);
        }

        #[test]
        fn a_request_a_panic_drops_is_a_failure_of_the_platforms() {
            let exported = panicked("/svc/acme/notes/panics");
            let [record] = records(&exported)[..] else {
                panic!("one run record");
            };
            assert_eq!(record.severity_text(), Some("ERROR"));
            for (name, value) in [
                (attribute::OUTCOME, "failed"),
                (attribute::ERROR_TYPE, "internal"),
                (
                    attribute::ERROR_MESSAGE,
                    "the platform panicked during the run",
                ),
            ] {
                assert_eq!(
                    log_attribute(record, name).as_deref(),
                    Some(value),
                    "{name}"
                );
            }
            let span = exported.span("acme/notes/panics");
            assert_eq!(statuses(span), 0);
            assert!(matches!(span.status, Status::Error { .. }));
        }
    }

    mod callers {
        use super::*;
        use crate::auth::service_identity::Delegation;
        use serde_json::json;

        fn attributes(caller: Caller<'_>, claims: &[&str]) -> Vec<(String, String)> {
            let claims: Vec<String> = claims.iter().map(|claim| claim.to_string()).collect();
            caller
                .attributes(&claims)
                .into_iter()
                .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                .collect()
        }

        fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
            expected
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect()
        }

        fn clara() -> AuthUser {
            let acme = crate::tenant_catalog::tests::tenant("acme", Some("acme"));
            let mut user = crate::auth::delegation::tests::user(&acme);
            if let Some(token) = user.token_info.as_mut() {
                token.claims.extend([
                    ("org_id".to_string(), json!("o-17")),
                    ("seats".to_string(), json!(3)),
                    ("ratio".to_string(), json!(0.5)),
                    ("beta".to_string(), json!(true)),
                    ("note".to_string(), json!("n".repeat(300))),
                    ("groups".to_string(), json!(["a"])),
                    ("profile".to_string(), json!({ "a": 1 })),
                    ("gone".to_string(), json!(null)),
                ]);
            }
            user
        }

        fn calling(delegated: Option<&AuthUser>) -> ServiceCaller {
            ServiceCaller {
                service: "catalog-service".into(),
                on_behalf_of: delegated.map(|user| user.subject.clone()),
                depth: 1,
                remaining: std::time::Duration::from_secs(5),
                delegated: delegated.and_then(Delegation::of),
            }
        }

        #[test]
        fn a_token_names_its_subject_and_the_claims_the_manifest_names() {
            let clara = clara();
            let recorded = attributes(
                Caller {
                    user: Some(&clara),
                    partner: None,
                    call: None,
                },
                &[
                    "org_id", "seats", "ratio", "beta", "note", "groups", "profile", "gone",
                    "missing",
                ],
            );
            let note = format!("{}…", "n".repeat(253));
            assert_eq!(
                recorded,
                pairs(&[
                    ("cufflink.auth.method", "jwt"),
                    ("user.id", "clara"),
                    ("cufflink.claim.org_id", "o-17"),
                    ("cufflink.claim.seats", "3"),
                    ("cufflink.claim.ratio", "0.5"),
                    ("cufflink.claim.beta", "true"),
                    ("cufflink.claim.note", &note),
                ])
            );
            assert!(recorded
                .iter()
                .all(|(_, value)| !value.contains("Clara Clerk") && !value.contains('@')));
        }

        #[test]
        fn a_key_names_its_id_and_a_service_call_its_caller() {
            let key = Uuid::from_u128(7);
            let mut keyed = clara();
            keyed.auth_method = AuthMethod::ApiKey {
                id: key,
                user_sub: None,
            };
            keyed.token_info = None;
            keyed.is_service_account = true;
            assert_eq!(
                attributes(
                    Caller {
                        user: Some(&keyed),
                        partner: None,
                        call: None,
                    },
                    &["org_id"],
                ),
                pairs(&[
                    ("cufflink.auth.method", "api_key"),
                    ("cufflink.auth.api_key_id", &key.to_string()),
                    ("user.id", "clara"),
                    ("cufflink.auth.service_account", "true"),
                ])
            );
            assert_eq!(
                attributes(
                    Caller {
                        user: None,
                        partner: Some(key),
                        call: None,
                    },
                    &[],
                ),
                pairs(&[
                    ("cufflink.auth.method", "api_key"),
                    ("cufflink.auth.api_key_id", &key.to_string()),
                ])
            );
            let clara = clara();
            let delegated = calling(Some(&clara));
            assert_eq!(
                attributes(
                    Caller {
                        user: Some(&clara),
                        partner: None,
                        call: Some(&delegated),
                    },
                    &[],
                ),
                pairs(&[
                    ("cufflink.auth.method", "service"),
                    ("user.id", "clara"),
                    ("cufflink.caller.service", "catalog-service"),
                    ("cufflink.caller.delegated", "true"),
                ])
            );
            let undelegated = calling(None);
            assert_eq!(
                attributes(
                    Caller {
                        user: None,
                        partner: None,
                        call: Some(&undelegated),
                    },
                    &[],
                ),
                pairs(&[
                    ("cufflink.auth.method", "service"),
                    ("cufflink.caller.service", "catalog-service"),
                ])
            );
            assert!(attributes(
                Caller {
                    user: None,
                    partner: None,
                    call: None,
                },
                &["org_id"],
            )
            .is_empty());
        }
    }

    #[test]
    fn status_classes_cover_every_range() {
        assert_eq!(status_class(StatusCode::CONTINUE), "1xx");
        assert_eq!(status_class(StatusCode::OK), "2xx");
        assert_eq!(status_class(StatusCode::NOT_MODIFIED), "3xx");
        assert_eq!(status_class(StatusCode::NOT_FOUND), "4xx");
        assert_eq!(status_class(StatusCode::BAD_GATEWAY), "5xx");
    }

    #[test]
    fn method_labels_are_bounded_to_the_standard_set() {
        assert_eq!(method_label(&Method::GET), "GET");
        assert_eq!(method_label(&Method::PATCH), "PATCH");
        assert_eq!(method_label(&Method::TRACE), "TRACE");
        let extension = Method::from_bytes(b"PROPFIND").expect("extension method");
        assert_eq!(method_label(&extension), "other");
        let junk = Method::from_bytes(b"X-ANYTHING-GOES").expect("extension method");
        assert_eq!(method_label(&junk), "other");
        assert_eq!(request_method(&Method::PATCH), "PATCH");
        assert_eq!(request_method(&extension), "_OTHER");
    }

    #[test]
    fn only_a_request_under_svc_other_than_a_health_probe_leaves_a_record() {
        for path in [
            "/svc/acme/notes/_fn/create_note",
            "/svc/acme/notes/notes",
            "/svc/acme/notes/notes/97c9e5c1-3f4a-4d0f-a53a-2273c4be3aad",
            "/svc/acme/notes/graphql",
            "/svc/acme/notes/_meta/openapi.json",
            "/svc/acme/notes/_meta/health/extra",
            "/svc/acme/_jobs/97c9e5c1-3f4a-4d0f-a53a-2273c4be3aad",
            "/svc/acme/zzz-9f3c",
            "/svc/",
            "/svc",
        ] {
            assert!(emits(path), "{path}");
        }
        for path in [
            "/svc/acme/notes/_meta/health",
            "/svc/acme/notes/_meta/health/",
            "/health",
            "/ready",
            "/metrics",
            "/api/version",
            "/api/runner/jobs",
            "/svcx/acme/notes/notes",
            "/wp-admin/setup.php",
            "/",
        ] {
            assert!(!emits(path), "{path}");
        }
    }
}
