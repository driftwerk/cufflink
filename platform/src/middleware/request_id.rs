use crate::auth::service_identity;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use std::str::FromStr;
use tower_http::request_id::PropagateRequestIdLayer;

pub const HEADER: &str = "x-request-id";
pub const NAME: &str = "X-Request-Id";
const MAX_LEN: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Inbound {
    #[default]
    Keep,
    Mint,
}

impl FromStr for Inbound {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "keep" => Ok(Self::Keep),
            "mint" => Ok(Self::Mint),
            other => Err(format!("'{other}' is not one of keep, mint")),
        }
    }
}

pub fn well_formed(id: &[u8]) -> bool {
    (1..=MAX_LEN).contains(&id.len())
        && id
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

pub fn minted() -> String {
    uuid::Uuid::new_v4().hyphenated().to_string()
}

pub fn carried<'a>(headers: impl IntoIterator<Item = (&'a str, &'a str)>) -> Option<&'a str> {
    headers
        .into_iter()
        .find(|(name, value)| name.eq_ignore_ascii_case(HEADER) && well_formed(value.as_bytes()))
        .map(|(_, value)| value)
}

pub fn of_message(headers: Option<&async_nats::HeaderMap>) -> Option<&str> {
    carried(
        headers
            .into_iter()
            .flat_map(async_nats::HeaderMap::iter)
            .flat_map(|(name, values)| {
                values
                    .iter()
                    .map(move |value| (name.as_ref(), value.as_str()))
            }),
    )
}

pub fn of_message_or_minted(headers: Option<&async_nats::HeaderMap>) -> String {
    of_message(headers).map_or_else(minted, str::to_owned)
}

fn chosen(inbound: Inbound, headers: &HeaderMap) -> Option<HeaderValue> {
    let trusted = inbound == Inbound::Keep || headers.contains_key(service_identity::HEADER);
    headers
        .get_all(HEADER)
        .iter()
        .find(|value| well_formed(value.as_bytes()))
        .filter(|_| trusted)
        .cloned()
        .or_else(|| HeaderValue::try_from(minted()).ok())
}

pub async fn accept(State(inbound): State<Inbound>, mut request: Request, next: Next) -> Response {
    match chosen(inbound, request.headers()) {
        Some(id) => request.headers_mut().insert(HEADER, id),
        None => request.headers_mut().remove(HEADER),
    };
    next.run(request).await
}

pub fn propagate_layer() -> PropagateRequestIdLayer {
    PropagateRequestIdLayer::x_request_id()
}

pub fn request_id(headers: &HeaderMap) -> Option<&str> {
    headers.get(HEADER).and_then(|v| v.to_str().ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    fn is_minted(id: &str) -> bool {
        uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.hyphenated().to_string() == id)
    }

    async fn answered(inbound: Inbound, sent: &[(&str, &[u8])]) -> (String, Vec<String>) {
        let app = Router::new()
            .route(
                "/",
                get(|headers: HeaderMap| async move {
                    headers
                        .get_all(HEADER)
                        .iter()
                        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
                        .collect::<Vec<_>>()
                        .join("\n")
                }),
            )
            .layer(propagate_layer())
            .layer(axum::middleware::from_fn_with_state(inbound, accept));
        let request = sent
            .iter()
            .fold(Request::get("/"), |request, (name, value)| {
                request.header(
                    *name,
                    HeaderValue::from_bytes(value).expect("a header value"),
                )
            })
            .body(Body::empty())
            .expect("a request");
        let response = app.oneshot(request).await.expect("answered");
        let echoed = response
            .headers()
            .get_all(HEADER)
            .iter()
            .map(|value| value.to_str().expect("text").to_owned())
            .collect::<Vec<_>>();
        let seen = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("a body");
        (String::from_utf8(seen.to_vec()).expect("text"), echoed)
    }

    #[tokio::test]
    async fn a_well_formed_id_is_kept_and_echoed() {
        for id in ["req-1", "a.b_c:d-E9", &"x".repeat(MAX_LEN)] {
            assert_eq!(
                answered(Inbound::Keep, &[(HEADER, id.as_bytes())]).await,
                (id.to_owned(), vec![id.to_owned()]),
                "{id}"
            );
        }
    }

    #[tokio::test]
    async fn anything_else_is_replaced_by_a_minted_id_the_response_echoes() {
        let long = "x".repeat(MAX_LEN + 1);
        for sent in [
            &b""[..],
            long.as_bytes(),
            b"req 1",
            b"<script>",
            "caf\u{e9}".as_bytes(),
            b"caf\xe9",
        ] {
            let (seen, echoed) = answered(Inbound::Keep, &[(HEADER, sent)]).await;
            assert!(is_minted(&seen), "{sent:?}: {seen}");
            assert_eq!(echoed, [seen], "{sent:?}");
        }
        let (seen, echoed) = answered(Inbound::Keep, &[]).await;
        assert!(is_minted(&seen), "{seen}");
        assert_eq!(echoed, [seen]);
    }

    #[tokio::test]
    async fn the_first_well_formed_id_of_several_is_the_one_every_reader_sees() {
        assert_eq!(
            answered(
                Inbound::Keep,
                &[
                    (HEADER, b"bad id"),
                    ("X-Request-Id", b"req-2"),
                    (HEADER, b"req-3")
                ]
            )
            .await,
            ("req-2".to_owned(), vec!["req-2".to_owned()])
        );
    }

    #[tokio::test]
    async fn mint_keeps_an_id_only_on_a_service_call() {
        let (seen, echoed) = answered(Inbound::Mint, &[(HEADER, b"req-1")]).await;
        assert!(is_minted(&seen), "{seen}");
        assert_eq!(echoed, [seen]);
        assert_eq!(
            answered(
                Inbound::Mint,
                &[(HEADER, b"req-1"), (service_identity::HEADER, b"token")]
            )
            .await,
            ("req-1".to_owned(), vec!["req-1".to_owned()])
        );
        let (seen, _) = answered(
            Inbound::Mint,
            &[(HEADER, b"req 1"), (service_identity::HEADER, b"token")],
        )
        .await;
        assert!(is_minted(&seen), "{seen}");
    }

    #[test]
    fn the_setting_is_keep_or_mint() {
        assert_eq!(Inbound::default(), Inbound::Keep);
        assert_eq!(" Keep ".parse(), Ok(Inbound::Keep));
        assert_eq!("MINT".parse(), Ok(Inbound::Mint));
        assert_eq!(
            "trust".parse::<Inbound>(),
            Err("'trust' is not one of keep, mint".to_owned())
        );
    }

    #[test]
    fn a_message_carries_its_first_well_formed_id_under_any_casing() {
        let message = |headers: &[(&str, &str)]| {
            headers
                .iter()
                .fold(async_nats::HeaderMap::new(), |mut map, (name, value)| {
                    map.append(*name, *value);
                    map
                })
        };
        assert_eq!(
            of_message(Some(&message(&[
                ("traceparent", "00-1-2-01"),
                ("X-REQUEST-ID", "req 1"),
                ("X-REQUEST-ID", "req-2"),
            ]))),
            Some("req-2")
        );
        assert_eq!(
            of_message(Some(&message(&[("x-request-id", "req-3")]))),
            Some("req-3")
        );
        assert_eq!(of_message(Some(&message(&[(HEADER, "<script>")]))), None);
        assert_eq!(of_message(None), None);
        assert_eq!(
            of_message_or_minted(Some(&message(&[(NAME, "req-4")]))),
            "req-4"
        );
        assert!(is_minted(&of_message_or_minted(None)));
        assert_ne!(of_message_or_minted(None), of_message_or_minted(None));
    }

    #[test]
    fn a_carrier_is_read_without_regard_to_case() {
        assert_eq!(
            carried([("Traceparent", "00-1-2-01"), ("X-Request-ID", "req-5")]),
            Some("req-5")
        );
        assert_eq!(carried([("x-request-idx", "req-6")]), None);
    }
}
