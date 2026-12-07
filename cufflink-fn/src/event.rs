//! Fields on the current run's event: the one record the platform writes
//! when a handler's run ends, and its root span.
//!
//! ```rust,ignore
//! use cufflink_fn::prelude::*;
//!
//! event::set("order.id", order_id.as_str());
//! event::extend(&[("order.total", total.into()), ("order.lines", lines.len().into())]);
//! ```
//!
//! A key is 1–64 bytes of `[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*`, outside the
//! platform's names ([`check_key`]). A run holds 48 keys and 4 KiB of
//! values; a string is cut to 256 bytes. What breaks a rule is dropped and
//! counted, and the handler goes on: none of these calls can fail. Record
//! ids, codes and amounts, never personal data.

#[cfg(target_arch = "wasm32")]
use crate::{ffi, host_buffer};
use cufflink_types::event::attribute;
pub use cufflink_types::event::{check_key, KeyError};
use std::borrow::Cow;

/// A field's value: a string, an integer, a finite float or a bool.
#[derive(Debug, Clone, PartialEq)]
pub enum Value<'a> {
    Str(Cow<'a, str>),
    I64(i64),
    F64(f64),
    Bool(bool),
}

impl<'a> From<&'a str> for Value<'a> {
    fn from(text: &'a str) -> Self {
        Self::Str(Cow::Borrowed(text))
    }
}

impl<'a> From<&'a String> for Value<'a> {
    fn from(text: &'a String) -> Self {
        Self::Str(Cow::Borrowed(text))
    }
}

impl From<String> for Value<'_> {
    fn from(text: String) -> Self {
        Self::Str(Cow::Owned(text))
    }
}

impl From<i64> for Value<'_> {
    fn from(number: i64) -> Self {
        Self::I64(number)
    }
}

impl From<i32> for Value<'_> {
    fn from(number: i32) -> Self {
        Self::I64(number.into())
    }
}

impl From<u32> for Value<'_> {
    fn from(number: u32) -> Self {
        Self::I64(number.into())
    }
}

impl From<usize> for Value<'_> {
    fn from(number: usize) -> Self {
        Self::I64(i64::try_from(number).unwrap_or(i64::MAX))
    }
}

impl From<f64> for Value<'_> {
    fn from(number: f64) -> Self {
        Self::F64(number)
    }
}

impl From<bool> for Value<'_> {
    fn from(flag: bool) -> Self {
        Self::Bool(flag)
    }
}

impl Value<'_> {
    fn json(&self) -> serde_json::Value {
        match self {
            Self::Str(text) => text.as_ref().into(),
            Self::I64(number) => (*number).into(),
            Self::F64(number) => (*number).into(),
            Self::Bool(flag) => (*flag).into(),
        }
    }
}

/// The body every host call of fields takes: one JSON object of scalars.
pub(crate) fn body(fields: &[(&str, Value<'_>)]) -> Vec<u8> {
    serde_json::Value::Object(
        fields
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.json()))
            .collect(),
    )
    .to_string()
    .into_bytes()
}

/// Sets `key` on the run's event; setting it again replaces its value.
pub fn set<'a>(key: &str, value: impl Into<Value<'a>>) {
    extend(&[(key, value.into())]);
}

/// Sets every field in one host call.
pub fn extend(fields: &[(&str, Value<'_>)]) {
    let body = body(fields);
    #[cfg(target_arch = "wasm32")]
    unsafe {
        ffi::cufflink_event_set(body.as_ptr() as i32, body.len() as i32);
    }
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(host) = crate::host::event() {
        host.set(&body);
    }
}

/// The run's domain error code, `cufflink.error.code`, on any outcome: 1–64
/// bytes of `[a-z0-9_.]`.
pub fn error_code(code: &str) {
    set(attribute::ERROR_CODE, code);
}

/// Says the run found nothing to do. A schedule's run that is idle and ends
/// well leaves no record; on any other run the record says `cufflink.idle`.
pub fn idle() {
    #[cfg(target_arch = "wasm32")]
    unsafe {
        ffi::cufflink_event_idle();
    }
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(host) = crate::host::event() {
        host.idle();
    }
}

/// The headers that carry the run's trace and request id, as the platform
/// writes them on its own messages: what a guest stores as the `headers` of
/// the outbox rows it enqueues in its own transaction. Empty off a run.
pub fn run_headers() -> Vec<(String, String)> {
    #[cfg(target_arch = "wasm32")]
    {
        if unsafe { ffi::cufflink_run_headers() } < 0 {
            return Vec::new();
        }
        host_buffer::read_host_json().unwrap_or_default()
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        crate::host::event().map_or_else(Vec::new, |host| host.run_headers())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_convert_from_what_a_handler_holds() {
        let owned = String::from("o-2");
        assert_eq!(Value::from("o-1"), Value::Str(Cow::Borrowed("o-1")));
        assert_eq!(Value::from(&owned), Value::Str(Cow::Borrowed("o-2")));
        assert_eq!(
            Value::from(owned.clone()),
            Value::Str(Cow::Owned("o-2".into()))
        );
        assert_eq!(Value::from(-3_i64), Value::I64(-3));
        assert_eq!(Value::from(-3_i32), Value::I64(-3));
        assert_eq!(Value::from(u32::MAX), Value::I64(4_294_967_295));
        assert_eq!(Value::from(7_usize), Value::I64(7));
        assert_eq!(Value::from(usize::MAX), Value::I64(i64::MAX));
        assert_eq!(Value::from(2.5), Value::F64(2.5));
        assert_eq!(Value::from(true), Value::Bool(true));
    }

    #[test]
    fn fields_are_encoded_as_one_object_of_scalars() {
        let encoded: serde_json::Value = serde_json::from_slice(&body(&[
            ("order.id", "o-1".into()),
            ("order.total", 2.5.into()),
            ("order.lines", 3_usize.into()),
            ("order.rush", true.into()),
            ("order.ratio", f64::NAN.into()),
        ]))
        .expect("JSON");
        assert_eq!(
            encoded,
            serde_json::json!({
                "order.id": "o-1",
                "order.total": 2.5,
                "order.lines": 3,
                "order.rush": true,
                "order.ratio": null,
            })
        );
    }

    #[test]
    fn off_a_run_every_call_is_inert() {
        set("order.id", "o-1");
        error_code("order_closed");
        idle();
        assert!(run_headers().is_empty());
    }
}
