//! The rules a guest's fields on a run's event and on its log lines obey.
//! The platform and the SDK's test host both apply them, so a guest's test
//! drops exactly what production drops.
//!
//! - A key is 1–64 bytes of `[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*`.
//! - A key under one of [`RESERVED_PREFIXES`], or one of [`RESERVED_KEYS`],
//!   is the platform's.
//! - A key collides when its Loki name (every `.` turned to `_`) begins with
//!   `cufflink_`, equals the Loki name of an attribute the platform writes
//!   ([`attribute::RUN`], [`attribute::RESOURCE`]), is one of the fields Loki
//!   stores of its own ([`attribute::LOKI_OWN`]), or equals the Loki name of
//!   another key already set.
//! - A value is a string, an `i64`, a finite `f64` or a bool. A string longer
//!   than [`MAX_VALUE_BYTES`] is cut at a character boundary so that it ends
//!   in `…` and holds [`MAX_VALUE_BYTES`] bytes at most.
//! - A value's size is its length for a string, 8 bytes for a number and 1
//!   for a bool. Setting a key again replaces its value, and only the current
//!   value counts toward [`Allowance::bytes`].

pub mod attribute;

use std::borrow::Cow;
use std::collections::BTreeMap;

pub const MAX_KEY_BYTES: usize = 64;
pub const MAX_VALUE_BYTES: usize = 256;
pub const MAX_BODY_BYTES: usize = 16 * 1024;
pub const MAX_ERROR_CODE_BYTES: usize = 64;
pub const ELLIPSIS: char = '…';

pub const RESERVED_PREFIXES: &[&str] = &[
    "cufflink.",
    "http.",
    "url.",
    "user.",
    "user_agent.",
    "messaging.",
    "db.",
    "error.",
    "exception.",
    "service.",
    "deployment.",
    "telemetry.",
    "otel.",
    "client.",
    "server.",
    "network.",
    "code.",
    "log.",
    "event.",
    "request.",
];

pub const RESERVED_KEYS: &[&str] = &["level", "severity", "message", "body"];

/// Every Loki name under it is the platform's: `cufflink.claim.<name>` is
/// open-ended.
const PLATFORMS_LOKI_PREFIX: &str = "cufflink_";

/// What the fields are set on, which sets how many they may be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Allowance {
    /// A run's event: 48 keys and 4 KiB of values, plus the guest's error
    /// code.
    Run,
    /// One log line: 16 keys, whose values can never reach the 4 KiB.
    Line,
}

impl Allowance {
    pub const fn keys(self) -> usize {
        match self {
            Self::Run => 48,
            Self::Line => 16,
        }
    }

    pub const fn bytes(self) -> usize {
        4 * 1024
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyError {
    Syntax,
    Reserved,
    Collision,
}

/// Why an entry was dropped: the `reason` of
/// `cufflink_guest_event_fields_dropped_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Dropped {
    Syntax,
    Reserved,
    Collision,
    Count,
    Bytes,
    Value,
    NotJson,
    NoRun,
}

impl Dropped {
    pub const ALL: [Self; 8] = [
        Self::Syntax,
        Self::Reserved,
        Self::Collision,
        Self::Count,
        Self::Bytes,
        Self::Value,
        Self::NotJson,
        Self::NoRun,
    ];

    pub const fn reason(self) -> &'static str {
        match self {
            Self::Syntax => "syntax",
            Self::Reserved => "reserved",
            Self::Collision => "collision",
            Self::Count => "count",
            Self::Bytes => "bytes",
            Self::Value => "value",
            Self::NotJson => "not_json",
            Self::NoRun => "no_run",
        }
    }
}

impl From<KeyError> for Dropped {
    fn from(error: KeyError) -> Self {
        match error {
            KeyError::Syntax => Self::Syntax,
            KeyError::Reserved => Self::Reserved,
            KeyError::Collision => Self::Collision,
        }
    }
}

fn is_segment(segment: &str) -> bool {
    let mut bytes = segment.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn is_platforms_loki_name(key: &str) -> bool {
    key.get(..PLATFORMS_LOKI_PREFIX.len())
        .is_some_and(|head| attribute::same_loki_name(head, PLATFORMS_LOKI_PREFIX))
        || attribute::LOKI_OWN
            .iter()
            .chain(attribute::RUN)
            .chain(attribute::RESOURCE)
            .any(|name| attribute::same_loki_name(name, key))
}

/// Whether a guest may set `key`, before the keys already set are
/// considered.
pub fn check_key(key: &str) -> Result<(), KeyError> {
    if !(1..=MAX_KEY_BYTES).contains(&key.len()) || !key.split('.').all(is_segment) {
        Err(KeyError::Syntax)
    } else if RESERVED_KEYS.contains(&key)
        || RESERVED_PREFIXES
            .iter()
            .any(|prefix| key.starts_with(prefix))
    {
        Err(KeyError::Reserved)
    } else if is_platforms_loki_name(key) {
        Err(KeyError::Collision)
    } else {
        Ok(())
    }
}

/// `[a-z0-9_.]{1,64}`
pub fn is_error_code(code: &str) -> bool {
    (1..=MAX_ERROR_CODE_BYTES).contains(&code.len())
        && code
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.')
}

fn floor(text: &str, max: usize) -> &str {
    (0..=max)
        .rev()
        .find_map(|end| text.get(..end))
        .unwrap_or_default()
}

/// `text` cut at a character boundary so that it ends in `…` and holds `max`
/// bytes at most; `text` itself when it already fits. A `max` too small for
/// the `…` keeps what fits and no `…`.
pub fn cut(text: &str, max: usize) -> Cow<'_, str> {
    if text.len() <= max {
        return Cow::Borrowed(text);
    }
    Cow::Owned(match max.checked_sub(ELLIPSIS.len_utf8()) {
        Some(room) => format!("{}{ELLIPSIS}", floor(text, room)),
        None => floor(text, max).to_owned(),
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Str(String),
    I64(i64),
    F64(f64),
    Bool(bool),
}

impl Value {
    fn from_json(value: serde_json::Value) -> Result<Self, Dropped> {
        match value {
            serde_json::Value::String(text) => Ok(Self::Str(text)),
            serde_json::Value::Bool(flag) => Ok(Self::Bool(flag)),
            serde_json::Value::Number(number) => number
                .as_i64()
                .map(Self::I64)
                .or_else(|| number.as_f64().map(Self::F64))
                .ok_or(Dropped::Value),
            serde_json::Value::Null
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_) => Err(Dropped::Value),
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::Str(text) => text.len(),
            Self::I64(_) | Self::F64(_) => 8,
            Self::Bool(_) => 1,
        }
    }
}

type Entries = Vec<(String, Result<Value, Dropped>)>;

/// The entries of a call's body, a JSON object of scalars, in key order
/// whatever order the body wrote them in, so that which of two keys with one
/// Loki name is kept never depends on serde_json's features.
pub fn entries(body: &[u8]) -> Result<Entries, Dropped> {
    if body.len() > MAX_BODY_BYTES {
        return Err(Dropped::Bytes);
    }
    match serde_json::from_slice(body) {
        Ok(serde_json::Value::Object(object)) => Ok(object
            .into_iter()
            .map(|(key, value)| (key, Value::from_json(value)))
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .collect()),
        _ => Err(Dropped::NotJson),
    }
}

/// How many entries a call made outside any run drops: each entry of its
/// body, or the body as one when it is not an object of entries.
pub fn unrun_count(body: &[u8]) -> usize {
    entries(body).map_or(1, |entries| entries.len())
}

/// The fields a guest set on one run or one line, and what was refused.
#[derive(Debug, Clone, PartialEq)]
pub struct Fields {
    allowance: Allowance,
    values: BTreeMap<String, Value>,
    bytes: usize,
    error_code: Option<String>,
    dropped: usize,
    truncated: usize,
}

impl Fields {
    pub fn new(allowance: Allowance) -> Self {
        Self {
            allowance,
            values: BTreeMap::new(),
            bytes: 0,
            error_code: None,
            dropped: 0,
            truncated: 0,
        }
    }

    /// Sets every entry of a call's body, and answers why each refused entry
    /// was dropped. A body that is too long or not a JSON object is dropped
    /// whole, as one entry.
    pub fn apply(&mut self, body: &[u8]) -> Vec<Dropped> {
        match entries(body) {
            Ok(entries) => entries
                .into_iter()
                .filter_map(|(key, value)| {
                    let admitted = value.and_then(|value| self.admit(&key, value));
                    self.tally(admitted).err()
                })
                .collect(),
            Err(dropped) => self.refuse(dropped),
        }
    }

    /// Drops a call's body whole, as one entry, for `reason`: what a body
    /// the host would not read is.
    pub fn refuse(&mut self, reason: Dropped) -> Vec<Dropped> {
        self.dropped += 1;
        vec![reason]
    }

    pub fn set(&mut self, key: &str, value: Value) -> Result<(), Dropped> {
        let admitted = self.admit(key, value);
        self.tally(admitted)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.values.iter().map(|(key, value)| (key.as_str(), value))
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn error_code(&self) -> Option<&str> {
        self.error_code.as_deref()
    }

    pub fn dropped(&self) -> usize {
        self.dropped
    }

    pub fn truncated(&self) -> usize {
        self.truncated
    }

    fn tally(&mut self, admitted: Result<(), Dropped>) -> Result<(), Dropped> {
        if admitted.is_err() {
            self.dropped += 1;
        }
        admitted
    }

    fn admit(&mut self, key: &str, value: Value) -> Result<(), Dropped> {
        if key == attribute::ERROR_CODE && self.allowance == Allowance::Run {
            return match value {
                Value::Str(code) if is_error_code(&code) => {
                    self.error_code = Some(code);
                    Ok(())
                }
                _ => Err(Dropped::Value),
            };
        }
        check_key(key)?;
        let (value, truncated) = match value {
            Value::F64(number) if !number.is_finite() => return Err(Dropped::Value),
            Value::Str(text) => match cut(&text, MAX_VALUE_BYTES) {
                Cow::Borrowed(_) => (Value::Str(text), false),
                Cow::Owned(cut) => (Value::Str(cut), true),
            },
            scalar => (scalar, false),
        };
        if self
            .values
            .keys()
            .any(|set| set != key && attribute::same_loki_name(set, key))
        {
            return Err(Dropped::Collision);
        }
        let replaced = self.values.get(key).map(Value::size);
        if replaced.is_none() && self.values.len() >= self.allowance.keys() {
            return Err(Dropped::Count);
        }
        let bytes = self.bytes - replaced.unwrap_or(0) + value.size();
        if bytes > self.allowance.bytes() {
            return Err(Dropped::Bytes);
        }
        self.bytes = bytes;
        self.truncated += usize::from(truncated);
        self.values.insert(key.to_owned(), value);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
