pub mod backoff;
pub mod db;
pub mod delivery;
pub mod event;
pub mod ext;
pub mod features;
pub mod grants;
pub mod host;
pub mod manifest;
pub mod nats_names;
pub mod openapi;
pub mod policy;
pub mod route_path;
#[cfg(feature = "protocol")]
pub mod runner;
#[cfg(feature = "schedule-eval")]
pub mod schedule;
mod serde_util;
pub mod slug;
pub mod sql_parse;
#[cfg(feature = "wasm-inspect")]
pub mod wasm_features;

pub use manifest::*;

/// The largest request body the platform reads, and so the largest web
/// bundle it stores, whether uploaded whole or assembled from parts.
pub const ARTIFACT_BODY_LIMIT: usize = 250 * 1024 * 1024;
