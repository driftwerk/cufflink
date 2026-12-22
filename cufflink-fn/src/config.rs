//! Read service configuration values set via `cufflink config set`.
//!
//! Config values are stored in the platform's `service_configs` table,
//! scoped to your service. Use `cufflink config set KEY VALUE [--secret]`
//! to set values via the CLI.

use std::fmt;

#[cfg(target_arch = "wasm32")]
use crate::{ffi, host_buffer};

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConfigError {
    /// The platform could not read the value.
    Unavailable,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::Unavailable => f.write_str("the config value could not be read"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Get a config value by key. Returns `None` if the key doesn't exist or
/// the platform could not read it; [`try_get`] tells the two apart.
///
/// ```rust,ignore
/// let api_key = config::get("ANTHROPIC_API_KEY");
/// if let Some(key) = api_key {
///     log::info(&format!("API key loaded ({} chars)", key.len()));
/// }
/// ```
pub fn get(key: &str) -> Option<String> {
    try_get(key).ok().flatten()
}

/// Like [`get`], but a value the platform could not read is an error, for a
/// setting whose absence means something.
///
/// * `Ok(Some(value))`: the key's value.
/// * `Ok(None)`: the key doesn't exist, or its value is empty.
/// * `Err(_)`: the platform could not say, or there is none: a native build
///   outside the test host.
///
/// ```rust,ignore
/// let reminders_paused = match config::try_get("REMINDERS_PAUSED") {
///     Ok(value) => value.as_deref() == Some("true"),
///     Err(error) => return Response::error(&error.to_string()).with_status(503),
/// };
/// ```
pub fn try_get(key: &str) -> Result<Option<String>, ConfigError> {
    #[cfg(target_arch = "wasm32")]
    {
        let bytes = key.as_bytes();
        let result = unsafe { ffi::get_config(bytes.as_ptr() as i32, bytes.len() as i32) };
        if result < 0 {
            return Err(ConfigError::Unavailable);
        }
        Ok(host_buffer::read_host_string())
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        crate::host::config().map_or(Err(ConfigError::Unavailable), |host| host.try_get(key))
    }
}
