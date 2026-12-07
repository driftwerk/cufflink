//! Structured logging from inside your WASM handler.
//!
//! Messages appear in the platform's log output prefixed with `[wasm]`. With
//! the `wide-events` feature, `*_with` logs a line that carries fields, under
//! the key rules of [`crate::event`] and at most 16 of them.

#[cfg(target_arch = "wasm32")]
use crate::ffi;

/// The level a line is logged at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Error,
    Warn,
    Info,
    Debug,
}

impl Level {
    const fn code(self) -> i32 {
        match self {
            Self::Error => 0,
            Self::Warn => 1,
            Self::Info => 2,
            Self::Debug => 3,
        }
    }
}

/// Log an error message (level 0).
pub fn error(msg: &str) {
    write(Level::Error, msg);
}

/// Log a warning message (level 1).
pub fn warn(msg: &str) {
    write(Level::Warn, msg);
}

/// Log an info message (level 2).
pub fn info(msg: &str) {
    write(Level::Info, msg);
}

/// Log a debug message (level 3).
pub fn debug(msg: &str) {
    write(Level::Debug, msg);
}

fn write(level: Level, msg: &str) {
    #[cfg(target_arch = "wasm32")]
    {
        let bytes = msg.as_bytes();
        unsafe {
            ffi::cufflink_log(level.code(), bytes.as_ptr() as i32, bytes.len() as i32);
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let _ = (level.code(), msg);
    }
}

/// Log an error message carrying `fields`.
#[cfg(feature = "wide-events")]
pub fn error_with(msg: &str, fields: &[(&str, crate::event::Value<'_>)]) {
    write_with(Level::Error, msg, fields);
}

/// Log a warning message carrying `fields`.
#[cfg(feature = "wide-events")]
pub fn warn_with(msg: &str, fields: &[(&str, crate::event::Value<'_>)]) {
    write_with(Level::Warn, msg, fields);
}

/// Log an info message carrying `fields`.
#[cfg(feature = "wide-events")]
pub fn info_with(msg: &str, fields: &[(&str, crate::event::Value<'_>)]) {
    write_with(Level::Info, msg, fields);
}

/// Log a debug message carrying `fields`.
#[cfg(feature = "wide-events")]
pub fn debug_with(msg: &str, fields: &[(&str, crate::event::Value<'_>)]) {
    write_with(Level::Debug, msg, fields);
}

#[cfg(feature = "wide-events")]
fn write_with(level: Level, msg: &str, fields: &[(&str, crate::event::Value<'_>)]) {
    let body = crate::event::body(fields);
    #[cfg(target_arch = "wasm32")]
    unsafe {
        ffi::cufflink_log_fields(
            level.code(),
            msg.as_ptr() as i32,
            msg.len() as i32,
            body.as_ptr() as i32,
            body.len() as i32,
        );
    }
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(host) = crate::host::event() {
        host.log(level, msg, &body);
    }
}
