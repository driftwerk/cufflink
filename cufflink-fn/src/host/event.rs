//! The run a handler adds fields and lines to.

use crate::log::Level;

/// What `event::*` and `log::*_with` reach. Bodies are the JSON objects the
/// platform's host functions take.
#[cfg_attr(not(feature = "wide-events"), allow(dead_code))]
pub trait EventHost {
    /// Sets the body's fields on the current run; answers how many were
    /// dropped.
    fn set(&self, body: &[u8]) -> usize;
    fn idle(&self);
    fn log(&self, level: Level, message: &str, fields: &[u8]);
    fn run_headers(&self) -> Vec<(String, String)>;
}
