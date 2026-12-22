//! Service configuration.

use crate::config::ConfigError;

/// What answers `config::get` and `config::try_get`.
pub trait ConfigHost {
    fn get(&self, key: &str) -> Option<String>;

    fn try_get(&self, key: &str) -> Result<Option<String>, ConfigError> {
        Ok(self.get(key))
    }
}
