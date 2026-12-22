//! Service configuration a test sets.

use crate::config::ConfigError;
use crate::host::config::ConfigHost;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

/// The values `config::get` and `config::try_get` answer. Clones share one map.
#[derive(Clone, Default)]
pub struct ConfigMap {
    values: Rc<RefCell<BTreeMap<String, Result<String, ConfigError>>>>,
}

impl ConfigMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty value reads as an absent key, as on the platform.
    pub fn set(&self, key: &str, value: &str) {
        self.values
            .borrow_mut()
            .insert(key.to_string(), Ok(value.to_string()));
    }

    /// Fail every read of `key`, as the platform does when it cannot read
    /// the value, until the key is set or removed.
    pub fn fail(&self, key: &str) {
        self.values
            .borrow_mut()
            .insert(key.to_string(), Err(ConfigError::Unavailable));
    }

    pub fn remove(&self, key: &str) {
        self.values.borrow_mut().remove(key);
    }
}

impl ConfigHost for ConfigMap {
    fn get(&self, key: &str) -> Option<String> {
        self.try_get(key).ok().flatten()
    }

    fn try_get(&self, key: &str) -> Result<Option<String>, ConfigError> {
        self.values
            .borrow()
            .get(key)
            .cloned()
            .transpose()
            .map(|value| value.filter(|value| !value.is_empty()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config;
    use crate::host::{self, HostSet};

    #[test]
    fn a_handler_reads_what_the_test_set() {
        let values = ConfigMap::new();
        values.set("PDF_RENDERER_URL", "https://pdf.example.com");
        let hosts = HostSet {
            config: Some(Rc::new(values.clone())),
            ..Default::default()
        };
        host::with(hosts, || {
            assert_eq!(
                config::get("PDF_RENDERER_URL").as_deref(),
                Some("https://pdf.example.com")
            );
            assert_eq!(config::get("MAIL_API_TOKEN"), None);
            values.set("MAIL_API_TOKEN", "t");
            assert_eq!(config::get("MAIL_API_TOKEN").as_deref(), Some("t"));
            values.remove("PDF_RENDERER_URL");
            assert_eq!(config::get("PDF_RENDERER_URL"), None);
        });
        assert_eq!(config::get("MAIL_API_TOKEN"), None);
    }

    #[test]
    fn a_value_that_cannot_be_read_is_told_from_an_absent_one() {
        let values = ConfigMap::new();
        values.set("PDF_RENDERER_URL", "https://pdf.example.com");
        values.fail("MAIL_API_TOKEN");
        let hosts = HostSet {
            config: Some(Rc::new(values.clone())),
            ..Default::default()
        };
        host::with(hosts, || {
            assert_eq!(
                config::try_get("PDF_RENDERER_URL"),
                Ok(Some("https://pdf.example.com".to_string()))
            );
            assert_eq!(config::try_get("CATALOG_URL"), Ok(None));
            values.set("CATALOG_URL", "");
            assert_eq!(config::try_get("CATALOG_URL"), Ok(None), "empty");
            assert_eq!(
                config::try_get("MAIL_API_TOKEN"),
                Err(ConfigError::Unavailable)
            );
            assert_eq!(config::get("MAIL_API_TOKEN"), None);
            values.set("MAIL_API_TOKEN", "t");
            assert_eq!(config::try_get("MAIL_API_TOKEN"), Ok(Some("t".to_string())));
            values.fail("MAIL_API_TOKEN");
            values.remove("MAIL_API_TOKEN");
            assert_eq!(config::try_get("MAIL_API_TOKEN"), Ok(None));
        });
        assert_eq!(
            config::try_get("PDF_RENDERER_URL"),
            Err(ConfigError::Unavailable),
            "no host"
        );
    }
}
