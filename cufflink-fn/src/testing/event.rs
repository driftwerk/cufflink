//! The runs a test's handlers add fields and lines to, under the
//! platform's own rules.

use crate::host::event::EventHost;
use crate::log::Level;
use cufflink_types::event::{unrun_count, Allowance, Fields};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

pub use cufflink_types::event::Value as RecordedValue;

fn values(fields: &Fields) -> BTreeMap<String, RecordedValue> {
    fields
        .iter()
        .map(|(key, value)| (key.to_owned(), value.clone()))
        .collect()
}

/// One line a handler logged with `log::*_with`, and the fields it kept.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedLine {
    pub level: Level,
    pub message: String,
    pub fields: BTreeMap<String, RecordedValue>,
    pub dropped: usize,
}

/// What one [`TestHost::call`](super::TestHost::call) added to its run.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RecordedRun {
    /// The `X-Request-Id` of `event::run_headers()`, minted per call.
    pub request_id: String,
    pub fields: BTreeMap<String, RecordedValue>,
    pub error_code: Option<String>,
    pub idle: bool,
    pub dropped: usize,
    pub truncated: usize,
    pub lines: Vec<RecordedLine>,
}

struct Run {
    request_id: String,
    fields: Fields,
    idle: bool,
    lines: Vec<RecordedLine>,
}

impl Run {
    fn recorded(&self) -> RecordedRun {
        RecordedRun {
            request_id: self.request_id.clone(),
            fields: values(&self.fields),
            error_code: self.fields.error_code().map(str::to_owned),
            idle: self.idle,
            dropped: self.fields.dropped(),
            truncated: self.fields.truncated(),
            lines: self.lines.clone(),
        }
    }
}

/// Every run of the host's calls. Clones share them.
#[derive(Clone, Default)]
pub struct EventRecorder {
    runs: Rc<RefCell<Vec<Run>>>,
    current: Rc<Cell<Option<usize>>>,
}

/// Ends the run [`EventRecorder::begin`] started: what follows belongs to
/// the run that was current before it.
pub(crate) struct Begun {
    recorder: EventRecorder,
    previous: Option<usize>,
}

impl Drop for Begun {
    fn drop(&mut self) {
        self.recorder.current.set(self.previous);
    }
}

impl EventRecorder {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn begin(&self) -> Begun {
        let mut runs = self.runs.borrow_mut();
        runs.push(Run {
            request_id: uuid::Uuid::new_v4().to_string(),
            fields: Fields::new(Allowance::Run),
            idle: false,
            lines: Vec::new(),
        });
        Begun {
            recorder: self.clone(),
            previous: self.current.replace(Some(runs.len() - 1)),
        }
    }

    pub fn runs(&self) -> Vec<RecordedRun> {
        self.runs.borrow().iter().map(Run::recorded).collect()
    }

    /// The latest call's run; an empty one before any call.
    pub fn last(&self) -> RecordedRun {
        self.runs
            .borrow()
            .last()
            .map(Run::recorded)
            .unwrap_or_default()
    }

    fn with_run<T>(&self, write: impl FnOnce(&mut Run) -> T) -> Option<T> {
        let index = self.current.get()?;
        self.runs.borrow_mut().get_mut(index).map(write)
    }
}

impl EventHost for EventRecorder {
    fn set(&self, body: &[u8]) -> usize {
        self.with_run(|run| run.fields.apply(body).len())
            .unwrap_or_else(|| unrun_count(body))
    }

    fn idle(&self) {
        self.with_run(|run| run.idle = true);
    }

    fn log(&self, level: Level, message: &str, body: &[u8]) {
        let mut fields = Fields::new(Allowance::Line);
        fields.apply(body);
        self.with_run(|run| {
            run.lines.push(RecordedLine {
                level,
                message: message.to_owned(),
                fields: values(&fields),
                dropped: fields.dropped(),
            })
        });
    }

    fn run_headers(&self) -> Vec<(String, String)> {
        self.with_run(|run| vec![("X-Request-Id".to_owned(), run.request_id.clone())])
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::{self, HostSet};
    use crate::{event, log};

    fn installed<T>(recorder: &EventRecorder, body: impl FnOnce() -> T) -> T {
        let hosts = HostSet {
            event: Some(Rc::new(recorder.clone())),
            ..Default::default()
        };
        host::with(hosts, body)
    }

    #[test]
    fn a_run_keeps_what_the_platform_keeps() {
        let recorder = EventRecorder::new();
        let _run = recorder.begin();
        installed(&recorder, || {
            event::set("order.id", "o-1");
            event::extend(&[("order.total", 2.5.into()), ("order.lines", 3.into())]);
            event::set("order.id", "o-2");
            event::set("order_id", "o-3");
            event::set("cufflink.x", 1);
            event::set("order.note", "x".repeat(300));
            event::error_code("order_closed");
            event::idle();
            log::info_with(
                "order taken",
                &[("order.id", "o-2".into()), ("level", 1.into())],
            );
        });
        let run = recorder.last();
        assert_eq!(
            run.fields.keys().map(String::as_str).collect::<Vec<_>>(),
            ["order.id", "order.lines", "order.note", "order.total"]
        );
        assert_eq!(run.fields["order.id"], RecordedValue::Str("o-2".into()));
        assert_eq!(run.fields["order.total"], RecordedValue::F64(2.5));
        assert_eq!(run.error_code.as_deref(), Some("order_closed"));
        assert!(run.idle);
        assert_eq!((run.dropped, run.truncated), (2, 1));
        assert_eq!(
            run.lines,
            [RecordedLine {
                level: Level::Info,
                message: "order taken".into(),
                fields: BTreeMap::from([("order.id".into(), RecordedValue::Str("o-2".into()))]),
                dropped: 1,
            }]
        );
    }

    #[test]
    fn each_run_is_its_own_and_nothing_lands_outside_one() {
        let recorder = EventRecorder::new();
        installed(&recorder, || {
            event::set("order.id", "o-0");
            assert!(event::run_headers().is_empty());
        });
        assert_eq!(
            recorder.set(br#"{"order.id":"o-0","order.total":1}"#),
            2,
            "a call outside any run drops each entry"
        );
        let first = {
            let _run = recorder.begin();
            installed(&recorder, || {
                event::set("order.id", "o-1");
                event::run_headers()
            })
        };
        {
            let _run = recorder.begin();
            installed(&recorder, || event::set("order.total", 1));
        }
        let runs = recorder.runs();
        assert_eq!(runs.len(), 2);
        assert_eq!(
            first,
            [("X-Request-Id".to_owned(), runs[0].request_id.clone())]
        );
        assert_ne!(runs[0].request_id, runs[1].request_id);
        assert_eq!(
            runs[0].fields.keys().collect::<Vec<_>>(),
            [&"order.id".to_owned()]
        );
        assert_eq!(
            runs[1].fields.keys().collect::<Vec<_>>(),
            [&"order.total".to_owned()]
        );
    }
}
