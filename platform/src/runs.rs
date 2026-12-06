use crate::router::guest_response;
use crate::wasm_runtime::{Answer, ExecutionError, GuestOutput};
use cufflink_telemetry::run::{ErrorClass, RunEnd, RunEvent, Settled};
use cufflink_types::delivery::DeliveryControl;
use uuid::Uuid;

/// How a run of a handler ended, read from what the handler did and never
/// from how its delivery is acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended {
    Ran {
        settled: Settled,
        answered: Option<u16>,
    },
    Cancelled,
    NotStarted,
    Enqueued {
        job_id: Uuid,
    },
}

impl Ended {
    pub const fn handled() -> Self {
        Self::Ran {
            settled: Settled::Handled,
            answered: None,
        }
    }

    pub const fn refused() -> Self {
        Self::Ran {
            settled: Settled::Refused,
            answered: None,
        }
    }

    pub const fn interrupted() -> Self {
        Self::Ran {
            settled: Settled::Interrupted,
            answered: None,
        }
    }

    pub fn failed(class: ErrorClass, message: Option<String>) -> Self {
        Self::Ran {
            settled: Settled::Failed { class, message },
            answered: None,
        }
    }

    pub fn answered(answer: &Answer) -> Self {
        let settled = match answer.delivery {
            Some(DeliveryControl::RetryAfter { .. } | DeliveryControl::Terminal { .. }) => {
                Settled::Refused
            }
            None => Settled::Handled,
        };
        Self::Ran {
            settled,
            answered: Some(answer.status.as_u16()),
        }
    }

    pub fn output(output: &GuestOutput) -> Self {
        guest_response::answer(output).map_or_else(
            |_| Self::failed(ErrorClass::InvalidAnswer, None),
            |answer| Self::answered(&answer),
        )
    }

    pub fn unanswered(error: &ExecutionError, at_hard_deadline: bool) -> Self {
        match error {
            ExecutionError::NotStarted | ExecutionError::Overloaded { ran: false, .. } => {
                Self::NotStarted
            }
            ExecutionError::Cancelled => Self::Cancelled,
            ExecutionError::Undelivered {
                answer: Some(answer),
                ..
            } => Self::answered(answer),
            error if error.interrupted_by_shutdown(at_hard_deadline) => Self::interrupted(),
            error => Self::failed(error.class(), Some(error.to_string())),
        }
    }

    pub fn of(run: &Result<GuestOutput, ExecutionError>, at_hard_deadline: bool) -> Self {
        match run {
            Ok(output) => Self::output(output),
            Err(error) => Self::unanswered(error, at_hard_deadline),
        }
    }

    pub fn end(self, dead_lettered: bool) -> RunEnd {
        match self {
            Self::Ran { settled, answered } => RunEnd::Delivery {
                settled,
                answered,
                dead_lettered,
            },
            Self::Cancelled => RunEnd::Cancelled,
            Self::NotStarted => RunEnd::NotStarted,
            Self::Enqueued { job_id } => RunEnd::Enqueued { job_id },
        }
    }
}

/// A run under way. A run whose future is dropped before it ends, by a
/// client that went away or a binary that stopped, ends as it was told to
/// when it began.
#[derive(Debug)]
pub struct Running {
    event: RunEvent,
    abandoned: Option<RunEnd>,
}

impl Running {
    pub fn new(event: RunEvent) -> Self {
        Self::abandoned_as(event, RunEnd::Cancelled)
    }

    pub fn abandoned_as(event: RunEvent, end: RunEnd) -> Self {
        Self {
            event,
            abandoned: Some(end),
        }
    }

    pub fn event(&self) -> &RunEvent {
        &self.event
    }

    pub fn ended(mut self, ended: Ended) -> Ending {
        self.abandoned = None;
        Ending {
            event: self.event.clone(),
            ended: Some(ended),
        }
    }

    pub fn finish(mut self, end: RunEnd) {
        self.abandoned = None;
        self.event.clone().finish(end);
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(end) = self.abandoned.take() {
            self.event.clone().finish(end);
        }
    }
}

/// A run that has ended and waits for its delivery to be settled, which
/// alone knows whether the message was dead-lettered. One dropped before
/// that is finished as not dead-lettered.
#[derive(Debug)]
pub struct Ending {
    event: RunEvent,
    ended: Option<Ended>,
}

impl Ending {
    pub fn finish(mut self, dead_lettered: bool) {
        self.end(dead_lettered);
    }

    fn end(&mut self, dead_lettered: bool) {
        if let Some(ended) = self.ended.take() {
            self.event.clone().finish(ended.end(dead_lettered));
        }
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        self.end(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wasm_runtime::budget::Hold;
    use axum::http::StatusCode;
    use std::time::Duration;

    fn answer(status: u16, delivery: Option<DeliveryControl>) -> Answer {
        Answer {
            status: StatusCode::from_u16(status).expect("status"),
            delivery,
        }
    }

    fn ran(settled: Settled, answered: Option<u16>) -> Ended {
        Ended::Ran { settled, answered }
    }

    #[test]
    fn an_answer_is_read_by_its_status_unless_the_guest_settled_the_delivery() {
        assert_eq!(
            Ended::answered(&answer(200, None)),
            ran(Settled::Handled, Some(200))
        );
        assert_eq!(
            Ended::answered(&answer(500, None)),
            ran(Settled::Handled, Some(500))
        );
        assert_eq!(
            Ended::answered(&answer(
                503,
                Some(DeliveryControl::RetryAfter {
                    retry_after_ms: 1000
                })
            )),
            ran(Settled::Refused, Some(503))
        );
        assert_eq!(
            Ended::answered(&answer(
                200,
                Some(DeliveryControl::Terminal {
                    terminal: "order closed".into()
                })
            )),
            ran(Settled::Refused, Some(200))
        );
    }

    #[test]
    fn an_answer_the_platform_cannot_read_failed_its_run() {
        let output = GuestOutput {
            text: r#"{"__v":2,"__status":99}"#.into(),
            hold: Hold::none(),
        };
        assert_eq!(
            Ended::output(&output),
            Ended::failed(ErrorClass::InvalidAnswer, None)
        );
    }

    #[test]
    fn an_execution_error_ends_its_run_by_what_stopped_it() {
        let unanswered = |error: ExecutionError| Ended::unanswered(&error, false);
        assert_eq!(unanswered(ExecutionError::NotStarted), Ended::NotStarted);
        assert_eq!(
            unanswered(ExecutionError::Overloaded {
                reason: crate::wasm_runtime::budget::Reason::Memory,
                retry_after: Duration::from_secs(1),
                ran: false,
            }),
            Ended::NotStarted
        );
        assert_eq!(unanswered(ExecutionError::Cancelled), Ended::Cancelled);
        assert_eq!(
            unanswered(ExecutionError::ShuttingDown),
            Ended::interrupted()
        );
        assert_eq!(
            unanswered(ExecutionError::Undelivered {
                reason: "the answer is over its cap".into(),
                answer: Some(answer(422, None)),
            }),
            ran(Settled::Handled, Some(422))
        );
        assert_eq!(
            unanswered(ExecutionError::Trap("unreachable".into())),
            Ended::failed(ErrorClass::Trap, Some("WASM trap: unreachable".into()))
        );
        let deadline = ExecutionError::DeadlineExceeded {
            budget: Duration::from_secs(30),
        };
        assert_eq!(
            Ended::unanswered(&deadline, false),
            Ended::failed(
                ErrorClass::DeadlineExceeded,
                Some("WASM execution timed out after 30s".into())
            )
        );
        assert_eq!(Ended::unanswered(&deadline, true), Ended::interrupted());
    }

    #[test]
    fn a_run_dropped_before_it_ends_is_finished_as_it_was_told() {
        use crate::telemetry::support::{exported_by, log_attribute};
        let exported = exported_by(|| {
            drop(Running::new(RunEvent::new(tracing::info_span!(
                "cancelled"
            ))));
            drop(Running::abandoned_as(
                RunEvent::new(tracing::info_span!("reduced")),
                RunEnd::Reduced,
            ));
            drop(Running::new(RunEvent::new(tracing::info_span!("ended"))).ended(Ended::refused()));
        });
        let outcomes: Vec<_> = exported
            .runs()
            .into_iter()
            .filter_map(|record| log_attribute(record, "cufflink.outcome"))
            .collect();
        assert_eq!(outcomes, ["cancelled", "refused"]);
    }

    #[test]
    fn only_a_run_that_ran_carries_whether_its_message_was_dead_lettered() {
        assert_eq!(
            Ended::refused().end(true),
            RunEnd::Delivery {
                settled: Settled::Refused,
                answered: None,
                dead_lettered: true,
            }
        );
        assert_eq!(Ended::NotStarted.end(true), RunEnd::NotStarted);
        assert_eq!(Ended::Cancelled.end(false), RunEnd::Cancelled);
        assert_eq!(
            Ended::Enqueued {
                job_id: Uuid::nil()
            }
            .end(false),
            RunEnd::Enqueued {
                job_id: Uuid::nil()
            }
        );
    }
}
