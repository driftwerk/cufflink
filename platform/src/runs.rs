use crate::errors::PlatformError;
use crate::router::{execution_message, guest_response};
use crate::wasm_runtime::{Answer, ExecutionError, GuestOutput};
use cufflink_telemetry::run::{ErrorClass, Failure, RunEnd, RunEvent, Settled};
use cufflink_types::delivery::DeliveryControl;
use cufflink_types::event::attribute;
use uuid::Uuid;

/// Records the commit a run's deployment named, when it named one.
pub fn record_commit(event: &RunEvent, commit: Option<&str>) {
    if let Some(commit) = commit {
        event.set(attribute::COMMIT, commit.to_owned());
    }
}

/// How the delivery of a run's message or job was settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settlement {
    /// Put off for capacity without spending an attempt: the delivery that
    /// follows is the run.
    Deferred,
    Settled,
    DeadLettered,
}

/// How a run of a handler ended, read from what the handler did and never
/// from how its delivery is acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended {
    Ran {
        settled: Settled,
        answered: Option<u16>,
    },
    /// Refused or stopped for want of capacity: no run when its delivery is
    /// deferred, and a failed one when it is given up or spends an attempt.
    Overloaded {
        class: ErrorClass,
        message: String,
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

    /// The one reading of an execution error as the end of a run, whatever
    /// kind of run it ended, in the words a request's client receives.
    pub fn unanswered(error: &ExecutionError, at_hard_deadline: bool) -> Self {
        Self::stopped(error, execution_message("WASM", error), at_hard_deadline)
    }

    /// How a run answered with a platform error ended: by the execution error
    /// that stopped it, when one did, and otherwise as the error fails a
    /// request.
    pub fn errored(error: &PlatformError, at_hard_deadline: bool) -> Self {
        let (class, message) = error.failure();
        match (error.unanswered(), message) {
            (Some(unanswered), Some(message)) => {
                Self::stopped(unanswered, message, at_hard_deadline)
            }
            (_, message) => Self::failed(class, message),
        }
    }

    fn stopped(error: &ExecutionError, message: String, at_hard_deadline: bool) -> Self {
        match error {
            ExecutionError::NotStarted => Self::NotStarted,
            ExecutionError::Cancelled => Self::Cancelled,
            ExecutionError::Overloaded { .. } => Self::Overloaded {
                class: error.class(),
                message,
            },
            error if error.interrupted_by_shutdown(at_hard_deadline) => Self::interrupted(),
            error => Self::failed(error.class(), Some(message)),
        }
    }

    pub fn end(self, settlement: Settlement) -> RunEnd {
        let dead_lettered = settlement == Settlement::DeadLettered;
        match self {
            Self::Ran { settled, answered } => RunEnd::Delivery {
                settled,
                answered,
                dead_lettered,
            },
            Self::Overloaded { .. } if settlement == Settlement::Deferred => RunEnd::NotStarted,
            Self::Overloaded { class, message } => RunEnd::Delivery {
                settled: Settled::Failed {
                    class,
                    message: Some(message),
                },
                answered: None,
                dead_lettered,
            },
            Self::Cancelled => RunEnd::Cancelled,
            Self::NotStarted => RunEnd::NotStarted,
            Self::Enqueued { job_id } => RunEnd::Enqueued { job_id },
        }
    }
}

fn panicked() -> RunEnd {
    RunEnd::Failed(Failure {
        class: ErrorClass::Internal,
        message: "the platform panicked during the run".to_owned(),
    })
}

/// A run under way. A run whose future is dropped before it ends, by a
/// client that went away or a binary that stopped, ends as it was told to
/// when it began; one a Rust panic drops is a failure of the platform's.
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
        self.event.ended();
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
            let end = if std::thread::panicking() {
                panicked()
            } else {
                end
            };
            self.event.clone().finish(end);
        }
    }
}

/// A run that has ended and waits for its delivery to be settled, which
/// alone knows whether it was deferred or dead-lettered. One dropped before
/// that, a panic's drop included, is finished as settled: its handler had
/// already ended.
#[derive(Debug)]
pub struct Ending {
    event: RunEvent,
    ended: Option<Ended>,
}

impl Ending {
    pub fn finish(mut self, settlement: Settlement) {
        self.end(settlement);
    }

    fn end(&mut self, settlement: Settlement) {
        if let Some(ended) = self.ended.take() {
            self.event.clone().finish(ended.end(settlement));
        }
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        self.end(Settlement::Settled);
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
        for ran in [false, true] {
            assert_eq!(
                unanswered(ExecutionError::Overloaded {
                    reason: crate::wasm_runtime::budget::Reason::Memory,
                    retry_after: Duration::from_secs(1),
                    ran,
                }),
                Ended::Overloaded {
                    class: ErrorClass::Status(503),
                    message: "WASM execution error: WASM guest capacity exhausted (memory)".into(),
                }
            );
        }
        assert_eq!(unanswered(ExecutionError::Cancelled), Ended::Cancelled);
        assert_eq!(
            unanswered(ExecutionError::ShuttingDown),
            Ended::interrupted()
        );
        for answer in [Some(answer(200, None)), Some(answer(422, None)), None] {
            assert_eq!(
                unanswered(ExecutionError::Undelivered {
                    reason: "the answer is over its cap".into(),
                    answer,
                }),
                Ended::failed(
                    ErrorClass::Runtime,
                    Some("WASM execution error: the answer is over its cap".into())
                )
            );
        }
        assert_eq!(
            unanswered(ExecutionError::Trap("unreachable".into())),
            Ended::failed(
                ErrorClass::Trap,
                Some("WASM execution error: WASM trap: unreachable".into())
            )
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
    fn a_platform_error_ends_its_run_by_the_execution_error_it_carries() {
        let errored = |error: ExecutionError, at_hard_deadline| {
            Ended::errored(
                &crate::router::map_execution_error("Hook", error),
                at_hard_deadline,
            )
        };
        let deadline = || ExecutionError::DeadlineExceeded {
            budget: Duration::from_secs(30),
        };
        assert_eq!(
            errored(ExecutionError::NotStarted, false),
            Ended::NotStarted
        );
        assert_eq!(errored(ExecutionError::Cancelled, false), Ended::Cancelled);
        assert_eq!(
            errored(ExecutionError::ShuttingDown, false),
            Ended::interrupted()
        );
        assert_eq!(errored(deadline(), true), Ended::interrupted());
        assert_eq!(
            errored(deadline(), false),
            Ended::failed(
                ErrorClass::DeadlineExceeded,
                Some("Hook execution timed out after 30s".into())
            )
        );
        assert_eq!(
            errored(ExecutionError::Trap("unreachable".into()), false),
            Ended::failed(
                ErrorClass::Trap,
                Some("Hook execution error: WASM trap: unreachable".into())
            )
        );
        assert_eq!(
            errored(
                ExecutionError::Overloaded {
                    reason: crate::wasm_runtime::budget::Reason::Memory,
                    retry_after: Duration::from_secs(1),
                    ran: true,
                },
                false
            )
            .end(Settlement::Settled),
            RunEnd::Delivery {
                settled: Settled::Failed {
                    class: ErrorClass::Status(503),
                    message: Some(
                        "guest capacity exhausted while the request ran; it may have been \
                         partly applied"
                            .into()
                    ),
                },
                answered: None,
                dead_lettered: false,
            }
        );
        assert_eq!(
            Ended::errored(
                &PlatformError::Execution {
                    class: ErrorClass::DeadlineExceeded,
                    message: "WASM worker execution timed out".into(),
                    unanswered: None,
                },
                true
            ),
            Ended::failed(
                ErrorClass::DeadlineExceeded,
                Some("WASM worker execution timed out".into())
            )
        );
        assert_eq!(
            Ended::errored(
                &PlatformError::Internal("WASM runtime not available".into()),
                false
            ),
            Ended::failed(
                ErrorClass::Internal,
                Some("WASM runtime not available".into())
            )
        );
    }

    #[test]
    fn a_run_refused_for_capacity_is_a_run_only_once_its_delivery_is_not_deferred() {
        let overloaded = || Ended::Overloaded {
            class: ErrorClass::Status(503),
            message: "WASM guest capacity exhausted (memory)".into(),
        };
        let failed = |dead_lettered| RunEnd::Delivery {
            settled: Settled::Failed {
                class: ErrorClass::Status(503),
                message: Some("WASM guest capacity exhausted (memory)".into()),
            },
            answered: None,
            dead_lettered,
        };
        assert_eq!(overloaded().end(Settlement::Deferred), RunEnd::NotStarted);
        assert_eq!(overloaded().end(Settlement::Settled), failed(false));
        assert_eq!(overloaded().end(Settlement::DeadLettered), failed(true));
    }

    #[test]
    fn a_run_a_panic_drops_is_a_failure_of_the_platforms() {
        use crate::telemetry::support::{exported_by, log_attribute};
        let exported = exported_by(|| {
            let unwound = std::panic::catch_unwind(|| {
                let _running = Running::abandoned_as(
                    RunEvent::new(tracing::info_span!("reduced")),
                    RunEnd::Reduced,
                );
                panic!("the platform panics");
            });
            assert!(unwound.is_err());
        });
        let records = exported.runs();
        assert_eq!(records.len(), 1);
        for record in records {
            assert_eq!(record.severity_text(), Some("ERROR"));
            for (name, value) in [
                ("cufflink.outcome", "failed"),
                ("error.type", "internal"),
                (
                    "cufflink.error.message",
                    "the platform panicked during the run",
                ),
            ] {
                assert_eq!(
                    log_attribute(record, name).as_deref(),
                    Some(value),
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn a_run_a_panic_unwinds_through_is_a_failure_though_its_caller_catches_the_panic() {
        use crate::telemetry::support::{exported_by, log_attribute};
        use futures_util::FutureExt;
        use std::panic::AssertUnwindSafe;
        async fn panics() {
            panic!("the platform panics");
        }
        let migrated = async {
            let run = Running::new(RunEvent::new(tracing::info_span!("on_migrate")));
            panics().await;
            run.finish(RunEnd::Reduced);
        };
        let exported = exported_by(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime");
            assert!(runtime
                .block_on(AssertUnwindSafe(migrated).catch_unwind())
                .is_err());
        });
        let run = exported.run();
        assert_eq!(
            log_attribute(run, "cufflink.outcome").as_deref(),
            Some("failed")
        );
        assert_eq!(
            log_attribute(run, "error.type").as_deref(),
            Some("internal")
        );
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
            Ended::refused().end(Settlement::DeadLettered),
            RunEnd::Delivery {
                settled: Settled::Refused,
                answered: None,
                dead_lettered: true,
            }
        );
        assert_eq!(
            Ended::NotStarted.end(Settlement::DeadLettered),
            RunEnd::NotStarted
        );
        assert_eq!(Ended::Cancelled.end(Settlement::Settled), RunEnd::Cancelled);
        assert_eq!(
            Ended::Enqueued {
                job_id: Uuid::nil()
            }
            .end(Settlement::Settled),
            RunEnd::Enqueued {
                job_id: Uuid::nil()
            }
        );
    }
}
