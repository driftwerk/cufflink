use super::*;

fn verdict(end: RunEnd) -> (RunOutcome, Option<String>, Option<String>) {
    let Verdict {
        outcome,
        class,
        message,
    } = end.verdict().expect("a run that ran");
    (outcome, class.map(|class| class.to_string()), message)
}

fn http(status: u16, failure: Option<Failure>) -> RunEnd {
    RunEnd::Http { status, failure }
}

fn delivery(settled: Settled, answered: Option<u16>) -> RunEnd {
    RunEnd::Delivery {
        settled,
        answered,
        dead_lettered: false,
    }
}

fn database() -> Failure {
    Failure {
        class: ErrorClass::Database,
        message: "Internal database error".into(),
    }
}

fn ok() -> (RunOutcome, Option<String>, Option<String>) {
    (RunOutcome::Ok, None, None)
}

fn refused() -> (RunOutcome, Option<String>, Option<String>) {
    (RunOutcome::Refused, None, None)
}

fn failed(class: &str, message: Option<&str>) -> (RunOutcome, Option<String>, Option<String>) {
    (
        RunOutcome::Failed,
        Some(class.to_owned()),
        message.map(str::to_owned),
    )
}

#[test]
fn an_http_answer_is_ok_below_400_refused_below_500_and_failed_above() {
    [100, 200, 204, 302, 399]
        .into_iter()
        .for_each(|status| assert_eq!(verdict(http(status, None)), ok(), "{status}"));
    [400, 401, 404, 413, 422, 429, 499]
        .into_iter()
        .for_each(|status| {
            assert_eq!(verdict(http(status, None)), refused(), "{status}");
            assert_eq!(
                verdict(http(status, Some(database()))),
                refused(),
                "{status}"
            );
        });
    [500, 502, 503, 504].into_iter().for_each(|status| {
        assert_eq!(
            verdict(http(status, None)),
            failed(&status.to_string(), None),
            "{status}"
        )
    });
    assert_eq!(
        verdict(http(500, Some(database()))),
        failed("database", Some("Internal database error"))
    );
}

#[test]
fn a_client_that_went_away_cancels_the_run() {
    assert_eq!(
        verdict(RunEnd::Cancelled),
        (RunOutcome::Cancelled, Some("cancelled".into()), None)
    );
}

#[test]
fn a_delivery_is_judged_by_what_the_handler_did_and_answered() {
    assert_eq!(verdict(delivery(Settled::Handled, None)), ok());
    assert_eq!(verdict(delivery(Settled::Handled, Some(200))), ok());
    assert_eq!(verdict(delivery(Settled::Handled, Some(422))), refused());
    assert_eq!(
        verdict(delivery(Settled::Handled, Some(500))),
        failed("500", None)
    );
    [None, Some(202), Some(422), Some(503)]
        .into_iter()
        .for_each(|answered| {
            assert_eq!(
                verdict(delivery(Settled::Refused, answered)),
                refused(),
                "{answered:?}"
            )
        });
    assert_eq!(
        verdict(delivery(
            Settled::Failed {
                class: ErrorClass::Status(503),
                message: None,
            },
            Some(503)
        )),
        failed("503", None)
    );
    assert_eq!(
        verdict(delivery(
            Settled::Failed {
                class: ErrorClass::InvalidAnswer,
                message: None,
            },
            None
        )),
        failed("invalid_answer", None)
    );
    assert_eq!(
        verdict(delivery(
            Settled::Failed {
                class: ErrorClass::DeadlineExceeded,
                message: Some("WASM execution timed out after 30s".into()),
            },
            None
        )),
        failed(
            "deadline_exceeded",
            Some("WASM execution timed out after 30s")
        )
    );
    assert_eq!(
        verdict(delivery(Settled::Interrupted, None)),
        (RunOutcome::Cancelled, Some("interrupted".into()), None)
    );
}

#[test]
fn a_failure_carries_its_class_and_the_platforms_message() {
    assert_eq!(
        verdict(RunEnd::Failed(Failure {
            class: ErrorClass::DeadlineExceeded,
            message: "WASM handler timed out after 30s".into(),
        })),
        failed(
            "deadline_exceeded",
            Some("WASM handler timed out after 30s")
        )
    );
}

#[test]
fn an_enqueued_fire_and_a_reduction_that_succeeded_leave_no_record_and_a_run_never_started_leaves_nothing(
) {
    let enqueued = RunEnd::Enqueued {
        job_id: Uuid::nil(),
    };
    assert_eq!(verdict(enqueued.clone()), ok());
    assert!(!enqueued.records());
    assert_eq!(RunEnd::NotStarted.verdict(), None);
    assert!(!RunEnd::NotStarted.records());
    assert_eq!(verdict(RunEnd::Reduced), ok());
    assert!(!RunEnd::Reduced.records());
    assert_eq!(pairs(RunEnd::Reduced.attributes()), []);
    assert!(http(200, None).records());
    assert!(RunEnd::Cancelled.records());
}

#[test]
fn only_a_failed_run_is_logged_at_error() {
    assert_eq!(
        [
            RunOutcome::Ok,
            RunOutcome::Refused,
            RunOutcome::Failed,
            RunOutcome::Cancelled
        ]
        .map(|outcome| (outcome.as_str(), outcome.level())),
        [
            ("ok", Level::INFO),
            ("refused", Level::INFO),
            ("failed", Level::ERROR),
            ("cancelled", Level::INFO),
        ]
    );
}

#[test]
fn every_error_class_is_named_as_the_signal_contract_names_it() {
    assert_eq!(
        [
            ErrorClass::Status(503),
            ErrorClass::Trap,
            ErrorClass::OutOfMemory,
            ErrorClass::DeadlineExceeded,
            ErrorClass::FuelExhausted,
            ErrorClass::Runtime,
            ErrorClass::InvalidAnswer,
            ErrorClass::Database,
            ErrorClass::Pool,
            ErrorClass::Internal,
            ErrorClass::Enqueue,
            ErrorClass::Interrupted,
            ErrorClass::Cancelled,
            ErrorClass::ReducerFailed,
            ErrorClass::StateOverLimit,
        ]
        .map(|class| class.to_string()),
        [
            "503",
            "trap",
            "out_of_memory",
            "deadline_exceeded",
            "fuel_exhausted",
            "runtime",
            "invalid_answer",
            "database",
            "pool",
            "internal",
            "enqueue",
            "interrupted",
            "cancelled",
            "reducer_failed",
            "state_over_limit",
        ]
    );
}

fn pairs(attributes: Vec<KeyValue>) -> Vec<(String, Value)> {
    attributes
        .into_iter()
        .map(|kv| (kv.key.to_string(), kv.value))
        .collect()
}

#[test]
fn an_end_adds_what_only_it_knows() {
    assert_eq!(
        pairs(http(201, None).attributes()),
        [(attribute::HTTP_RESPONSE_STATUS_CODE.into(), Value::I64(201))]
    );
    assert_eq!(
        pairs(
            RunEnd::Delivery {
                settled: Settled::Refused,
                answered: Some(422),
                dead_lettered: true,
            }
            .attributes()
        ),
        [
            (attribute::ANSWERED_STATUS.into(), Value::I64(422)),
            (attribute::DELIVERY_DEAD_LETTERED.into(), Value::Bool(true)),
        ]
    );
    assert_eq!(pairs(delivery(Settled::Handled, None).attributes()), []);
    assert_eq!(
        pairs(
            RunEnd::Enqueued {
                job_id: Uuid::nil()
            }
            .attributes()
        ),
        [(
            attribute::JOB_ID.into(),
            Value::from(Uuid::nil().to_string())
        )]
    );
}

#[test]
fn every_tally_is_named_by_the_vocabulary() {
    assert_eq!(
        Call::ALL.map(Call::names),
        [
            (attribute::DB_CALLS, attribute::DB_DURATION_MS),
            (attribute::HTTP_CALLS, attribute::HTTP_DURATION_MS),
            (
                attribute::SERVICE_CALLS,
                attribute::SERVICE_CALL_DURATION_MS
            ),
        ]
    );
    assert!(Call::ALL
        .into_iter()
        .enumerate()
        .all(|(at, call)| call as usize == at));
}

#[test]
fn a_duration_is_in_milliseconds_to_the_microsecond() {
    assert_eq!(millis(Duration::from_nanos(12_345_678)), 12.345);
}

#[test]
fn a_duration_runs_to_the_first_mark_of_the_runs_end() {
    let event = RunEvent::new(Span::none());
    event.ended();
    let marked = event.elapsed(&event.facts());
    std::thread::sleep(Duration::from_millis(5));
    event.ended();
    assert_eq!(event.elapsed(&event.facts()), marked);
    event.finish(RunEnd::NotStarted);
}

#[test]
fn the_platforms_message_is_cut_to_its_limit() {
    let (_, _, message) = verdict(RunEnd::Failed(Failure {
        class: ErrorClass::Internal,
        message: "é".repeat(MAX_ERROR_MESSAGE_BYTES),
    }));
    let message = message.expect("a message");
    assert!(message.len() <= MAX_ERROR_MESSAGE_BYTES);
    assert!(message.ends_with(cufflink_types::event::ELLIPSIS));
}
