use super::*;
use serde_json::json;

fn run() -> Fields {
    Fields::new(Allowance::Run)
}

fn text(value: &str) -> Value {
    Value::Str(value.to_owned())
}

fn body(value: serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(&value).expect("serialize")
}

fn set_keys(fields: &Fields) -> Vec<&str> {
    fields.iter().map(|(key, _)| key).collect()
}

#[test]
fn a_key_is_dotted_lowercase_segments_of_at_most_64_bytes() {
    let longest = format!("a{}", "b".repeat(MAX_KEY_BYTES - 1));
    ["a", "order.id", "order.status.from", "o2.line_3", &longest]
        .into_iter()
        .for_each(|key| assert_eq!(check_key(key), Ok(()), "{key}"));

    let too_long = format!("{longest}b");
    [
        "",
        "Order",
        "order.Id",
        "1order",
        "_order",
        "order.",
        ".order",
        "order..id",
        "order.1d",
        "order-id",
        "order id",
        "ordér",
        &too_long,
    ]
    .into_iter()
    .for_each(|key| assert_eq!(check_key(key), Err(KeyError::Syntax), "{key}"));
}

#[test]
fn each_reserved_prefix_and_exact_key_is_the_platforms() {
    RESERVED_PREFIXES
        .iter()
        .map(|prefix| format!("{prefix}x"))
        .chain(RESERVED_KEYS.iter().map(|key| key.to_string()))
        .for_each(|key| assert_eq!(check_key(&key), Err(KeyError::Reserved), "{key}"));
    [
        "users.id",
        "event",
        "requests.total",
        "levels",
        "message_count",
    ]
    .into_iter()
    .for_each(|key| assert_eq!(check_key(key), Ok(()), "{key}"));
}

#[test]
fn a_key_whose_loki_name_is_the_platforms_collides() {
    let platforms = attribute::RUN
        .iter()
        .chain(attribute::RESOURCE)
        .map(|name| attribute::loki_name(name))
        .chain(attribute::LOKI_OWN.iter().map(|name| name.to_string()))
        .chain(["cufflink_x".to_owned(), "cufflink_claim_org_id".to_owned()]);
    platforms.for_each(|key| assert_eq!(check_key(&key), Err(KeyError::Collision), "{key}"));
    ["request_id", "user_id", "cufflink_outcome", "error_type"]
        .into_iter()
        .for_each(|key| assert_eq!(check_key(key), Err(KeyError::Collision), "{key}"));
    assert_eq!(check_key("cufflink"), Ok(()));
}

#[test]
fn a_second_key_with_one_loki_name_collides_whatever_the_order() {
    let mut fields = run();
    assert_eq!(fields.set("order.id", text("o-1")), Ok(()));
    assert_eq!(fields.set("order_id", text("o-2")), Err(Dropped::Collision));

    let mut fields = run();
    assert_eq!(fields.set("order_id", text("o-2")), Ok(()));
    assert_eq!(fields.set("order.id", text("o-1")), Err(Dropped::Collision));
    assert_eq!(set_keys(&fields), ["order_id"]);
    assert_eq!(fields.dropped(), 1);
}

#[test]
fn setting_a_key_again_replaces_it_and_counts_once() {
    let mut fields = run();
    (0..1000).for_each(|at| {
        assert_eq!(fields.set("order.total", Value::I64(at)), Ok(()));
    });
    assert_eq!(fields.len(), 1);
    assert_eq!(
        fields.iter().collect::<Vec<_>>(),
        [("order.total", &Value::I64(999))]
    );
    (1..Allowance::Run.keys()).for_each(|at| {
        assert_eq!(fields.set(&format!("k{at}"), Value::Bool(true)), Ok(()));
    });
    assert_eq!(fields.set("order.total", Value::I64(0)), Ok(()));
    assert_eq!(fields.dropped(), 0);
}

#[test]
fn past_the_key_allowance_a_new_key_is_dropped() {
    [Allowance::Run, Allowance::Line]
        .into_iter()
        .for_each(|allowance| {
            let mut fields = Fields::new(allowance);
            (0..allowance.keys()).for_each(|at| {
                assert_eq!(fields.set(&format!("k{at}"), Value::I64(1)), Ok(()));
            });
            assert_eq!(fields.set("one.more", Value::I64(1)), Err(Dropped::Count));
            assert_eq!(fields.len(), allowance.keys());
            assert_eq!(fields.dropped(), 1);
        });
    assert_eq!((Allowance::Run.keys(), Allowance::Line.keys()), (48, 16));
}

#[test]
fn past_the_byte_allowance_a_value_is_dropped_and_only_current_values_count() {
    let mut fields = run();
    let full = "x".repeat(MAX_VALUE_BYTES);
    (0..16).for_each(|at| {
        assert_eq!(fields.set(&format!("k{at}"), text(&full)), Ok(()));
    });
    assert_eq!(fields.set("flag", Value::Bool(true)), Err(Dropped::Bytes));
    assert_eq!(fields.set("k0", text("short")), Ok(()));
    assert_eq!(fields.set("flag", Value::Bool(true)), Ok(()));
    assert_eq!(fields.set("count", Value::I64(1)), Ok(()));
    assert_eq!(fields.set("k0", text(&full)), Err(Dropped::Bytes));
    assert_eq!(
        fields.iter().find(|(key, _)| *key == "k0"),
        Some(("k0", &text("short")))
    );
    assert_eq!(fields.dropped(), 2);
    assert_eq!(
        (Allowance::Run.bytes(), Allowance::Line.bytes()),
        (4096, 4096)
    );
}

#[test]
fn a_long_string_is_cut_at_a_character_boundary_to_the_value_limit() {
    let mut fields = run();
    assert_eq!(fields.set("note", text(&"é".repeat(200))), Ok(()));
    let Some((_, Value::Str(cut))) = fields.iter().next() else {
        panic!("a string")
    };
    assert!(cut.len() <= MAX_VALUE_BYTES);
    assert!(cut.ends_with(ELLIPSIS));
    assert_eq!(cut.trim_end_matches(ELLIPSIS), "é".repeat(126));
    assert_eq!(fields.truncated(), 1);

    let exact = "x".repeat(MAX_VALUE_BYTES);
    assert_eq!(cut_to(&exact), exact);
    assert_eq!(
        cut_to(&format!("{exact}x")),
        format!("{}{ELLIPSIS}", "x".repeat(MAX_VALUE_BYTES - 3))
    );
}

fn cut_to(value: &str) -> String {
    cut(value, MAX_VALUE_BYTES).into_owned()
}

#[test]
fn a_float_that_is_not_finite_is_dropped() {
    let mut fields = run();
    [f64::NAN, f64::INFINITY, f64::NEG_INFINITY]
        .into_iter()
        .for_each(|number| {
            assert_eq!(fields.set("ratio", Value::F64(number)), Err(Dropped::Value))
        });
    assert_eq!(fields.set("ratio", Value::F64(0.5)), Ok(()));
    assert_eq!(fields.dropped(), 3);
}

#[test]
fn json_numbers_become_i64_when_they_fit_and_f64_otherwise() {
    let mut fields = run();
    let dropped = fields.apply(&body(json!({
        "a": 42,
        "b": -7,
        "c": u64::MAX,
        "d": 1.5,
        "e": 2.0,
        "f": "text",
        "g": true,
    })));
    assert_eq!(dropped, []);
    assert_eq!(
        fields.iter().collect::<Vec<_>>(),
        [
            ("a", &Value::I64(42)),
            ("b", &Value::I64(-7)),
            ("c", &Value::F64(u64::MAX as f64)),
            ("d", &Value::F64(1.5)),
            ("e", &Value::F64(2.0)),
            ("f", &text("text")),
            ("g", &Value::Bool(true)),
        ]
    );
}

#[test]
fn a_null_array_or_object_value_drops_its_entry_alone() {
    let mut fields = run();
    let dropped = fields.apply(&body(json!({
        "a": null,
        "b": [1],
        "c": {"d": 1},
        "e": 1,
    })));
    assert_eq!(dropped, [Dropped::Value; 3]);
    assert_eq!(set_keys(&fields), ["e"]);
    assert_eq!(fields.dropped(), 3);
}

#[test]
fn a_body_that_is_not_an_object_or_is_too_long_is_dropped_whole() {
    let not_objects: [&[u8]; 5] = [b"", b"[]", b"\"a\"", b"{", &[0xff, 0xfe]];
    not_objects.into_iter().for_each(|raw| {
        let mut fields = run();
        assert_eq!(fields.apply(raw), [Dropped::NotJson], "{raw:?}");
        assert_eq!(fields.dropped(), 1);
    });

    let mut fields = run();
    let long = body(json!({"a": "x".repeat(MAX_BODY_BYTES)}));
    assert_eq!(fields.apply(&long), [Dropped::Bytes]);
    assert!(fields.is_empty());
}

#[test]
fn a_refused_call_counts_once_and_sets_nothing() {
    let mut fields = run();
    fields.set("order.id", Value::I64(7)).expect("set");
    assert_eq!(fields.refuse(Dropped::Bytes), [Dropped::Bytes]);
    assert_eq!(fields.dropped(), 1);
    assert_eq!(set_keys(&fields), ["order.id"]);
}

#[test]
fn one_call_reports_each_dropped_entry_by_reason() {
    let mut fields = run();
    let dropped = fields.apply(&body(json!({
        "Bad": 1,
        "cufflink.x": 1,
        "user_id": "u-1",
        "order.id": "o-1",
        "order_id": "o-2",
    })));
    assert_eq!(
        dropped,
        [
            Dropped::Syntax,
            Dropped::Reserved,
            Dropped::Collision,
            Dropped::Collision
        ]
    );
    assert_eq!(set_keys(&fields), ["order.id"]);
    assert_eq!(fields.dropped(), 4);
}

#[test]
fn the_error_code_is_the_one_platform_key_a_run_accepts() {
    let mut fields = run();
    assert_eq!(
        fields.set(attribute::ERROR_CODE, text("order_closed")),
        Ok(())
    );
    assert_eq!(fields.error_code(), Some("order_closed"));
    assert!(fields.is_empty());

    let too_long = "a".repeat(MAX_ERROR_CODE_BYTES + 1);
    [
        text(""),
        text("Order"),
        text("order closed"),
        text(&too_long),
        Value::I64(7),
    ]
    .into_iter()
    .for_each(|code| {
        assert_eq!(
            fields.set(attribute::ERROR_CODE, code.clone()),
            Err(Dropped::Value),
            "{code:?}"
        )
    });
    assert_eq!(fields.error_code(), Some("order_closed"));
    assert!(is_error_code(&"a".repeat(MAX_ERROR_CODE_BYTES)));
    assert!(is_error_code("payment.declined_2"));

    let mut line = Fields::new(Allowance::Line);
    assert_eq!(
        line.set(attribute::ERROR_CODE, text("order_closed")),
        Err(Dropped::Reserved)
    );
    assert_eq!(line.error_code(), None);
}

#[test]
fn every_reason_is_named_as_the_metric_labels_it() {
    assert_eq!(
        Dropped::ALL.map(Dropped::reason),
        [
            "syntax",
            "reserved",
            "collision",
            "count",
            "bytes",
            "value",
            "not_json",
            "no_run"
        ]
    );
    assert_eq!(Dropped::from(KeyError::Syntax), Dropped::Syntax);
    assert_eq!(Dropped::from(KeyError::Reserved), Dropped::Reserved);
    assert_eq!(Dropped::from(KeyError::Collision), Dropped::Collision);
}

#[test]
fn a_cut_never_passes_its_limit_even_below_the_ellipsis() {
    let text = "éabcd";
    assert_eq!(cut(text, 0), "");
    assert_eq!(cut(text, 1), "");
    assert_eq!(cut(text, 2), "é");
    assert_eq!(cut(text, 3), ELLIPSIS.to_string());
    assert_eq!(cut(text, 4), format!("{ELLIPSIS}"));
    assert_eq!(cut(text, 5), format!("é{ELLIPSIS}"));
    assert_eq!(cut(text, 6), text);
    (0..=text.len()).for_each(|max| assert!(cut(text, max).len() <= max, "{max}"));
}

#[test]
fn which_of_two_keys_with_one_loki_name_is_kept_does_not_depend_on_the_bodys_order() {
    [
        br#"{"order.id": "o-1", "order_id": "o-2"}"#.as_slice(),
        br#"{"order_id": "o-2", "order.id": "o-1"}"#.as_slice(),
    ]
    .into_iter()
    .for_each(|raw| {
        let mut fields = run();
        assert_eq!(fields.apply(raw), [Dropped::Collision]);
        assert_eq!(set_keys(&fields), ["order.id"]);
    });
}

#[test]
fn a_body_of_exactly_the_limit_is_read() {
    let padding = MAX_BODY_BYTES - br#"{"a":""}"#.len();
    let exact = body(json!({"a": "x".repeat(padding)}));
    assert_eq!(exact.len(), MAX_BODY_BYTES);
    let mut fields = run();
    assert_eq!(fields.apply(&exact), []);
    assert_eq!(fields.truncated(), 1);
}

#[test]
fn a_call_outside_any_run_drops_each_entry_or_the_body_as_one() {
    assert_eq!(
        unrun_count(&body(json!({"order.id": "o-1", "order.total": 2.5}))),
        2
    );
    assert_eq!(unrun_count(&body(json!({}))), 0);
    assert_eq!(unrun_count(b"not json"), 1);
    assert_eq!(unrun_count(&body(json!(["order.id"]))), 1);
    assert_eq!(unrun_count(&vec![b' '; MAX_BODY_BYTES + 1]), 1);
}
