use super::{read_guest_bytes, wrap, GuestReadError, HostState};
use crate::telemetry::{inject_current_context, GuestId, PROPAGATED_HEADERS};
use cufflink_telemetry::run::RunEvent;
use cufflink_types::event::{unrun_count, Dropped, Fields, MAX_BODY_BYTES};
use std::collections::{BTreeMap, HashMap, HashSet};
use wasmtime::{Caller, Linker};

/// A call's body of fields, or `None` past [`MAX_BODY_BYTES`], which is
/// never read.
pub(super) fn fields_body(
    caller: &mut Caller<'_, HostState>,
    host_fn: &'static str,
    ptr: i32,
    len: i32,
) -> Result<Option<Vec<u8>>, GuestReadError> {
    match usize::try_from(len) {
        Ok(len) if len > MAX_BODY_BYTES => Ok(None),
        _ => read_guest_bytes(caller, host_fn, ptr, len).map(|body| Some(body.into_parts().0)),
    }
}

pub(super) fn refused_or_applied(fields: &mut Fields, body: Option<&[u8]>) -> Vec<Dropped> {
    match body {
        Some(body) => fields.apply(body),
        None => fields.refuse(Dropped::Bytes),
    }
}

/// What a call outside any run drops; a body past the limit, never read,
/// counts as one.
fn unrun(body: Option<&[u8]>) -> Vec<Dropped> {
    vec![Dropped::NoRun; body.map_or(1, unrun_count)]
}

/// Counts `dropped` in `cufflink_guest_event_fields_dropped_total`, and
/// answers how many entries were dropped.
pub(super) fn counted(state: &HostState, dropped: &[Dropped]) -> i32 {
    dropped
        .iter()
        .fold(BTreeMap::<Dropped, u64>::new(), |mut by_reason, reason| {
            *by_reason.entry(*reason).or_default() += 1;
            by_reason
        })
        .into_iter()
        .for_each(|(reason, count)| {
            metrics::counter!(
                "cufflink_guest_event_fields_dropped_total",
                "tenant" => state.identity.tenant_slug.clone(),
                "service" => state.identity.service_name.clone(),
                "reason" => reason.reason(),
            )
            .increment(count);
        });
    i32::try_from(dropped.len()).unwrap_or(i32::MAX)
}

/// The run's propagation headers, as `[name, value]` pairs in the order of
/// [`PROPAGATED_HEADERS`]; none off a run.
fn run_headers(event: Option<&RunEvent>) -> Vec<(String, String)> {
    if event.is_none() {
        return Vec::new();
    }
    let mut carrier = HashMap::new();
    inject_current_context(&mut carrier, GuestId::Replace);
    PROPAGATED_HEADERS
        .iter()
        .filter_map(|name| {
            carrier
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(key, value)| (key.clone(), value.clone()))
        })
        .collect()
}

pub(super) fn register(
    linker: &mut Linker<HostState>,
    names: &mut HashSet<&'static str>,
) -> eyre::Result<()> {
    wrap(
        linker,
        names,
        "cufflink_event_set",
        |mut caller: Caller<'_, HostState>, ptr: i32, len: i32| -> i32 {
            let body = host_try!(fields_body(&mut caller, "cufflink_event_set", ptr, len));
            let state = caller.data();
            let dropped = match state.event() {
                Some(event) => event.guest(|fields| refused_or_applied(fields, body.as_deref())),
                None => unrun(body.as_deref()),
            };
            counted(state, &dropped)
        },
    )?;

    wrap(
        linker,
        names,
        "cufflink_event_idle",
        |caller: Caller<'_, HostState>| -> i32 {
            caller
                .data()
                .event()
                .map_or(0, |event| i32::from(event.idle()))
        },
    )?;

    wrap(
        linker,
        names,
        "cufflink_run_headers",
        |mut caller: Caller<'_, HostState>| -> i32 {
            let Ok(text) = serde_json::to_string(&run_headers(caller.data().event())) else {
                return -1;
            };
            let len = i32::try_from(text.len()).unwrap_or(i32::MAX);
            match caller.data_mut().respond("cufflink_run_headers", text) {
                0 => len,
                refused => refused,
            }
        },
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cufflink_telemetry::run::RunEnd;

    #[test]
    fn a_call_outside_any_run_drops_each_entry_it_carried() {
        assert_eq!(
            unrun(Some(br#"{"order.id":"o-1","order.total":2.5}"#)),
            [Dropped::NoRun; 2]
        );
        assert_eq!(unrun(Some(b"not json")), [Dropped::NoRun]);
        assert_eq!(unrun(None), [Dropped::NoRun]);
    }

    #[test]
    fn a_body_past_the_limit_is_dropped_whole_unread() {
        let mut fields = Fields::new(cufflink_types::event::Allowance::Run);
        assert_eq!(refused_or_applied(&mut fields, None), [Dropped::Bytes]);
        assert_eq!(
            refused_or_applied(&mut fields, Some(br#"{"order.id":"o-1"}"#)),
            []
        );
        assert_eq!(fields.dropped(), 1);
        assert_eq!(fields.len(), 1);
    }

    #[test]
    fn the_run_headers_are_the_trace_and_the_request_id_in_order_and_none_off_a_run() {
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let (mut headers, mut unrun) = (Vec::new(), Vec::new());
        crate::telemetry::support::exported_by(|| {
            let span = cufflink_telemetry::scoped_span!(
                "request",
                cufflink_telemetry::Scope::service("acme", "orders", 1).with_request_id("req-9")
            );
            let event = RunEvent::new(span.clone());
            headers = span.in_scope(|| run_headers(Some(&event)));
            unrun = span.in_scope(|| run_headers(None));
            event.finish(RunEnd::Reduced);
        });
        let names: Vec<&str> = headers.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["traceparent", "tracestate", "X-Request-Id"]);
        assert_eq!(headers[2].1, "req-9");
        assert!(unrun.is_empty(), "{unrun:?}");
    }
}
