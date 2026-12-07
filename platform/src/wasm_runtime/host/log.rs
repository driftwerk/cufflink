use super::event::{counted, fields_body, refused_or_applied};
use super::{read_guest_string, wrap, HostState};
use cufflink_telemetry::run::{guest_line, GUEST_TARGET};
use cufflink_types::event::{Allowance, Fields};
use std::collections::HashSet;
use tracing::Level;
use wasmtime::{Caller, Linker};

fn level(code: i32) -> Level {
    match code {
        0 => Level::ERROR,
        1 => Level::WARN,
        2 => Level::INFO,
        _ => Level::DEBUG,
    }
}

fn logged(state: &HostState, level: Level) {
    if let Some(event) = state.event() {
        event.logged(level);
    }
}

pub(super) fn register(
    linker: &mut Linker<HostState>,
    names: &mut HashSet<&'static str>,
) -> eyre::Result<()> {
    wrap(
        linker,
        names,
        "cufflink_log",
        |mut caller: Caller<'_, HostState>, code: i32, msg_ptr: i32, msg_len: i32| {
            if let Ok(msg) = read_guest_string(&mut caller, "cufflink_log", msg_ptr, msg_len) {
                let level = level(code);
                logged(caller.data(), level);
                match level {
                    Level::ERROR => tracing::error!(target: GUEST_TARGET, "[wasm] {}", msg),
                    Level::WARN => tracing::warn!(target: GUEST_TARGET, "[wasm] {}", msg),
                    Level::INFO => tracing::info!(target: GUEST_TARGET, "[wasm] {}", msg),
                    Level::DEBUG | Level::TRACE => {
                        tracing::debug!(target: GUEST_TARGET, "[wasm] {}", msg)
                    }
                }
            }
        },
    )?;

    wrap(
        linker,
        names,
        "cufflink_log_fields",
        |mut caller: Caller<'_, HostState>,
         code: i32,
         msg_ptr: i32,
         msg_len: i32,
         fields_ptr: i32,
         fields_len: i32| {
            const PATH: &str = "cufflink_log_fields";
            let Ok(msg) = read_guest_string(&mut caller, PATH, msg_ptr, msg_len) else {
                return;
            };
            let Ok(body) = fields_body(&mut caller, PATH, fields_ptr, fields_len) else {
                return;
            };
            let level = level(code);
            let mut fields = Fields::new(Allowance::Line);
            let dropped = refused_or_applied(&mut fields, body.as_deref());
            let state = caller.data();
            counted(state, &dropped);
            logged(state, level);
            guest_line(level, &msg, &fields);
        },
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_guest_level_reads_as_the_platform_logs_it() {
        assert_eq!(
            [0, 1, 2, 3, 7, -1].map(level),
            [
                Level::ERROR,
                Level::WARN,
                Level::INFO,
                Level::DEBUG,
                Level::DEBUG,
                Level::DEBUG
            ]
        );
    }
}
