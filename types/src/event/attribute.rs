//! The names of the attributes the platform writes on a run's event and on
//! the resource it exports under.

pub const EVENT: &str = "cufflink.event";
pub const TENANT: &str = "cufflink.tenant";
pub const SERVICE: &str = "cufflink.service";
pub const VERSION: &str = "cufflink.version";
pub const HANDLER: &str = "cufflink.handler";
pub const KIND: &str = "cufflink.kind";
pub const OUTCOME: &str = "cufflink.outcome";
pub const DURATION_MS: &str = "cufflink.duration_ms";
pub const REQUEST_ID: &str = "request.id";
pub const COMMIT: &str = "cufflink.commit";
pub const PLATFORM_VERSION: &str = "cufflink.platform.version";

pub const HTTP_REQUEST_METHOD: &str = "http.request.method";
pub const HTTP_ROUTE: &str = "http.route";
pub const HTTP_RESPONSE_STATUS_CODE: &str = "http.response.status_code";
pub const USER_AGENT_ORIGINAL: &str = "user_agent.original";

pub const MESSAGING_SYSTEM: &str = "messaging.system";
pub const MESSAGING_DESTINATION_NAME: &str = "messaging.destination.name";
pub const MESSAGING_CONSUMER_GROUP_NAME: &str = "messaging.consumer.group.name";
pub const MESSAGING_MESSAGE_ID: &str = "messaging.message.id";
pub const DELIVERY_ATTEMPT: &str = "cufflink.delivery.attempt";

pub const SCHEDULE_NAME: &str = "cufflink.schedule.name";
pub const SCHEDULE_FIRE_AT: &str = "cufflink.schedule.fire_at";
pub const SCHEDULE_CATCH_UP: &str = "cufflink.schedule.catch_up";
pub const JOB_ID: &str = "cufflink.job.id";
pub const JOB_KIND: &str = "cufflink.job.kind";

pub const USER_ID: &str = "user.id";
pub const AUTH_METHOD: &str = "cufflink.auth.method";
pub const AUTH_API_KEY_ID: &str = "cufflink.auth.api_key_id";
pub const AUTH_SERVICE_ACCOUNT: &str = "cufflink.auth.service_account";
pub const CALLER_SERVICE: &str = "cufflink.caller.service";
pub const CALLER_DELEGATED: &str = "cufflink.caller.delegated";
/// Followed by the claim's name: `cufflink.claim.org_id`.
pub const CLAIM_PREFIX: &str = "cufflink.claim.";

pub const DB_CALLS: &str = "cufflink.db.calls";
pub const DB_DURATION_MS: &str = "cufflink.db.duration_ms";
pub const HTTP_CALLS: &str = "cufflink.http.calls";
pub const HTTP_DURATION_MS: &str = "cufflink.http.duration_ms";
pub const SERVICE_CALLS: &str = "cufflink.service_calls";
pub const SERVICE_CALL_DURATION_MS: &str = "cufflink.service_call.duration_ms";
pub const NATS_PUBLISHED: &str = "cufflink.nats.published";
pub const WASM_WAIT_MS: &str = "cufflink.wasm.wait_ms";
pub const EVENT_DROPPED: &str = "cufflink.event.dropped";
pub const EVENT_TRUNCATED: &str = "cufflink.event.truncated";
pub const IDLE: &str = "cufflink.idle";
pub const ANSWERED_STATUS: &str = "cufflink.answered.status";
pub const DELIVERY_DEAD_LETTERED: &str = "cufflink.delivery.dead_lettered";

pub const ERROR_TYPE: &str = "error.type";
pub const ERROR_MESSAGE: &str = "cufflink.error.message";
/// The one `cufflink.` attribute a guest writes, through its error code.
pub const ERROR_CODE: &str = "cufflink.error.code";

/// Every attribute of a run's event but the claims, which share
/// [`CLAIM_PREFIX`].
pub const RUN: &[&str] = &[
    EVENT,
    TENANT,
    SERVICE,
    VERSION,
    HANDLER,
    KIND,
    OUTCOME,
    DURATION_MS,
    REQUEST_ID,
    COMMIT,
    PLATFORM_VERSION,
    HTTP_REQUEST_METHOD,
    HTTP_ROUTE,
    HTTP_RESPONSE_STATUS_CODE,
    USER_AGENT_ORIGINAL,
    MESSAGING_SYSTEM,
    MESSAGING_DESTINATION_NAME,
    MESSAGING_CONSUMER_GROUP_NAME,
    MESSAGING_MESSAGE_ID,
    DELIVERY_ATTEMPT,
    SCHEDULE_NAME,
    SCHEDULE_FIRE_AT,
    SCHEDULE_CATCH_UP,
    JOB_ID,
    JOB_KIND,
    USER_ID,
    AUTH_METHOD,
    AUTH_API_KEY_ID,
    AUTH_SERVICE_ACCOUNT,
    CALLER_SERVICE,
    CALLER_DELEGATED,
    DB_CALLS,
    DB_DURATION_MS,
    HTTP_CALLS,
    HTTP_DURATION_MS,
    SERVICE_CALLS,
    SERVICE_CALL_DURATION_MS,
    NATS_PUBLISHED,
    WASM_WAIT_MS,
    EVENT_DROPPED,
    EVENT_TRUNCATED,
    IDLE,
    ANSWERED_STATUS,
    DELIVERY_DEAD_LETTERED,
    ERROR_TYPE,
    ERROR_MESSAGE,
    ERROR_CODE,
];

pub const SERVICE_NAME: &str = "service.name";
pub const SERVICE_NAMESPACE: &str = "service.namespace";
pub const SERVICE_VERSION: &str = "service.version";
pub const SERVICE_INSTANCE_ID: &str = "service.instance.id";
pub const DEPLOYMENT_ENVIRONMENT_NAME: &str = "deployment.environment.name";
pub const COMPONENT: &str = "cufflink.component";
pub const TELEMETRY_SDK_NAME: &str = "telemetry.sdk.name";
pub const TELEMETRY_SDK_LANGUAGE: &str = "telemetry.sdk.language";
pub const TELEMETRY_SDK_VERSION: &str = "telemetry.sdk.version";

/// The resource's attributes, including the three the collector moves the
/// scope's tenant, service and version to.
pub const RESOURCE: &[&str] = &[
    SERVICE_NAME,
    SERVICE_NAMESPACE,
    SERVICE_VERSION,
    SERVICE_INSTANCE_ID,
    DEPLOYMENT_ENVIRONMENT_NAME,
    COMPONENT,
    TELEMETRY_SDK_NAME,
    TELEMETRY_SDK_LANGUAGE,
    TELEMETRY_SDK_VERSION,
];

/// The fields Loki stores as structured metadata of its own on every
/// record.
pub const LOKI_OWN: &[&str] = &[
    "trace_id",
    "span_id",
    "severity_text",
    "severity_number",
    "flags",
    "observed_timestamp",
    "scope_name",
    "scope_version",
    "detected_level",
];

/// Loki's name for an attribute: every `.` becomes `_`.
pub fn loki_name(name: &str) -> String {
    name.replace('.', "_")
}

/// Whether `a` and `b` share a Loki name, without building either.
pub fn same_loki_name(a: &str, b: &str) -> bool {
    let loki = |byte: u8| if byte == b'.' { b'_' } else { byte };
    a.len() == b.len() && a.bytes().map(loki).eq(b.bytes().map(loki))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn every_name_is_listed_once_and_no_two_share_a_loki_name() {
        let names = RUN.iter().chain(RESOURCE).collect::<BTreeSet<_>>();
        assert_eq!(names.len(), RUN.len() + RESOURCE.len());
        let loki = names
            .iter()
            .map(|name| loki_name(name))
            .chain(LOKI_OWN.iter().map(|name| name.to_string()))
            .collect::<BTreeSet<_>>();
        assert_eq!(loki.len(), names.len() + LOKI_OWN.len());
    }

    #[test]
    fn loki_turns_every_dot_into_an_underscore() {
        assert_eq!(
            loki_name(MESSAGING_CONSUMER_GROUP_NAME),
            "messaging_consumer_group_name"
        );
        assert_eq!(loki_name("order_id"), "order_id");
    }

    #[test]
    fn two_names_share_a_loki_name_when_their_dots_and_underscores_line_up() {
        assert!(same_loki_name("order.id", "order_id"));
        assert!(same_loki_name("order.id", "order.id"));
        assert!(same_loki_name(SERVICE_INSTANCE_ID, "service_instance_id"));
        assert!(!same_loki_name("order.id", "order.ids"));
        assert!(!same_loki_name("order.id", "orderxid"));
        assert!(!same_loki_name("", "a"));
    }
}
