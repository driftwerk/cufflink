//! Service-identity tokens as the platform mints them, for tests that send
//! service calls.

use cufflink_platform::auth::service_identity::{self, ServiceIdentityKeys};

pub use cufflink_platform::auth::service_identity::Claims;

/// A `CUFFLINK_SERVICE_IDENTITY_KEYS` setting of one key.
pub const KEYS: &str = "k1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

/// The claims of a call from `front` to `back` within `tenant_id`, issued
/// now and valid for 30 seconds.
pub fn claims(tenant_id: uuid::Uuid) -> Claims {
    let now = chrono::Utc::now().timestamp();
    Claims {
        tenant_id,
        caller_service: "front".into(),
        caller_service_id: uuid::Uuid::new_v4(),
        caller_version: 1,
        target_service: "back".into(),
        method: "GET".into(),
        path: "/".into(),
        issued_at: now,
        expires_at: now + 30,
        jti: uuid::Uuid::new_v4(),
        depth: 1,
        on_behalf_of: None,
        acting_for: None,
    }
}

/// `claims` signed with [`KEYS`].
pub fn token(claims: &Claims) -> String {
    signed(KEYS, claims)
}

/// `claims` signed with the keys of `setting`.
pub fn signed(setting: &str, claims: &Claims) -> String {
    service_identity::mint(
        &ServiceIdentityKeys::from_setting(Some(setting)).expect("keys"),
        claims,
    )
    .expect("token")
}
