# Storage hand-off: a declared sender writes into a receiver's `handoff/<sender>/` path

Issue #183.

## Outcome

Under `storage_scope` `strict`, a guest touches only
`tenants/<tenant>/<service>/` in a listed bucket. A service that must give
another service a file it holds has no sanctioned way to do it: an event
cannot carry the bytes (a NATS message is capped at `max_payload`), a
presigned link in an event puts a bearer credential in a stored stream,
and a tenant bucket gives up strict scope for every key in it.

With this change:

- A receiving service names, in its manifest, the services of its tenant
  that may hand it files:

  ```rust,ignore
  service! {
      name: "archive",
      tables: [],
      storage: { handoff_from: ["intake"] },
  }
  ```

- A declared sender may **upload** (create or replace an object) under
  `tenants/<tenant>/<receiver>/handoff/<sender>/`, and nowhere else in the
  receiver's space. It may not read, head, presign, delete or transform
  there, and it may not write under another sender's path.
- The receiver keeps its whole prefix, `handoff/` included, as today: it
  reads a hand-off object, copies it into its own keys and deletes it.
- Strict scope is otherwise unchanged for every guest, and `legacy` scope,
  tenant buckets and the reserved checks do not change at all.
- Events carry keys only (a claim check).

The sender calls `storage::upload` (or `upload_with`) with the receiver's
hand-off key; there is no new host function and no new SDK call.

## 1. What the platform does today

- Every guest storage call takes its store from
  `storage_scope::resolve` (`platform/src/wasm_runtime/storage_scope.rs`):
  `s3_download`, `s3_download_many`, `s3_presign_upload`,
  `s3_presign_download`, `s3_delete`, `s3_upload`, `s3_head`
  (`host/storage.rs`), the image transforms (`host/image.rs`) and the
  streamed `Response::s3_object` (`router/custom/stream.rs`).
- `resolve` builds a `StorageContext` (tenant, service, platform bucket,
  bucket claims, `storage_scope` config) and calls `route`: the reserved
  checks (`invalid_bucket`, `platform_prefix`, `path_traversal`), then a
  registered tenant bucket's own rules, then `storage_scope` through
  `violation`, applied in the tenant's policy mode.
- `violation` decides on keys only: under `strict` every key must start
  with `strict_prefix(tenant, service)`, else `key_outside_prefix`. It does
  not know which operation is asked for.
- Per-tenant data a host call reads synchronously lives in the
  `TenantCatalog` snapshot (`tenant_catalog.rs`): policies, NATS claims,
  extension registrations, bucket claims and tenant buckets. It is loaded
  by the platform and by the worker, reloaded every 60 s and on
  `cufflink.tenants.changed`, and refreshed by writes that change it
  (`TenantCatalog::refresh`, as the native deployer does after it writes
  extension registrations).
- The `ServiceRegistry` holds deployed manifests, but behind a
  `tokio::sync::RwLock`, and the worker does not load it.

## 2. Design

### 2.1 Manifest

`types/src/manifest/service.rs` gains a `storage` block, shaped as
`observability` is:

```rust,ignore
#[serde(default, skip_serializing_if = "StorageOptions::is_empty")]
pub storage: StorageOptions,

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageOptions {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handoff_from: Vec<String>,
}
```

- JSON: `"storage": {"handoff_from": ["intake"]}`; absent when empty, so
  every existing manifest serialises, hashes and round-trips as before.
- `StorageOptions::check(&self, service: &str) -> Result<(), String>`, the
  one rule for the macro and the platform: at most
  `MAX_HANDOFF_SENDERS` (16) names; each a valid service name
  (`slug::is_valid_service_name`); none equal to `service`; none listed
  twice. Every message starts `storage.handoff_from:`.
- Macro (`sdk-macros/src/service_macro/mod.rs`): keyword `storage`,
  given once (`keywords::once`), parsed as `{ handoff_from: ["a", ...] }`
  by `parse_storage`, mirroring `parse_observability`, and checked with
  `StorageOptions::check` at compile time. `emit.rs` always emits
  `storage: ::cufflink::manifest::StorageOptions { handoff_from: vec![..] }`.
  The "expected one of" message names `storage`.
- Platform (`deployer/validator/mod.rs`): `validate_manifest` runs
  `manifest.storage.check(&manifest.name)`, and refuses a non-empty
  `storage` on a service the platform does not run (`web`, `native`), which
  has no guest to read its prefix.
- Feature `storage_handoff` (`types/src/features.rs`), derived in
  `service_features` when `handoff_from` is non-empty and advertised by
  `wasm_runtime::FEATURES`. An older platform would drop the key and refuse
  every hand-off silently; the demanded feature makes it refuse the deploy
  instead (422, naming the feature).

### 2.2 Where the platform learns a receiver's senders

The senders are tenant data a host call must read synchronously, on the
platform and on the worker, so they join the `TenantCatalog` beside
extension registrations:

- `storage_scope::Handoffs`, a `BTreeMap<receiver, BTreeSet<sender>>`
  with `admits(receiver, sender) -> bool`, built with `FromIterator<(String,
  String)>`.
- `TenantEntry` gains `handoffs: Arc<Handoffs>` (empty by default) and
  `with_handoffs`; `TenantCatalog::handoffs(tenant_id) -> Arc<Handoffs>`
  answers an empty set for an unknown tenant.
- `repo/storage_handoffs.rs` reads them from what is deployed, as
  `repo::extensions::declarations` reads `extensions`:

  ```sql
  SELECT s.tenant_id, s.name, sender.name
  FROM services s
  JOIN deployments d ON d.service_id = s.id AND d.version = s.current_version
  CROSS JOIN LATERAL jsonb_array_elements_text(d.manifest->'storage'->'handoff_from') AS sender(name)
  WHERE s.status = 'active'
  ```

  `list_all` for `reload`, `list_for_tenant` for the single-tenant `load`
  path. Only active services' current versions count, so a receiver that
  is not deployed, inactive or deleted declares nobody.
- **Freshness.** Every change of what a service has deployed and active
  refreshes the catalog (`TenantCatalog::refresh`: reload here, then
  `cufflink.tenants.changed` for every replica and worker):
  `deployer::module::announce` (every activation: deploy, rollback, module
  upload), and the status change and delete of `api/services.rs`. Tenant
  delete already refreshes it. Should a notification be lost, a replica
  picks the change up within the 60 s reload; a revoked sender can write to
  the hand-off path for at most that long, and only there.
- The hot path is one snapshot read and one `Arc` clone per storage call,
  as `bucket_claims` already does, and the map is looked up only for a key
  outside the caller's own prefix.

### 2.3 Operations

`storage_scope::Operation` names what a call does to its keys:

| Variant | Calls |
|---------|-------|
| `Write` | `s3_upload` (`storage::upload`, `upload_with`) |
| `Read` | `s3_download`, `s3_download_many`, `s3_head`, the image transforms (they read their source; their key list mixes the source and the outputs), the streamed response |
| `Presign` | `s3_presign_upload`, `s3_presign_download` (both hand a bearer URL out) |
| `Delete` | `s3_delete` |

Only `Write` admits a hand-off key. `StorageContext` gains `operation` and
`handoffs: &Handoffs`, so `route` keeps its arity; `resolve` takes the
operation, and each caller names its own: `HostState::storage_for`,
`guest_store`, `counted_store` and `guest_storage` take an `Operation`.

### 2.4 The rule

`violation`'s `strict` arm keeps its checks in order (allowlist first, then
`strict_requires_allowlist`), then judges each key outside the caller's own
prefix with one pure function, and refuses with the first key's code:

```text
key under own prefix                                   -> admitted (unchanged)
tenants/<t>/<r>/handoff/<s>/<name>, name non-empty:
    t != own tenant                                    -> handoff_foreign_tenant
    s != caller                                        -> handoff_wrong_sender
    r does not declare the caller                      -> handoff_not_declared
    operation is not Write                             -> handoff_write_only
    otherwise                                          -> admitted
any other key under tenants/<own>/<r>/ where r declares the caller
                                                       -> handoff_outside_path
anything else                                          -> key_outside_prefix (unchanged)
```

- Segments are matched exactly (`split('/')`), so `tenants/harbor//archive`,
  an empty sender segment, `handoff/intake` with no trailing object name and
  `handoff/intake/` itself are never a hand-off key. A traversal segment is
  refused before (`path_traversal`, reserved, every mode).
- A key outside the hand-off shape, for a service that declares nobody,
  keeps `key_outside_prefix`: no guest sees a new refusal code for a key it
  was refused before, except a key shaped as a hand-off or aimed at a
  receiver that declares it.
- `legacy` scope returns before the arm (unchanged). The hand-off applies
  only on the `storage_scope` route, in a bucket the tenant lists: a
  registered tenant bucket keeps its own rules (`route` returns before
  `violation`), and a bucket outside the allowlist stays
  `bucket_not_allowed`.
- In `warn` and `off` modes the codes are recorded and the call proceeds,
  as for every `storage_scope` violation.
- The receiver needs nothing: `handoff/` is under its own prefix.

### 2.5 Every path, after the change

| Path | Operation | Change |
|------|-----------|--------|
| `host/storage.rs` `s3_upload` | `Write` | may write a hand-off key |
| `s3_download`, `s3_download_many`, `s3_head` | `Read` | none for the caller's own keys |
| `s3_presign_upload`, `s3_presign_download` | `Presign` | none |
| `s3_delete` | `Delete` | none |
| `host/image.rs` transforms | `Read` | none |
| `router/custom/stream.rs` | `Read` | none |
| `contract_tests` | `Read` | builds the new context fields |

## 3. Tests

No test is left partial and no behaviour is left as a todo.

- `storage_scope.rs` unit tests, in its table style, over `code(..)` and
  `route(..)`:
  - a declared sender's `Write` to its own hand-off path is admitted, in
    a listed bucket, the platform bucket included when listed;
  - each refusal with its code: `handoff_not_declared` (receiver declares
    another sender; receiver absent from the map), `handoff_wrong_sender`,
    `handoff_outside_path` (receiver root, another receiver path,
    `handoff/<sender>` with no name, `handoff/<sender>/`),
    `handoff_write_only` for `Read`, `Presign` and `Delete`,
    `handoff_foreign_tenant`, `path_traversal` through a hand-off key, and
    a multi-key call with one bad key;
  - unchanged: a service that declares nobody keeps `key_outside_prefix`;
    `legacy` admits as before; `strict` without an allowlist stays
    `strict_requires_allowlist`; an unlisted bucket stays
    `bucket_not_allowed`; a tenant bucket judges a hand-off key by its own
    prefixes; the receiver reads, deletes and presigns its whole prefix;
  - every policy mode: `enforce` refuses, `warn`/`off` admit.
  - `Handoffs::admits` and its build from rows.
- `types`: `StorageOptions::check` (bounds, names, self, duplicates); the
  manifest without `storage` serialises as before; `deny_unknown_fields`;
  a case in `r3_fields` (`/storage`, `storage_handoff`).
- `sdk-macros`: the block is emitted, each refusal is a compile error with
  its message, `storage` given twice is refused.
- `deployer/validator`: a deploy naming itself, a malformed or repeated
  name, too many names, or `storage` on a web or native service is refused.
- `tenant_catalog`: an entry holds its tenant's senders; an unknown
  tenant answers none.
- Integration (`platform/tests/storage_v2_upload_head.rs`): the
  `storage-v2` guest deployed twice in one tenant, as `intake` and
  `archive`, under `strict` with an allowlist:
  - before `archive` declares `intake`, the upload is denied;
  - after, `intake` uploads to `archive`'s hand-off path, and its head and
    download there are denied, as is an upload under another sender's path
    or outside `handoff/`;
  - `archive` heads and downloads the object;
  - redeployed without the declaration, `archive` no longer admits the
    upload (freshness).
- `api/version.rs`'s documented-features test holds `storage_handoff` to a
  row in `docs/versions.md`.

## 4. Docs

- `docs/wasm-guide.md`, storage module: the hand-off rule and the codes.
- `docs/policies.md`, the `storage_scope` row and its codes;
  `docs/tenant-isolation.md`, storage: what a hand-off opens and what it
  does not.
- `docs/guides.md`, Guide 9: "Handing a file to another service" (claim
  check: upload to the receiver's hand-off key, publish an event carrying
  the key, the receiver copies the object into its own prefix and deletes
  the hand-off object; leftovers are the receiver's to sweep, for example
  with a schedule, as a sender can neither list nor delete them).
- `docs/versions.md`: `storage_handoff` under "Features added in the next
  release", a "Changes in the next release" note, and the rollback row (an
  older platform drops the key and refuses every hand-off; roll receivers
  back first or accept that).

## 5. Code standards

- Pure rules in `storage_scope.rs`, no I/O; iterator combinators over
  loops; no `unwrap` outside tests.
- No comment that the code does not need; no duplicated rule: the
  manifest check lives once in `types`, the key rule once in
  `storage_scope`.
- `cargo fmt`, `cargo clippy --all-targets -- -D warnings` and the
  workspace tests pass on CI.

## 6. Not in this change

- Listing: a guest has no list call, so neither side gains one.
- Hand-off across tenants: refused by design.
- Hand-off into a tenant bucket: a registered bucket keeps its own key
  prefixes, which are per tenant, not per service.
