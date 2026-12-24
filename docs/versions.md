# Versions and Platform Features

A platform advertises what it can do in `GET /api/version` →
`supports`. A service manifest lists what it needs in
`required_platform_features`, and a deploy that needs a feature the platform
lacks is refused (422) instead of running without it. The CLI checks the same
list before uploading, and prints what it negotiated:

```
platform sha-4f2a… (features bundled_wasm, …) ← sdk v0.27.0 (needs db_v2, route_posture)
```

`cufflink --version` prints the CLI's version; with `--env <name>` it also
prints that environment's platform version, deploy API and features.

The tables below are every feature a platform of this release advertises; a
platform test reads them and fails when they and `supports` differ, and an
SDK test fails when the map of cargo features differs from what the SDK
declares.

## Where a requirement comes from

- **The manifest** — the `service!` macro derives the features the declared
  shape needs (for example `route_posture` for any route posture,
  `scoped_permissions` for a table with `scoped_by`). A manifest without new
  declarations derives exactly what it did before, so its deploy hash is
  unchanged.
- **The module** — `cufflink-fn` cargo features that change what a guest
  imports or emits write their name into the module's `cufflink.features`
  custom section ([the map](#sdk-cargo-features)). Both the CLI and the
  platform read it at deploy and upload.

## SDK cargo features

| `cufflink-fn` feature | Platform feature it requires |
|-----------------------|------------------------------|
| `db-v2` | `db_v2` |
| `cache` | `cache` |
| `service-call` | `service_call` |
| `response-v2` | `response_v2` |
| `response-raw-json` | `response_raw_json` (and `response_v2`, which it enables) |
| `delivery-control` | `delivery_control` (and `response_v2`, which it enables) |
| `nats-publish-v2` | `nats_publish_v2` |
| `http-v2` | `http_v2` |
| `storage-v2` | `storage_v2` |
| `storage-acl` | `storage_acl` (and `storage_v2`, which it enables) |
| `util-v2` | `util_v2` |
| `ext-call` | `ext_call` |
| `guest-statement-timeout` | `guest_statement_timeout` (and `db_v2`, which it enables) |
| `sql-parse` | `sql_parse` (and `db_v2`, which it enables) |
| `wide-events` | `wide_events` |
| `test-host` | none: it runs handlers natively in `cargo test` ([testing](testing.md)) |
| `stripe` | none |

## Features before R2

| Feature | Provides |
|---------|----------|
| `bundled_wasm` | a deploy carries its module |
| `on_migrate` | the `on_migrate` hook, run on every deploy that is not skipped |
| `wasm_hash_echo` | the deploy answer carries the hash of the module it stored |
| `deploy_fanout` | every replica is told of a deploy and loads its module |
| `tenant_policies` | [per-tenant policies](policies.md) |
| `route_posture` | [route postures](routing.md), derived from any declared posture |
| `nats_publish_authz` | a guest publishes only within its tenant's subjects |
| `forward_auth` | a route that declares it hands the caller's credentials to its guest |
| `graphql_opt_in` | GraphQL only for services that declare it |
| `host_core` | logging, responses, time, UUIDs, tenant and config |
| `db` | `db::query` and `db::execute` |
| `db_execute_all` | `db::execute_all`: statements in one transaction |
| `db_query_read_only` | `db::query_read_only` |
| `http_fetch` | `http::*` |
| `http_fetch_timeout` | `http::*` with a timeout |
| `http_fetch_many` | concurrent fetches |
| `nats` | `nats::publish` and `nats::request` |
| `s3` | object download and presigned URLs |
| `s3_delete` | object delete |
| `s3_download_many` | concurrent downloads |
| `image_transform` | JPEG, WebP and AVIF transforms |
| `image_transform_multi` | several variants in one call |
| `redis` | the legacy Redis calls |
| `jobs` | `jobs::enqueue` |

## Features added in R2

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `db_v2` | the guest enables `cufflink-fn/db-v2` | [SQL with bound parameters](db-v2.md) |
| `cache` | the guest enables `cufflink-fn/cache` | the [namespaced cache](service-calls.md#the-namespaced-cache) |
| `service_call` | the guest enables `cufflink-fn/service-call` | [service calls](service-calls.md) |
| `precompiled_modules` | never demanded | compiled modules cached per engine version |
| `scoped_permissions` | any table sets `scoped_by` | [scoped permissions](scoped-permissions.md) |
| `response_v2` | the guest enables `cufflink-fn/response-v2` | [statuses, headers, files, streamed objects and events](routing.md#responses-cufflink-fn-feature-response-v2) |
| `route_matching` | `routing: strict` | [routes at their own paths](routing.md#strict-routing) |
| `route_limits` | any route sets `body_limit`, `timeout` or `multipart` | [route limits](routing.md#route-limits) |
| `error_profile` | `errors: { key: … }` | [the error profile](routing.md#error-profile) |
| `sse_bridge` | any route declares `sse(...)` | [server-sent events](routing.md#server-sent-events) |
| `internal_posture` | any route is `internal(...)` | [internal routes](service-calls.md#internal-routes) |
| `api_key_posture` | any route is `api_key(...)` | [partner-key routes](partner-keys.md) |
| `scoped_posture` | any route is `scoped(...)` | [scoped custom routes](scoped-permissions.md#custom-routes) |
| `typed_routes` | never demanded | [typed routes and OpenAPI](openapi.md) |
| `partner_keys` | never demanded | [partner keys](partner-keys.md) and their management API |

## Features added in R3

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `namespace_claims` | never demanded | NATS subjects a tenant is granted beyond its own ([policies](policies.md)) |
| `nats_consumer_config` | a subscription declares a consumer, `ack` other than `always` or a timeout; `consumers: scoped` | durables configured and renamed by the deploy |
| `consumer_reconciler` | never demanded | every replica runs the loops of every durable |
| `delivery_control` | the guest enables `cufflink-fn/delivery-control` | a handler's answer retries, delays or dead-letters its message |
| `nats_message_meta` | never demanded | a delivery carries its subject, stream, consumer, sequences, attempt and headers |
| `streams` | the manifest declares `streams` | streams created and extended by the deploy, never shrunk |
| `nats_publish_v2` | the guest enables `cufflink-fn/nats-publish-v2` | acknowledged, deduplicated publishes with headers |
| `schedules` | the manifest declares `schedules` | schedules that fire once across replicas and catch up |
| `jobs_v2` | a job declares `retry_on` or `backoff` | leased, fenced, reclaimed jobs whose handler decides its retry |
| `http_v2` | the guest enables `cufflink-fn/http-v2` | bytes, multipart and repeated query keys over HTTP |
| `storage_v2` | the guest enables `cufflink-fn/storage-v2` | uploads with metadata and `head` |
| `util_v2` | the guest enables `cufflink-fn/util-v2` | `sleep_ms` within the budget and a millisecond clock |
| `schema_adopted` | the manifest names a schema it does not own (`schema: adopted`, `schema_name`) or a table the platform does not manage | [schemas and tables a service adopts](schema-ownership.md) |
| `sql_migrations` | the manifest declares `migrations` | [SQL migrations](schema-ownership.md) under a declared history |
| `schema_guard` | a deploy passes `--accept-drift` or `--purge` | [the schema guard](schema-ownership.md) and its tenant policy |
| `column_types_v2` | a table declares checks, search, a v2 index or a v2 column type | the column types and indexes of R3 |
| `keyset_lists` | a table's lists are not offset-paginated | keyset pagination of lists |
| `async_deploy` | a deploy passes `--plan` | deploys that run to their end, `?async=true` answered 202 and followed, and plans |
| `outbox` | never demanded | [the transactional outbox](outbox.md) and its tenant policy |
| `audit_redaction` | a table or route declares `audit_redact`, or a table is `sensitive` | audit records without the redacted fields |
| `db_roles` | never demanded | [a database role per service](db-roles-and-secrets.md) and its tenant policy |
| `secret_encryption` | never demanded | [stored secrets sealed](db-roles-and-secrets.md#stored-secrets) under a key per tenant |

## Features added in v0.29.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `ext_call` | the manifest declares `extensions`, or the guest enables `cufflink-fn/ext-call` | calls to the extensions the tenant registers ([host functions](building-on-cufflink.md#ext--extensions)) |
| `native_services` | the manifest is `mode: native` | deploying and rolling back native services, which provide extensions to the tenant ([deployment](deployment.md#native-services)) |

## Features added in v0.30.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `private_tables` | the manifest declares `private_tables` | tables the platform checks against the database and does not serve ([private tables](schema-ownership.md#private-tables)) |
| `inactive_deploy` | a deploy passes `--inactive` | a deploy that starts nothing: a new service is created inactive, an active one is refused ([deploying a service inactive](deployment.md#deploying-a-service-inactive)) |
| `config_apply` | `cufflink config apply`; never demanded by a deploy, whose config step falls back to a request for each key | a service's config applied as one set in one transaction, with `prune` and `dry_run` ([service config as code](deployment.md#service-config-as-code)) |

## Features added in v0.31.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `column_permissions` | any column declares `#[restricted(...)]` | columns read and written through the data routes only with a grant ([column permissions](column-permissions.md)) |

## Features added in v0.35.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `route_concurrency` | any route sets `max_concurrent` | invocations of a route in flight at once, per replica ([route limits](routing.md#route-limits)) |
| `guest_memory_budget` | never demanded | a process-wide budget for guest memory and the host memory made for guests, with admission that waits or answers 503 and `Retry-After` rather than exceeding it ([setup](setup.md#wasm-runtime-limits-platformsrcwasm_runtimemodrs)) |

This release adds the guest memory budget: a process-wide ledger of the
linear memory, tables and thread stacks of the guests in flight, and of the
memory the host makes for them, with
admission that waits, or answers `503` and `Retry-After`, rather than
exceed it ([setup](setup.md#wasm-runtime-limits-platformsrcwasm_runtimemodrs)).
`WASM_MEMORY_BUDGET_MODE` is `warn` by default: nothing waits or is refused
for the budget yet, and
`cufflink_wasm_admission_refused_total{mode="warn"}` shows what would have
been. A later release makes `enforce` the default. Under `enforce`:

- a service is limited to 32 invocations in flight per replica
  (`WASM_MAX_CONCURRENT_PER_SERVICE`). Background work may hold half of
  them, so with the default a subscription runs at most 16 messages at once
  per process, whatever its `consumer.concurrency`; raise the limit on a
  worker-only process to suit it;
- a message of an `ack: always` subscription denied memory mid-run is run
  again rather than acked, so it may run twice;
- a route denied memory mid-run is answered `503`, saying the request may
  have been partly applied;
- a write with an after-hook runs in a transaction, and is answered `503`
  with nothing committed when the hook's request text cannot be held, or
  `413` when the text alone passes the service share. A `503` after a
  before-hook ran says so, since a retry runs that hook again;
- in-process after-hooks are at-most-once: one that cannot start within
  `WASM_COMMITTED_WAIT_SECS` (300), or is denied memory mid-run, is logged
  and dropped, and not retried. Route work that must happen to a worker;
- a request or message whose guest has returned is delivered: it takes
  room up to `WASM_MEMORY_DELIVERY_OVERRUN_MB` past the budget, in turn, and
  is never refused for what else is running. Only an answer whose text,
  tree and render alone pass the smaller of the overrun and the service
  share is refused, as too large: its effects stand and a route answers
  `500`. By default that is 128 MiB up to an 853 MiB container and 15 % of
  the limit above it; raise `WASM_MEMORY_DELIVERY_OVERRUN_MB` to deliver
  larger answers. A subscription, schedule or
  job is still settled by the `__status` and `__delivery` of such an
  answer, and a job that succeeded fails terminally with its result
  unread, rather than running again. So a `failed` job can have done its
  work, and a client that resubmits on `failed` repeats it
  ([jobs](wasm-workers.md));
- the same holds for an answer past `WASM_MAX_RESPONSE_MB`, where under
  `off` and `warn` the call still fails as before: a subscription retries
  and dead-letters, and a job fails as a handler error;
- a request arriving with the budget full is answered `503` at once when
  its body cannot be held, without the `WASM_ADMISSION_WAIT_MS` wait. Rooms
  up to the overrun do not count towards that, so answers being delivered
  do not refuse it;
- the most memory guests can reach is the budget, the overrun and one
  response ([sizing](deployment.md#guest-memory-budget));

Memory the host makes for guests is charged before it is made: request
and response bodies, and the results of host calls (database rows,
objects, HTTP responses, Redis values, images). Under `enforce`, each
host-call result is capped at `WASM_MAX_HOST_RESPONSE_MB` (64); under
`warn`, a result past it is counted in `cufflink_wasm_host_cap_total` and
answered as before. Under `enforce`:

- a `db_query` result past the cap fails the call with `-1`, and a
  `db_v2` call answers the new `DbErrorKind::TooLarge` (`too_large`). The
  statement is stopped, and a transaction it ran in is rolled back
  (`cufflink_db_tx_abandoned_total{reason="unread"}`);
- `redis_get` and `redis_mget` measure the values first (`STRLEN` in one
  `MULTI`), refuse a read whose values together pass the cap, reserve
  them, and then read them (`EXISTS` and `GETRANGE` in a second `MULTI`).
  A value that keeps growing between the two, over three reads, answers
  the call `-1`, as an error the guest may retry. `redis_mget` takes at most `HOST_FANOUT_MAX_ITEMS`
  (128) keys. The Redis user needs `MULTI`, `EXEC`, `STRLEN`, `EXISTS` and
  `GETRANGE`; an ACL that allows only `GET` and `MGET` refuses these
  reads. Redis 7 or later is required for them to answer exactly as `GET`
  does when a key expires during the read; on Redis 6 the platform logs a
  warning at startup and such a key may read as `""` rather than nil.
  Under `warn` and `off`, the reads stay plain `GET` and `MGET`;
- `service_call` reads a callee's response only up to what its envelope
  can carry under the cap, about three quarters of it, so a larger one
  fails the call with a transport error.

The budget is shared fairly between services, not tenants: each service
may hold at most `WASM_MEMORY_SERVICE_SHARE_PERCENT` (50) of it, so a
tenant with two busy services can hold all of it.

In every mode, `image_transform_multi` encodes and uploads its targets one
at a time, so a failure part way leaves the earlier targets uploaded.

These process changes apply in every mode, `off` included:

- the runtime's idle blocking threads exit after 2 s, and at most
  `WASM_MAX_CONCURRENT × 5 + 64` exist at once;
- on glibc, allocations of 1 MiB or more are returned to the kernel when
  freed (`mallopt(M_MMAP_THRESHOLD)`), unless the mode is `off` or
  `MALLOC_MMAP_THRESHOLD_` or `GLIBC_TUNABLES` sets it;
- a malformed budget variable (any of those
  [setup](setup.md#wasm-runtime-limits-platformsrcwasm_runtimemodrs) lists
  for the budget, `WASM_THREAD_STACK_KB` included) stops the process at
  startup rather than falling back to a default.

These response changes also apply in every mode, `off` included:

- a `__content_type` or `__stream.content_type` past 8 KiB is an invalid
  answer, as any other header value past 8 KiB already was;
- a `__stream` bucket or key past 1 KiB, the most S3 and GCS allow, is an
  invalid answer;
- an error about a header, an HTTP method or a multipart part quotes at most
  the first 64 characters of the name;
- `cufflink_guest_header_dropped_total` labels a header dropped by prefix
  with that prefix (`proxy-`, `access-control-`), not its full name, and the
  warn log's `header` field does the same. A dashboard or alert keyed on a
  full name needs updating;
- a `__delivery` terminal reason past 64 KiB is cut to its first 64 KiB;
- a stored object's content type past 8 KiB is not served, and the object
  goes out as `application/octet-stream`.

Migration `V7__capacity_deferrals.sql` adds a column to `wasm_jobs`.

`cufflink services list --features` prints what each deployed service
requires.

## Features added in v0.36.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `response_raw_json` | a handler answers with `Response::json_text` (`response-raw-json`) | a v2 response body of pre-rendered JSON, `__body_raw`, sent byte for byte ([responses](routing.md#pre-rendered-json-cufflink-fn-feature-response-raw-json)) |
| `tenant_buckets` | never demanded | buckets a platform admin registers to one tenant, with their key prefixes, canned ACLs, credential and exact keys ([tenant buckets](tenant-isolation.md#tenant-buckets)) |
| `storage_acl` | the guest enables `cufflink-fn/storage-acl` | a canned ACL (`private`, `public-read`) on `storage::upload_with`, admitted per tenant bucket ([storage](wasm-guide.md#storage-module)) |

This release adds tenant buckets: a platform admin registers a bucket to
one tenant (`PUT /api/tenants/{slug}/buckets/{bucket}`,
`cufflink tenants buckets set`), with the key prefixes and canned ACLs its
guests may use and, optionally, a credential that reaches it at the
platform's `S3_ENDPOINT`. The design is
[`design-notes/storage-tenant-buckets.md`](design-notes/storage-tenant-buckets.md).

- Every bucket name a guest gives is checked against the bucket naming
  rules (3 to 63 lowercase letters, digits, `.`, `-` or `_`, beginning and
  ending with a letter or digit, no `..`) on every call, in every mode, and
  any other name is refused (`invalid_bucket`).
- Every guest storage call on a registered bucket, in every
  `storage_scope` mode:
  - a bucket registered to another tenant is refused
    (`foreign_tenant_bucket`), whatever the guest's own `storage_scope`
    lists. That covers downloads, `download_many`, presigned URLs,
    deletes, uploads, `head`, image transforms and `Response::s3_object`;
  - in the tenant's own bucket, a key must be exact (`key_not_exact`)
    and within the bucket's prefixes when it has any
    (`key_outside_prefix`), and `storage_scope` is not consulted;
  - a key prefix holds keys on a segment boundary;
  - the call is signed with the bucket's credential, or the platform's
    when it has none.
- Deleting a registration, or its tenant, retires the bucket: it stays
  claimed and refused to every guest (`bucket_retired`) until
  `POST /api/buckets/{bucket}/release` (`cufflink tenants buckets release`)
  frees it, at least two minutes after the retirement. A registered bucket
  cannot be listed in another tenant group's `allowed_buckets` (409).
- A replica that has not loaded the tenant buckets for two minutes, its
  reloads failing, refuses every guest storage call (`not_configured`)
  until a reload succeeds.
- In a registered bucket a key is stored exactly as given: spaces,
  non-ASCII letters, `%`, `#`, `?` and `+` included. A key that begins or
  ends with `/`, has an empty, `.` or `..` segment, has a control
  character or passes 1024 bytes is refused. Other buckets keep the
  encoding of earlier releases, which stores a non-ASCII byte or one of
  `% # ? * [ ] ~ " < > |` percent-encoded in the object's name, so no
  object already stored moves.
- `cufflink-fn/storage-acl` adds `UploadOptions::acl(CannedAcl)`. An
  upload that names an ACL is admitted only to a registered bucket of the
  guest's tenant that lists it (`acl_not_admitted` otherwise). On `s3` the
  ACL is sent as a signed `x-amz-acl` header; the `gcs`, `memory` and
  `local` backends refuse such an upload (`backend`) rather than store it
  without the ACL.
- A credential's secret is sealed like every stored secret
  (`tenant_buckets.secret_access_key`, covered by
  `cufflink admin secrets reseal` and `verify`). It is never answered,
  audited or logged. A secret that cannot be opened leaves its bucket's
  calls refused (`not_configured`) and the rest of the catalog loaded, as
  does a row that cannot be read.
- The SDK's `InMemoryStorage` stores the ACL on `StoredObject`, refuses an
  ACL that `admit_acl` has not admitted, and records every call in
  `calls()`.
- `cufflink_host_storage_acl_total{acl, result}` counts uploads that name
  an ACL.

Migration `V8__tenant_buckets.sql` adds the `tenant_buckets` table.

## Features added in v0.37.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `guest_statement_timeout` | the guest enables `cufflink-fn/guest-statement-timeout` | a transaction's own `statement_timeout`, bounded by the invocation's remaining budget ([db_v2](db-v2.md#a-statement-timeout-of-the-guests-own)) |
| `sql_parse` | the guest enables `cufflink-fn/sql-parse` | PostgreSQL's parse tree of a statement, from parser processes beside the platform; advertised while one answers ([design](design-notes/sql-parse.md)) |

## Features added in v0.38.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `web_releases` | `cufflink deploy` of a web app, from a CLI of v0.38.0; never demanded by a manifest | a web app reserved, uploaded by content and released in one deploy that names its bundle, rollbacks that carry the bundle, and releases skipped by content ([web releases](deployment.md#web-releases)) |
| `wait_release` | never demanded: a guest asks for it in the raw `http_fetch_v2` or `service_call` request, `"wait": "release"`, which no `cufflink-fn` function sends yet | a guest that gives back its execution slots while its call is outstanding, and takes them back before it continues ([wait pools](scaling.md#wait-pools)) |

## Features added in v0.39.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `public_docs` | the manifest's `openapi` block declares `docs` | named, unauthenticated API documents, each a tagged subset of the service's spec, served with an embedded Swagger UI under a mount the service chooses ([public documents](openapi.md#public-documents)) |

## Features added in v0.40.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `web_bundle_parts` | `cufflink deploy` of a web app whose bundle is above 32 MiB, from a CLI of v0.40.0; never demanded by a manifest | a web bundle uploaded as parts of at most 16 MiB, each its own request, and assembled by the platform, which stores it only when its bytes are its hash ([design](design-notes/web-bundle-parts.md)) |

## Features added in v0.41.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `db_role_declarations` | a `Cufflink.toml` declares `[environments.<env>.db_role]`; never demanded by a manifest | a deploy that carries the service's own database role and its password, and binds it under the deploy lock once the tenant's `declared_roles` admits it and the role passes the declaration checks ([declaring a role](db-roles-and-secrets.md#declaring-a-role-with-the-service), [design](design-notes/declared-db-role-bindings.md)) |

## Features added in v0.42.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `wide_events` | the guest enables `cufflink-fn/wide-events` | fields a guest adds to its run's event and to its log lines, `idle()`, and the run's propagation headers for the outbox rows it enqueues ([wide events](wasm-guide.md#wide-events)) |

Workers are upgraded with the platform, before any module that uses
`wide-events` is deployed: a worker links the host functions of its own
release, and the deploy check reads only the platform's features.

## Features added in v0.44.0

| Feature | Needed when | Provides |
|---------|-------------|----------|
| `storage_handoff` | the manifest names `storage.handoff_from` | under `storage_scope` `strict`, each named service of the tenant may upload, and only upload, under the receiver's `tenants/<tenant>/<receiver>/handoff/<sender>/` ([hand-off](wasm-guide.md#handing-a-file-to-another-service), [design](design-notes/storage-handoff.md)) |

## Changes in v0.33.0

No new module-declared feature. Spec and client changes:

- Generated clients take `ClientOptions` (`fetch`, `headers`) after the base
  URL and throw `CufflinkError` with the status and parsed body for a non-2xx
  response; a plain headers record is still accepted. A typed client answers
  `undefined` for an empty JSON body ([generating a client](openapi.md#generating-a-client)).
- A table's row schema requires every column it is answered, a nullable one
  as `null`; the create body no longer requires the owner column; a PUT body
  has its own `…Update` schema with nothing required; a JSONB column is any
  JSON value rather than an object. Regenerated clients change type shape
  accordingly.
- A table scoped by grants documents `scope=own|all` on its list and get
  routes, and a column named like a list parameter is no longer offered as a
  filter twice.
- The telemetry crate is on the opentelemetry 0.32 family and token signing
  uses jsonwebtoken 10 on the aws-lc-rs backend.

## Changes in v0.32.0

No new module-declared feature. Platform behaviour:

- `GET /api/tenants/{tenant}/users/{user}/permissions` answers only the user
  themself, a caller with deploy authority, or a service account; any other
  tenant-realm token is refused.
- `RATE_LIMIT_EXEMPT_IPS` lists addresses or CIDR ranges the per-IP rate
  limiter never counts, and `RATE_LIMIT_EXEMPT_PRIVATE_PEERS=false` stops
  exempting private-address callers ([rate limiting](guides.md#rate-limiting)).

## CLI, SDK and platform together

| CLI | Platform | Guest uses a module-declared feature | Outcome |
|-----|----------|--------------------------------------|---------|
| new | new | yes | deploys |
| new | older | yes | the CLI refuses before uploading, naming the feature |
| older | new | yes | the platform reads the module itself and accepts it |
| older | older | `db-v2`, `cache`, `service-call` | the older platform refuses the module's unknown imports |
| older | older | `response-v2` only | not detectable: `response-v2` needs a CLI and platform of this release or newer |
| any | any | none | as before |

A CLI of this release is the minimum for `cufflink deploy --plan`, for
following an asynchronous deploy, and for the check that the project's
`migrations/` match what the manifest declares; an older CLI deploys
synchronously and without those checks.

A v0.30.0 CLI is the minimum for `cufflink deploy --inactive`, `cufflink
config apply`, `cufflink build --bundle`, `cufflink deploy --bundle` and
`cufflink rollback --commit` and `--service`. Against a platform older than
v0.30.0 it refuses `--inactive` and `config apply` (the platform lacks the
feature), runs a deploy's config step as a request for each key, deploys a
bundle as it deploys sources, and rolls back by commit, though the version
that platform activates reports no commit. A deploy from a bundle
negotiates as `← bundle from cufflink v<cli> (needs …)`: a bundle says
which CLI built it, not which SDK.

A web app is released with its bundle from v0.38.0 on (`web_releases`):

| CLI | Platform | Outcome |
|-----|----------|---------|
| new | new | reserve, build, upload by content (skipped when the running version already records that bundle), release ([web releases](deployment.md#web-releases)). A failed build or upload releases nothing |
| new | older | refused before building, naming `web_releases`. An older platform would also refuse the release itself with a `422` for the unknown `web_artifact` |
| older | new | works as before, but safer: the deploy that registers the app before its build is accepted with a warning and skipped by its manifest alone, and its upload never replaces a recorded bundle, releasing new content as a new version. A failed build after a changed `package.json` version can still leave a version with no bundle. Upgrade the CLI with the platform |
| older | older | as before |

The web runner is independent of both: a runner of any release reads the
content keys as it reads the earlier ones, since they are opaque, and
switches on the events of releases and rollbacks alike.

A web app's bundle is deployed from v0.43.0 on, by the CLI alone:

| CLI | Platform | Outcome |
|-----|----------|---------|
| v0.43.0 or newer | any with `web_releases` (v0.38.0 or newer) | `deploy --bundle` releases a web bundle as a deploy from source releases its archive; `build --bundle` asks no platform anything |
| v0.43.0 or newer | without `web_releases` | refused before anything is sent beyond `/api/version` |
| older | any | a web bundle is not a bundle to it (`it is not a bundle (…)`) |

A web runner of any release unpacks a web bundle: its record is one more
file under `.cufflink/`, which `next start` never serves.

A web bundle above 32 MiB can go up in parts from v0.40.0 on (`web_bundle_parts`):

| CLI | Platform | Outcome |
|-----|----------|---------|
| new | new | the bundle in one request; from v0.40.5, a bundle above 32 MiB whose one request gets no answer then goes in parts of 8 MiB, four at a time, each under the CLI's 120 s request timeout, and is assembled (v0.40.0 to v0.40.4 send such a bundle in parts at once) |
| new | older | the bundle in one request, as before |
| older | new | the bundle in one request, as before: the single upload is unchanged |

While replicas of both releases run, a part or assembly that reaches an
older replica is answered `404` or `405`, the CLI says a platform upgrade
may be in progress, and nothing is released.

## Rolling a platform back

Roll back in this order: services first, then the platform, then the CLI.
A platform image may only be rolled back below the release that introduced
a feature after every service using that feature has been rolled back to a
version that does not: an older platform cannot read such a manifest, skips
it (`cufflink_registry_load_errors_total`) and the service answers 404. Check
with `cufflink services list --features` first.

A feature carried in a manifest key the older platform does not know is
different: the older platform drops the key and runs the service without
it. For `private_tables` that means the service keeps running, its private
tables are neither served nor checked, and nothing in the database is
changed. On the older platform such a service cannot be deployed (422,
naming the feature). **Do not `cufflink rollback` it there, and do not
re-upload its module there**: a platform before v0.30.0 does not check a
rollback's features, so the rollback runs and stores a version without
the list; and its `POST /api/services/{id}/wasm`, which a deploy whose
manifest is unchanged sends, re-reads the running manifest without the
key it does not know and stores the new version without the list too.
If either happened, redeploy the service once the platform is back on
v0.30.0. From v0.30.0 a rollback checks the target version's features as
a deploy does.

Rolling a platform back from v0.30.0 to v0.29, beside the paragraph above:

| What v0.30.0 added | Before rolling the platform back |
|--------------------|----------------------------------|
| Services that declare `private_tables` (`cufflink services list --features` names them) | Nothing must be done first. The v0.29 platform drops the key and runs the service without those tables: nothing is exposed and nothing is altered. They cannot be deployed there, and must not be rolled back with `cufflink rollback`, or have their module re-uploaded by a deploy whose manifest is unchanged, there (above) |
| A deploy while the platform's replicas are of two versions | **Deploy no service while replicas of v0.29 and v0.30.0 run side by side, in either direction, upgrading or rolling back.** A v0.29 replica ignores `inactive` and deploys the service active; it also answers a config apply with 405, which the CLI meets by sending a request for each key |
| Secrets given as `<name>_FILE` | Give each as a plain variable again first. v0.29 does not read the files, and would start without the secret or refuse to start ([secrets as files](deployment.md#secrets-as-files)) |
| `LOKI_LABEL_MODEL`, `CUFFLINK_CHILD_TELEMETRY`, `CUFFLINK_CHILD_OUTPUT_LEVEL` | Nothing: v0.29 does not read them. Its logs API asks Loki the `legacy` way, so behind a collector that no longer writes that shape `cufflink logs` returns nothing until the platform is back on v0.30.0 |
| Services that are inactive | Nothing to undo. But v0.29 starts an inactive service's loops on its next deploy, rollback or module upload, on the replica that took it, until that replica reloads its registry: do not deploy an inactive service to a rolled-back platform unless something else keeps its durables from being consumed twice |
| Config applied as a set (`cufflink config apply`, a deploy's config step) | Nothing: the rows are ordinary `service_configs` rows |
| The database | Nothing: v0.30.0 has no migration, so v0.29 logs no "missing migration" line for it |

Rolling a platform back from v0.31.0 to v0.30:

| What v0.31.0 added | Before rolling the platform back |
|--------------------|----------------------------------|
| Services that declare column permissions (`cufflink services list --features` names them, as `column_permissions`) | **Roll each back first, to a version without them.** The v0.30 platform drops the key it does not know and serves the service without it: every restricted column is answered to, and written by, every caller that reaches the row. Such a service cannot be deployed there (422, naming the feature) |
| The database | Nothing: v0.31.0 has no migration |

Rolling a platform back from v0.35.0 to an earlier release:

| What v0.35.0 added | Before rolling the platform back |
|--------------------|----------------------------------|
| Services that declare `max_concurrent` on a route (`cufflink services list --features` names them, as `route_concurrency`) | Nothing must be done first. The older platform drops the key it does not know and runs the route without its limit. Such a service cannot be deployed there (422, naming the feature) |
| The guest memory budget | Nothing: the older platform ignores the `WASM_MEMORY_*` variables and admits as before |
| The database | Nothing: `V7__capacity_deferrals` only adds a column the older binary ignores. A job put off for capacity keeps its later `next_attempt_at` and runs then |

Rolling a platform back from v0.36.0 to an earlier release:

| What v0.36.0 added | Before rolling the platform back |
|--------------------|----------------------------------|
| Services that enable `cufflink-fn/response-raw-json` (`cufflink services list --features` names them, as `response_raw_json`) | **Roll each back first, to a version without it.** The older platform does not read `__body_raw` and would answer those responses with an empty body. Such a service cannot be deployed there (422, naming the feature) |
| Services that enable `cufflink-fn/storage-acl` (`cufflink services list --features` names them, as `storage_acl`) | **Roll each back first, to a version without it.** The older platform cannot read an upload that names an ACL, and refuses it rather than store it without one. Such a service cannot be deployed there (422, naming the feature) |
| Tenant buckets | Set each tenant that has some to `storage_scope` `strict` with an allowlist that leaves them out, unless its guests may reach them with the platform's credentials and today's rules. The older platform does not read `tenant_buckets`: their calls fall back to `storage_scope` and the platform's credentials, and under `legacy` with no allowlist they are admitted |
| Exact keys | Nothing to undo, but objects stored under a key the older encoding changes (non-ASCII, `% # ? * [ ] ~ " < > \|`) cannot be read there until the platform is back |
| Sealed secrets | Run `cufflink admin secrets reseal` and `verify` from this release: the older binary does not know `tenant_buckets` and skips its secrets |
| Database roles of services the platform does not enqueue for (no served table and no `publishes`), provisioned or bound by this release | A tenant under `db_roles: enforce` goes to `warn` first. The older platform expects every bound role to hold `USAGE` on `_cufflink` and the outbox function, which this release no longer grants such a role, and writes those services' route audit records in their own sessions. Once it runs, apply the statements its `cufflink services db-role verify` prints for each such role, then set `enforce` again, which it refuses while a role is not verified |
| The database | Nothing: `V8__tenant_buckets` only adds a table the older binary does not read. Retired claims stay in it, and the older platform does not refuse them either |

Rolling a platform back from v0.37.0 to an earlier release:

| What v0.37.0 added | Before rolling the platform back |
|--------------------|----------------------------------|
| Services that enable `cufflink-fn/sql-parse` (`cufflink services list --features` names them, as `sql_parse`) | **Roll each back first, to a version without it.** The older platform has no `sql_parse` host function, so it cannot instantiate such a module. Such a service cannot be deployed there (422, naming the feature) |
| Services that enable `cufflink-fn/guest-statement-timeout` (`cufflink services list --features` names them, as `guest_statement_timeout`) | **Roll each back first, to a version without it.** The older platform does not know the `statement_timeout` operation of `db_call` and answers it as a malformed request, so such a service's transactions that set one fail. Such a service cannot be deployed there (422, naming the feature) |
| The parser processes | Nothing: the older images do not ship `cufflink-sql-parser`, and the older binaries ignore the `SQL_PARSER_BIN` and `SQL_PARSE_*` variables |
| The database | Nothing: v0.37.0 has no migration |

Rolling a platform back from v0.37.1 to v0.37.0:

| What v0.37.1 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Database roles verified on `USAGE` of their service's schema alone, because the platform runs no DDL there as them | A tenant under `db_roles: enforce` goes to `warn` first. The older platform requires every bound role to hold `CREATE` on its service's schema as well. Once it runs, apply the `GRANT USAGE, CREATE ON SCHEMA` its `cufflink services db-role verify` prints for each such role, then set `enforce` again, which it refuses while a role is not verified |
| The database | Nothing: v0.37.1 has no migration |

Rolling a platform back from v0.38.0 to v0.37.1:

| What v0.38.0 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Services whose `http_fetch_v2` or `service_call` requests say `"wait": "release"` (`wait_release`) | **Roll each back first, to a version that does not send the field.** v0.37.1 refuses such a request as malformed, so the call fails, on every v0.37.1 replica while replicas of both releases run. Nothing names these services: the field is in the call, not the manifest, so `cufflink services list --features` does not list it and no deploy refuses it, and `cufflink_wasm_wait_release_total` carries no service label. Find them in their source |
| The wait-release settings (`WASM_WAIT_RELEASE`, `WASM_WAIT_RELEASE_AFTER_MS`, `WASM_MAX_PARKED`, `WASM_MAX_PARKED_PER_SERVICE`) | Nothing: v0.37.1 ignores them, holds every call's slots, and sizes its blocking pool `WASM_MAX_CONCURRENT × 5 + 64` threads and its nested pool `WASM_MAX_CONCURRENT × 4` permits again |
| Web releases (`web_releases`) | Pin the CLI to v0.37.1 for web deploys: a CLI of v0.38.0 refuses to deploy a web app there. While replicas of both releases run, a release that reaches a v0.37.1 replica is refused with a `422` naming `web_artifact`, and nothing is released |
| Web bundles recorded by content (`web/{service_id}/{sha256}.tar.gz`) | Nothing to undo. v0.37.1 reads the recorded keys as they are, and runners of either release serve them. Its own deploys store under `web/{service_id}/v{version}.tar.gz` again |
| Web rollbacks that carry the bundle | **Do not `cufflink rollback` a web app on v0.37.1.** Its rollback creates a version with no bundle and tells no runner. Deploy the earlier commit instead |
| Uploads no version records (`web_uploads`) | Nothing. v0.37.1 neither reads nor removes them, so they stay in storage until the platform is back and `WEB_UPLOAD_RETENTION_SECS` has passed. Deleting a web app or its tenant on v0.37.1 removes their rows, through the table's foreign key, but not their objects: delete web apps only once the platform is back, or remove what is left under `web/{service_id}/` from object storage |
| Web runners that drain and converge (`WEB_DRAIN_GRACE_SECS`, `WEB_RECONCILE_SECS`) | Nothing: these are runner settings, and runners of v0.38.0 run against v0.37.1 unchanged. A runner rolled back to v0.37.1 ignores both: it stops a replaced process at once and switches an app only on a deploy event (a tenant-scoped one still checks its key every `WEB_POLL_SECS`) |
| Delegated end users in service identities (`act`, `SERVICE_IDENTITY_REPLAY_MAX`) | Nothing: nothing in this release mints one, so no such identity exists. v0.37.1 does not read the claim and ignores the setting |
| The database | Nothing: `V9__web_uploads` only adds a table v0.37.1 does not read |

Rolling a platform back from v0.38.1 to v0.38.0:

| What v0.38.1 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Uploads above 32 MiB sent in parts | Nothing to undo: an object uploaded in parts reads back as any other. v0.38.0 sends every upload as one request again, so a large one, such as a web bundle, needs the bandwidth to finish within 30 s once more. An upload in flight when its platform stops is aborted if the platform can still reach the store; otherwise its parts stay until the bucket's lifecycle rule for incomplete multipart uploads removes them |
| `OBJECT_STORE_REQUEST_TIMEOUT_SECS` | Nothing: the platform, worker and web runner of v0.38.0 ignore it and bound every request at 30 s, a web runner's bundle download included |
| `cufflink deploy --skip-script` | Nothing: the flag is the CLI's alone, and a CLI of v0.38.1 deploys to v0.38.0 as a v0.38.0 CLI does |
| The database | Nothing: v0.38.1 has no migration |

Rolling a platform back from v0.39.0 to v0.38.1 (from v0.38.2-rc.1, only
the hand-back row applies):

| What v0.39.0 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Adopted tables checked after the deploy's own migrations | Nothing to undo: a version deployed this way keeps running, and its adopted tables already hold what its migrations made. v0.38.1 checks every adoption before the migrations again, so a deploy whose pending migration makes a column or table it adopts is refused there (422): ship the migration in one deploy and the declaration that adopts what it makes in the next. v0.38.1 also brings back what this release stopped: a deploy whose pending migrations drop, rename or retype a declared column, or drop a declared table, is activated again over a schema its version cannot serve |
| Snapshots of adopted columns read after the migrations | Nothing to undo; v0.38.1 reads the snapshot before pending migrations again, so casts and defaults can be stale until a deploy with no pending migrations |
| The hand-back of a consumer loop | Nothing to undo. v0.38.1 brings the old hand-back back: a consumer whose concurrency is at least its `max_deliver` can have a message's deliveries spent by one stop or restart, with no dead letter |
| The plan's `deferred` adoption | Nothing: v0.38.1 never defers, and a CLI of v0.39.0 reads the key only when it is there |
| Public documents (`public_docs`) | Nothing to undo, but every document goes: a version that declares them keeps running and serving its API, while v0.38.1 answers `404` under each mount. A manifest built with this SDK that declares `docs` requires `public_docs`, so v0.38.1's feature check refuses its deploy. Deploy without them until the platform is on v0.39.0 again |
| The database | Nothing: v0.39.0 has no migration |

Rolling a platform back from v0.40.0 to v0.39.0:

| What v0.40.0 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Web bundles uploaded in parts (`web_bundle_parts`) | Nothing to undo: a bundle assembled from its parts is stored at its content key and released as any other. v0.39.0 does not offer `web_bundle_parts`, so a CLI of v0.40.0 sends each bundle in one request again, which needs the bandwidth to finish within the CLI's 120 s once more. A deploy in flight when the platform rolls back fails with a `404` or `405` on a part or its assembly and releases nothing; run it again |
| Parts in storage | Nothing: parts never assembled stay under `web/{service_id}/parts/` until the service is deleted, since v0.39.0's sweep does not know them; they are never served |
| `ObjectStorage::upload_stream` | Nothing: only assembly calls it |
| The database | Nothing to undo: `V10__web_upload_parts` adds a table v0.39.0 never reads |

Rolling a platform back from v0.41.0 to v0.40.6:

| What v0.41.0 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| `declared_roles` | Remove it from every tenant's `db_roles` config first: a replica older than v0.41.0 reads a config holding it as the default config, losing `readers` and `login_pool_max` |
| Declared bindings (`db_role_declarations`) | Nothing to undo: v0.40.6 reads a declared binding as an administrator's and keeps serving with its stored password. v0.40.6 does not offer `db_role_declarations`, so a CLI of v0.41.0 refuses a declaration before building and sends nothing; change a role or its password with `db-role set` until the platform is on v0.41.0 again |
| The first-version gate | Nothing: v0.40.6 activates a first version with no verified role again, which answers `503` until one is bound |
| The database | Nothing to undo: `V11__declared_db_roles` adds a column v0.40.6 never reads and a unique index on `service_db_roles.role_name`, under which a `db-role set` of a role another service already holds is answered with an error, its write refused by the index, instead of binding the role twice |

Rolling a platform back from v0.41.1 to v0.41.0:

| What v0.41.1 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Stream claims by prefix | Replace each prefix with the names of the streams it admits first (`cufflink tenants nats-claims show <slug>` lists the claims, and the tenant's manifests their streams): v0.41.0 reads `CATALOG_*` as a stream named so, which admits nothing, so a subscriber held through it is refused at its next deploy, and v0.41.0 does not hold other tenants' claims clear of the stem |
| The deploy's read of declared streams | Nothing: v0.41.0 checks a deploy against the tenant's claims alone again, as v0.41.1 does for a tenant that holds no prefix |
| `nats-claims set --stream` | Nothing: only its help changed, and a CLI of v0.41.1 sends a claim to v0.41.0 as a CLI of v0.41.0 does, a prefix being refused there as an invalid stream name |
| The database | Nothing: v0.41.1 has no migration |

Rolling a platform back from v0.41.2 to v0.41.1:

| What v0.41.2 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Tasks that run as long as their binary | Nothing to undo. v0.41.1 runs them under spans of the target `cufflink_shutdown` again: a `RUST_LOG` directive naming `cufflink::untraced` matches nothing there, so name `cufflink_shutdown` to filter them, and their lines carry trace ids again that a trace backend may never be able to open |
| Traces of the work those tasks do | Nothing: v0.41.1 exports no `reload`, `reconcile`, `deploy_ready`, `deploy_event`, `undeploy_event` or `sse_close` span, and an `sse_event` that continues the publisher's trace instead of linking to it |
| Web and extension runners | Nothing: each runner exports its own traces, so any mix of runner and platform releases runs |
| The database | Nothing: v0.41.2 has no migration |

Rolling a platform back from v0.41.3 to v0.41.2:

| What v0.41.3 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| `WEB_EVENTS` | Nothing for the platform: the web runner reads it, and a runner of v0.41.3 converges against a platform of v0.41.2 as against its own. Before rolling a web runner back to v0.41.2, unset `WEB_EVENTS=off` and give it a route to NATS: v0.41.2 ignores the variable and retries a NATS connection until it reaches one |
| `WASM_WAIT_RELEASE` | Nothing: v0.41.2 reads the same values |
| The database | Nothing: v0.41.3 has no migration |

Rolling a platform back from v0.42.0 to v0.41.3:

| What v0.42.0 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Services that enable `cufflink-fn/wide-events` (`cufflink services list --features` names them, as `wide_events`) | **Roll each back first, to a version without it.** v0.41.3 has none of the host functions such a module imports, so it cannot instantiate it. Such a service cannot be deployed there (422, naming the feature) |
| Run records and the removed lines | Nothing to undo: v0.41.3 writes no run records and logs the five removed lines, and tower-http's `response failed` line under `/svc`, again. Keep the queries and alerts of both kinds while replicas of both releases run |
| `RUST_LOG` directives naming `cufflink::guest` | Name `cufflink_platform::wasm_runtime::host::log` beside it: v0.41.3 logs a guest's lines under that target again |
| `CUFFLINK_REQUEST_ID_INBOUND` | Nothing: v0.41.3 ignores it and keeps any incoming `X-Request-Id` |
| Messages and outbox rows that carry `X-Request-Id` | Nothing: v0.41.3 ignores the header, and its relay publishes a stored row's headers as they are |
| Manifests that name `observability.claims` | Nothing must be done first: v0.41.3 drops the key it does not know and records no claims. Redeploy such a service once the platform is back, if it was deployed or had its module re-uploaded on v0.41.3, which stores the version without the key |
| The database | Nothing: v0.42.0 has no migration |

Rolling a platform back from v0.43.0 to v0.42.0 needs nothing undone:
v0.43.0 changes only the CLI, and neither its platform nor its web runner
has a migration. A web bundle built by a v0.43.0 CLI is deployed only by a
CLI of v0.43.0 or newer ([CLI, SDK and platform
together](#cli-sdk-and-platform-together)).

Rolling a platform back from v0.43.1 to v0.43.0 needs nothing undone:
neither the platform nor the web runner has a migration, and the guest is
answered as before. Back on v0.43.0, `cufflink_host_storage_v2_total` counts
only `upload` and `head` again, so an alert on a failed download, delete or
presign goes quiet; no call logs a `cufflink::storage` warn line, a failed
upload or head logs nothing and the others log `[wasm] s3_*` `ERROR` lines;
the platform and the worker again let glibc open up to eight arenas per
core, unless `MALLOC_ARENA_MAX` or `glibc.malloc.arena_max` caps them; and
the mmap threshold check again counts any `GLIBC_TUNABLES` holding the
tunable's name.

Rolling a platform back from v0.44.2 to v0.44.1 needs nothing undone: the
two are the same platform, in images whose packages differ.

Rolling a platform back from v0.44.1 to v0.44.0 needs nothing undone: the
two are the same platform.

Rolling a platform back from v0.44.0 to v0.43.1:

| What v0.44.0 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Manifests that name `storage.handoff_from` (`cufflink services list --features` names them, as `storage_handoff`) | Nothing must be done first, but every hand-off stops: v0.43.1 drops the key it does not know, and refuses each sender's upload under the receiver's prefix (`key_outside_prefix`). Such a service cannot be deployed there (422, naming the feature). Redeploy it once the platform is back, if it was deployed or had its module re-uploaded on v0.43.1, which stores the version without the key |
| The database | Nothing: v0.44.0 has no migration |

Rolling a platform back from v0.40.6 to v0.40.5 needs nothing undone: a
bundle the single upload streamed into storage reads back as any other,
and v0.40.5 receives that upload whole again before it writes it, holding
up to about twice the bundle in memory.

Rolling a platform back from v0.40.5 to v0.40.4 needs nothing undone:
v0.40.5 changes only the CLI, and a v0.40.5 CLI deploys to a v0.40.4
platform as to its own. A CLI rolled back to 0.31.4 sends a bundle above
32 MiB to a platform with `web_bundle_parts` in parts at once again.

Rolling a platform back from v0.40.4 to v0.40.3:

| What v0.40.4 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| `Content-Length: 0` on a copy | Nothing to undo: a bundle copied this way reads back as any other. A strict S3-compatible store refuses v0.40.3's copies again, so every copied assembly on it fails; roll back to v0.40.2 instead, which streams |
| A copy sent once, and `OBJECT_STORE_COPY_TIMEOUT_SECS` | Nothing: v0.40.3 ignores the setting and cuts a copy at the stall timeout again |
| The store's status and code in a failed assembly's answer, and `cause` in its log line | Nothing: v0.40.3 answers with the outermost message and the storage key, and logs no `cause` |
| The database | Nothing: v0.40.4 has no migration |

Rolling a platform back from v0.40.3 to v0.40.2:

| What v0.40.3 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| A part of a multipart upload sent again | Nothing to undo: an object uploaded this way reads back as any other. v0.40.2 sends each part once, bounded by the request timeout alone, so a part whose answer stalls holds its upload up to that timeout again |
| `OBJECT_STORE_COMPLETION_TIMEOUT_SECS` | Nothing: v0.40.2 ignores it, and a multipart upload's completion is bounded by the request timeout alone again |
| `write_wait_ms` and `complete_ms` in the assembly's log lines | Nothing: v0.40.2 logs neither, so a query on them finds none |
| `part` and `complete` as a stalled request | Nothing: v0.40.2 logs neither |
| Web bundles assembled by copying their parts inside the store | Nothing to undo: a bundle copied or composed is stored at its content key and reads back as any other. v0.40.2 streams the parts' bytes into the bundle again. An intermediate object a GCS compose could not remove stays under the service's prefix until the service is deleted; it is never served |
| `parts_in_flight`, `part_store_max_ms` and `part_store_ms` in the assembly's log lines, `copy` and `compose` as a stalled request | Nothing: v0.40.2 logs none of them |
| `ObjectStorage::assemble` | Nothing: only assembly calls it |
| The database | Nothing: v0.40.3 has no migration |

Rolling a platform back from v0.40.2 to v0.40.1:

| What v0.40.2 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| `OBJECT_STORE_STALL_TIMEOUT_SECS` and `OBJECT_STORE_STALL_ATTEMPTS` | Nothing: v0.40.1 ignores them. Its storage requests are again bounded by the request timeout alone, and a download that takes longer than it fails |
| The two storage warn lines | Nothing: v0.40.1 logs neither, so a query on them finds none |
| An assembly's read-ahead | Nothing: v0.40.1 reads the parts one at a time, so its `read_wait_ms` rises again |
| The database | Nothing: v0.40.2 has no migration |

Rolling a platform back from v0.40.1 to v0.40.0:

| What v0.40.1 changed | Before rolling the platform back |
|----------------------|----------------------------------|
| Timings of a web upload in the platform's log | Nothing: v0.40.0 logs `Web part stored` with `key` and `size` only, `Web bundle stored` for each bundle it stores and `Web bundle assembled` for an assembly. A query on the timing fields, on `Web bundle assembly answered` or on the warn lines finds none |
| A part's `?bundle=…&index=…` query | Nothing: v0.40.0 ignores the query, and a CLI of v0.40.1 deploys to it unchanged, printing its own timings |
| The database | Nothing: v0.40.1 has no migration |

A v0.30.0 CLI keeps working against the rolled-back platform: `--inactive`
is refused by the feature check, `cufflink config apply` likewise, a
deploy's config step falls back to a request for each key, `deploy
--bundle` works (the request is the one a deploy from sources sends) and
`rollback --commit` works (the CLI finds the version itself), though the
version that platform activates reports no commit.

A service goes back to an earlier version with `cufflink rollback --commit
<sha>` or `--version <n>` on either release. From v0.30.0 a rollback of an
inactive service leaves it inactive.

Admin API-key expiries written by this release persist across a rollback
([deployment](deployment.md#api-keys)).

A platform whose secrets are stored `encrypted` rolls back below v0.28.0
only after it has returned to `dual` and resealed: an earlier release reads
only the plaintext column, which `encrypted` storage empties
([leaving `encrypted`](db-roles-and-secrets.md#stored-secrets)).

Rolling the platform back after a later release has migrated the database
logs an ERROR at every start that the later release's migration is missing
from the filesystem (`V3__r2` on v0.26.0, `V4__r3` on v0.27.0,
`V5__extensions` and `V6__runner_keys` on v0.28.0, `V7__capacity_deferrals` on
v0.35.0, `V8__tenant_buckets` on v0.36.0, `V9__web_uploads` on v0.38.0, `V10__web_upload_parts` on v0.40.0, `V11__declared_db_roles` on v0.41.0): expected and harmless, as migrations are
additive and the older binary does not abort on a newer schema. It serves `_fn`, CRUD and API keys as before.

## Release checklist

1. Bump the crate set: each crate's version, and the version of its
   `[workspace.dependencies]` entry where it has one, which every crate that
   depends on it inherits. The set is every crate step 2 names:
   `cufflink-nats` and `cufflink-native` are published too and are bumped
   with the rest on every release. Then `cufflink init`'s scaffold (a unit
   test pins it to the workspace versions).
2. `cargo publish --dry-run -p cufflink-types -p cufflink-model -p cufflink-migrate -p cufflink-pgcodec
   -p cufflink-sql-parse -p cufflink-fn -p cufflink-sdk-macros -p cufflink -p cufflink-cli
   -p cufflink-nats -p cufflink-native` on a clean tree.
3. A crate crates.io has never had is published only by a token with the
   `publish-new` scope whose crate pattern covers its name: check
   `CARGO_REGISTRY_TOKEN` before tagging a release that adds one, and add
   the co-owners once it is published. `publish.yml` names each new crate
   before it publishes anything.
4. Start the previous release's platform image on a database this release
   migrated; `/ready` must turn 200 and `_fn`, CRUD and API-key calls answer.
5. The tagged commit's `sha-<commit>` platform, worker, web-runner and
   ext-runner images are on Docker Hub (CI pushes them from `main`): the released CLI's
   `cufflink dev up` runs them.
6. Tag `v<cufflink-fn version>`. `publish.yml` refuses a tag that does not
   match, publishes nothing while any crate's version is on crates.io from
   another commit or packaged with uncommitted changes (`--allow-dirty`),
   or while the workspace requires one of its crates at a version other
   than the one it builds (`.github/scripts/workspace-requirements.sh`),
   and fails unless crates.io ends up serving each crate built from the
   tagged commit. A tag whose name holds a hyphen is published as a GitHub
   pre-release.

## v0.31.0 release notes

**Version set (tag `v0.31.0`):** `cufflink-types`, `cufflink-sdk-macros`,
`cufflink`, `cufflink-migrate` and `cufflink-pgcodec` 0.15.0;
`cufflink-fn` 0.31.0; `cufflink-cli` 0.22.0; `cufflink-nats` and
`cufflink-native` 0.3.0; the platform, worker, web-runner and ext-runner
images of the same commit. `cufflink init` scaffolds `cufflink = "0.15"`
and `cufflink-fn = "0.31"`. The minor moves because `ColumnDefinition`
gains a public field (`access`), which breaks a struct literal, and the
0.14 sdk-macros emits an exhaustive literal, so a 0.15 SDK cannot be mixed
with a 0.14 macro crate; `cufflink-native` re-exports a `cufflink-types`
type and moves with it, `cufflink-nats` with it. A service built with the
v0.30.0 SDK and CLI deploys to and runs on this platform unchanged, with
the same deploy hash.

This release adds one thing, opt-in: column permissions. With no new
setting and no new flag, a v0.30.0 install upgraded to this release serves
as it did.

**Before the first start of this release (operators):** nothing. There is
no migration, of the control plane or of a tenant database, and no new
environment variable.

**What is new:**

- **Column permissions** (feature `column_permissions`):
  `#[restricted(read = "internal", write = "internal")]` on a field asks a
  grant of the table's permission area to read the column through the data
  routes, to write it, or both. A caller without it is answered rows
  without the column from list, get, create, update, batch, GraphQL and the
  table's event stream, names it in `select`, `sort`, `filter`, search or a
  GraphQL query as a column the table never had, and is refused with 403 a
  write that sets it, before any hook runs and before anything is written.
  Owning the row grants neither; a service account is asked nothing. Hooks,
  events, audit, webhooks, backups and the service's own SQL keep whole
  rows. The OpenAPI spec carries what each such column asks
  (`x-cufflink-access`) and does not require it of a response; the GraphQL
  schema marks the field. A deploy refuses a declaration the data routes
  depend on (the key, the owner column, a timestamp, `created_at`), one a
  caller without the grant could not create a row under, one a declared
  search or a unique constraint would answer for every caller, one naming an
  operation its area does not list, and a reducer-less event-stream route
  over the table's events; the macro refuses most of these at compile time
  ([column permissions](column-permissions.md)).
- `cufflink_column_decisions_total{table, columns}` counts the decisions.

**Rolling back** to v0.30.0 is an image change, services that declare
column permissions first: the v0.30.0 platform drops the key it does not
know and serves every restricted column to every caller of the row
([rolling a platform back](#rolling-a-platform-back)).

## v0.30.0 release notes

**Version set (tag `v0.30.0`):** `cufflink-types`, `cufflink-sdk-macros`,
`cufflink`, `cufflink-migrate` and `cufflink-pgcodec` 0.14.0;
`cufflink-fn` 0.30.0; `cufflink-cli` 0.21.0; `cufflink-nats` and
`cufflink-native` 0.2.0; the platform, worker, web-runner and ext-runner
images of the same commit. `cufflink init` scaffolds `cufflink = "0.14"`
and `cufflink-fn = "0.30"`. The minor moves because `ServiceManifest` gains
a public field (`private_tables`); a service built with the v0.29 SDK and
CLI deploys to and runs on this platform unchanged, with the same deploy
hash. `cufflink-cli` is packaged without its `tests/`, whose integration
tests need the workspace.

This release adds tables the platform checks and does not serve, deploys
that create a service inactive, telemetry scoped to the tenant and service
it belongs to (with the collector, Loki, Tempo, Prometheus and Grafana
assets that show it), and an operations set: secrets from files, a
service's config applied as one set, bundles, rollback to a commit, and a
check of what a key ring can open. Every addition is opt-in. With no new
setting and no new flag, a v0.29.2 install upgraded to this release serves
as it did, apart from the list under **What changes at the defaults**.

**Before the first start of this release (operators):**

- There is no migration, of the control plane or of a tenant database: a
  v0.29.2 binary runs against a database this release has used.
- A `<secret>_FILE` variable that already happens to be in a binary's
  environment is now read ([secrets as files](deployment.md#secrets-as-files)).
  Every binary reads all of them at start and refuses to start when the
  variable itself is also set, or the file is unreadable, blank or not
  UTF-8, even for a secret that binary never uses. Look for stray `*_FILE`
  variables first, an entrypoint wrapper that does `export X=$(cat
  $X_FILE)` among them.
- Do not deploy a service while the platform's replicas are of two
  versions (the runbook rules below).

**What is new:**

- **Private tables** (feature `private_tables`): `service! { private_tables:
  [...] }` declares adopted tables only the service's own SQL reaches. The
  platform checks their columns at every deploy and rollback and serves
  none of them; `GET /api/services/{id}/schema` gains `private_tables`, and
  `cufflink status` and `cufflink deploy --plan` list them
  ([private tables](schema-ownership.md#private-tables)).
- **Inactive deploys** (feature `inactive_deploy`): `cufflink deploy
  --inactive` (`POST /api/services/deploy?inactive=true`) creates a service
  that routes nothing, consumes nothing and fires no schedule until it is
  enabled; the answer, the plan and the job record gain `status`. `cufflink
  services enable|disable` gain `--tenant`, which is refused for a tenant
  other than the environment's own unless `CUFFLINK_PLATFORM_API_KEY` is
  set: without it the tenant's own key would have acted on the tenant of
  `Cufflink.toml`, and nothing is sent. The registry now holds what the
  database says is active, on every replica
  ([deploying a service inactive](deployment.md#deploying-a-service-inactive)).
- **Config as one set** (feature `config_apply`): `cufflink config apply
  [--prune] [--check] [--service <name>]` and `POST
  /api/services/{id}/config/apply` write a service's config and secrets in
  one transaction, audited as `config.apply` (`config.check` for a dry
  run). `--check` exits 2 when the stored set differs. `--service` naming a
  service other than the one the project's `Cufflink.toml` names is
  refused, whatever the flags, before the vault is read or anything is
  sent, as `deploy --bundle` refuses a bundle of another service
  ([service config as code](deployment.md#service-config-as-code)).
- **Bundles and rollback to a commit:** `cufflink build --bundle <file>
  [--commit-hash <sha>]` writes what a deploy would send, `cufflink deploy
  --bundle <file>` deploys it without a toolchain, and `cufflink rollback
  --commit <sha> [--service <name>]` rolls back to the version built from a
  commit ([bundles](deployment.md#bundles),
  [rolling back to a commit](deployment.md#rolling-back-to-a-commit)).
- **Secrets from files:** every secret setting of the platform, the worker
  and the runners can be given as `<name>_FILE`
  ([secrets as files](deployment.md#secrets-as-files)).
- **Verifying a key ring:** `cufflink admin secrets reseal --operation
  verify` (`POST /api/admin/secrets/reseal`, operation `verify`) reports
  what the configured key-encryption keys can and cannot open, reading one
  snapshot and taking no lock; the report gains `verified`
  ([verifying a key ring](db-roles-and-secrets.md#verifying-a-key-ring)).
- **Tenant-scoped telemetry:** spans and log records carry the tenant,
  service, version, handler and kind they ran for, log records carry their
  trace, and the canonical collector files them under the service
  ([observability](observability.md)). Three settings, each at its
  v0.29 behaviour by default: `LOKI_LABEL_MODEL` (`legacy` | `scoped`) for
  the logs API, under which `cufflink logs` also returns the lines of
  handlers a worker ran, entries gain `level` and `fields`, the answer of
  `GET /api/services/{id}/logs` carries `label_model: "scoped"` beside
  `logs` (nothing is added under `legacy`), and `cufflink logs --output`
  writes a file of one form per answer: every entry as JSON when the
  answer says `scoped`, else each line as it is, which is what v0.29.2
  wrote; `CUFFLINK_CHILD_TELEMETRY` (`legacy` | `scoped`) and
  `CUFFLINK_CHILD_OUTPUT_LEVEL` (`debug` | `info`) for runner children
  ([children's telemetry](deployment.md#childrens-telemetry)). A new
  metric, `cufflink_service_info{tenant, service, version, commit, mode}`.
- **Canonical monitoring assets** in `infra/monitoring`, proven end to end
  by CI's `observability` job: the collector, Loki, Tempo and Prometheus
  configs, the Grafana datasources and three dashboards (Tenants: tenant,
  service; Platform), and a collector for a runner that pins its tenant
  ([the canonical monitoring assets](observability.md#the-canonical-monitoring-assets)).
  They replace the two dashboards and the collector config of earlier
  releases, which wrote the legacy Loki shape: the repository's compose
  stack therefore sets `LOKI_LABEL_MODEL=scoped`,
  `CUFFLINK_CHILD_TELEMETRY=scoped` and `CUFFLINK_CHILD_OUTPUT_LEVEL=info`,
  puts the collector on the `runner` network, gives the ext-runner the
  endpoint and no longer scrapes NATS. An install that vendored the old
  files and keeps `legacy` keeps its own collector config.
- **Backup and disaster recovery** for a dedicated platform and for an
  adopted database are documented
  ([backup](backup.md#backup-and-disaster-recovery)).

**Before turning on `LOKI_LABEL_MODEL=scoped`:** under `scoped` the logs
API returns whatever Loki holds under the tenant's `service_namespace`, so
whoever can post to the collector can write lines that appear in another
tenant's `cufflink logs` and dashboards. Native code a runner starts is
told the collector's address. Where runners of more than one tenant share
a collector, each runner must export through a collector of its own that
pins its tenant, `infra/monitoring/otel-collector-tenant.yaml`, before
`scoped` is enabled ([a runner's collector](deployment.md#a-runners-collector),
[who can write a tenant's lines](observability.md#who-can-write-a-tenants-lines)).
The repository's compose stack shares one collector with its ext-runner:
it is one developer's stack, not a pattern for a shared install. The same
boundary held under `legacy` in earlier releases for a collector that
writes JSON bodies, and guests reach internal addresses, a collector and
its stores among them, until their tenant's `egress` policy is `enforce`
([tenant isolation](tenant-isolation.md)). At the defaults this release
opens no way to read or write another tenant's lines that v0.29.2 did not
have.

**What changes at the defaults** (the complete list; nothing else differs
for an install that changes no setting and passes no new flag):

Platform, worker and runners:

1. A disabled service stays disabled when it is deployed, rolled back or
   has a module uploaded. The registry holds what the database says, so no
   replica routes or consumes for it afterwards; in v0.29 the replica that
   took the request did until its next reload.
2. A version made by a rollback carries the commit of the version it
   restores: `_meta/health.commit_hash` and the deployments listing show
   it, where they showed `null`.
3. Under `/svc`, a request's span name and the `route` label of
   `cufflink_http_request_duration_seconds` come from what a handler
   resolved, never from the path. Anything answered before that is `METHOD
   unmatched`, on a service that exists too: an unknown tenant or service;
   a rate limit (429), load shedding (503), a body limit (413) and
   preflights; a body or query the framework rejects (400, 415, 422); a 401
   from a route that demands a token; a 405; `_fn/{handler}` for a handler
   the service does not declare; a path of a `routing: strict` service that
   matches nothing. A table the service does not serve is
   `{tenant}/{service}/:id`, as is a declared route whose first segment is
   a parameter. `/svc/{tenant}/_jobs/{id}` and `…/retry` are named
   `{tenant}/_jobs` (were `{tenant}/_jobs/:id`).
4. `cufflink_crud_requests_total` and the `crud request` log line are
   written once the service and the table are resolved: not for an unknown
   service or table, a request refused at tenant or principal binding, or
   a batch over the size limit.
5. Spans and the `span`/`spans` of stdout JSON lines gain `cufflink.*`
   fields. Logs exported over OTLP carry a trace and span id. Every
   binary's OTLP resource gains `cufflink.component`, and a tenant-scoped
   runner's `cufflink.tenant`. A request span is a root joined to its
   caller's trace by headers alone. A subscription delivery, a schedule
   fire and a worker job without a propagated trace start a trace of their
   own, and their stdout lines' `spans` no longer begin with the pump's
   `task`.
6. New spans: `backup_job`; `child_output`, one for each ten-second window
   in which a runner logged a child's output (none at the default
   `CUFFLINK_CHILD_OUTPUT_LEVEL=debug` unless that target is enabled);
   `outbox_relay`, for a pass that has rows to relay; and a `request` span
   for each service call dispatched in process, under which the called
   service's lines are logged (they were under the caller's). A worker's
   service call over HTTP sends `traceparent`. A guest's own `traceparent`
   and `tracestate` headers on a service call are dropped.
7. Logs exported over OTLP no longer carry the diagnostics of
   `opentelemetry*`, `h2`, `hyper`, `hyper_util`, `reqwest`, `rustls` and
   `tonic` (stdout still has them). A binary that exports over OTLP now
   stops cleanly: it could abort at shutdown, and under `RUST_LOG=debug`
   exported once a second for ever.
8. One new metric on the platform's `/metrics`, `cufflink_service_info`.
   `cufflink_registry_reload_total{result}` also counts each single-service
   refresh (a deploy, rollback, upload or enable, and a skipped deploy that
   moves its commit, which now also tells the other replicas); deploys in
   parallel can count a harmless `result="error"`. `PATCH
   /api/services/{id}/status` to `active` refreshes that service rather
   than reloading the registry, so `cufflink_registry_version` does not
   move, and the other replicas are told even when this one's read fails.
9. A rollback is refused (422) when the target version needs a feature the
   platform lacks, as a deploy is.
10. Runner children are never given a secret setting or its `_FILE` form,
    whatever the passthrough lists: `TENANT_DATABASE_URL`,
    `CUFFLINK_DEFAULT_KC_OPS_CLIENT_SECRET` and the other runner's status
    token are newly denied. With no passthrough set nothing changes.
11. A deploy's exports are inspected from module storage when the module
    has left the cache, so a deploy v0.29 failed with `is not loaded` now
    succeeds.
12. A table that goes from platform-made to `managed = false` under another
    spelling of its name (`Notes`, then `notes`) is no longer planned as a
    drop.
13. A stored service status that is neither `active` nor `inactive` is
    listed as `inactive`. The log line `Not routing a service whose route
    table does not build` is replaced by `Skipping service whose stored
    manifest cannot be decoded or routed`
    (`cufflink_registry_load_errors_total` counts it as before).
14. The logs API answers a service's lines oldest first whatever stream
    Loki returned them in; `/logs/tail` sends each line once, reads on from
    one nanosecond past the latest line it sent (a poll that found nothing
    no longer moves the start on by a nanosecond) and stops polling Loki
    when the client disconnects; an entry with more than two elements is
    returned (it was dropped) while one whose timestamp or line is not a
    string is skipped (it was returned empty).
15. Response fields are added and none removed or retyped: `status` on the
    deploy answer, plan and job record; `private_tables` on the schema
    route (`[]` when none); `verified` on a reseal report when asked for;
    `label_model` on the logs answer under `LOKI_LABEL_MODEL=scoped` only.
    `GET` and `PUT` on `/api/services/{id}/config/apply` answer 405 with
    an `Allow` that also lists `POST`; `DELETE` there still deletes the key
    named `apply`.
16. `CUFFLINK_SERVICE_IDENTITY_KEYS` errors name an entry by its position
    and never print it. The plaintext-storage refusal of a reseal ends
    `before resealing or verifying`. `cufflink-nats`: `NatsAuth::from_vars`
    treats an empty variable as unset.

CLI (a v0.30 CLI, against a platform of either release unless said):

17. With a v0.30 platform, a deploy's config step is one transaction: an
    unchanged key keeps its `updated_at`, and the audit log gets one
    `config.apply` row instead of a `config.set` for each key. Its output
    changes from `  Synced N config(s) and M secret(s)` to `  Applied
    config: …` and a line for each key that differs.
18. Against an older platform the step is still a request for each key,
    but the vault is read (and its warning printed) before the first one,
    keys go in key order, and a key in both `[config]` and `[secrets]` is
    one request, as the secret. `cufflink config sync` and a web app's
    deploy with config or secrets ask `/api/version` first; `config sync`
    of an environment that declares nothing sends nothing.
19. A source deploy that is skipped uploads the module it already built:
    `Building WASM module...` and `  WASM artifact: …` are not printed a
    second time.
20. Wording: `Service 'x' not found on platform: deploy it first` (rollback
    and `config list|set|delete|sync`, which now look the service up before
    building); a failed build in `rollback` and `config apply` ends ` Or
    name the service: --service <name>`; a manifest without a name is an
    error; `Failed to list services: <status>`; `No environment given: pass
    --env <name> or set [service].default_env in Cufflink.toml` when the
    file exists and no environment resolves; a blocked rollback's hint is
    `cufflink rollback --version <n> --service <name> [--env <env>]
    --allow-destructive`; an `/api/version` that answers 200 without JSON
    is `did not answer as a platform does`.
21. `cufflink status` prints no `Tables:` or `Endpoints:` heading for a
    service that serves no table. `cufflink rollback` in a web project
    reads the service name from `Cufflink.toml`. `cufflink logs` colours
    `CRITICAL` and `FATAL` red. The `--help` of `deploy --tenant` and
    `workspace deploy --tenant` says it takes effect only with
    `CUFFLINK_PLATFORM_API_KEY` set, which is what it always did.
    `cufflink-cli` depends on `flate2`.

**Runbook rules:**

- **No service is deployed while the platform's replicas are of two
  versions**, in either direction: a v0.29 replica ignores `inactive`, and
  registers a module upload whatever the service's status. The CLI checks
  the answer of an `--inactive` deploy and disables a service a replica
  started, and after a skipped deploy's module upload looks the service up
  and sets it `inactive` again where it still is (never overruling whoever
  enabled it meanwhile), but only the rule closes the window.
- **Do not `cufflink rollback`, or re-upload the module of, a service that
  declares `private_tables` on a platform rolled back to v0.29:** it stores
  a version without the list. If it happened, redeploy the service once the
  platform is back on v0.30.0.
- **A private table that goes back to a managed, served table is taken
  over:** the platform runs its `CREATE … IF NOT EXISTS` statements and
  rebuilds the search vector it keeps, which rewrites the table. Treat that
  deploy or rollback as a migration window
  ([private tables](schema-ownership.md#private-tables)).
- **`scoped` and shared collectors:** the paragraph above.
- **Scripts that read the CLI's output** meet items 17 to 21.
- The release run now also starts the collector, Loki, Tempo and
  Prometheus images; a registry rate limit fails it before anything is
  published, and a re-run mends it.

**Upgrading:** an image change. Upgrade the platform, the worker and the
runners together; nothing is set and nothing migrates. A CLI of this
release works against a v0.29 platform (item 18): it refuses `--inactive`
and `config apply` there, deploys a bundle as it deploys sources, and
rolls back by commit, though the version that platform activates reports
no commit.

**Rolling back** to v0.29.2 is an image change too, services first
([rolling a platform back](#rolling-a-platform-back)): give secrets set as
`*_FILE` as plain variables again; the three telemetry settings need
nothing; a service that is inactive stays so, but v0.29 starts its
subscriptions and schedules on its next deploy; config applied as a set is
ordinary rows; the database needs nothing. A v0.29 binary that exports
over OTLP has the shutdown abort again (item 7).

## v0.29.2 release notes

**Version set (tag `v0.29.2`):** `cufflink-types`, `cufflink-sdk-macros`,
`cufflink`, `cufflink-migrate` and `cufflink-pgcodec` 0.13.2;
`cufflink-fn` 0.29.2; `cufflink-cli` 0.20.2; `cufflink-nats` and
`cufflink-native` 0.1.2; the platform, worker, web-runner and ext-runner
images of the same commit. `cufflink init` scaffolds `cufflink = "0.13"`
and `cufflink-fn = "0.29"`.

A tenant that enforces `tenant_binding` no longer records a policy
violation each time caller credentials are stripped from a custom route
without `forward_auth`. Browsers send them on every call, so v0.29.1 logged
`Policy violation` (`reason=auth_header_forwarded`, outcome `denied`) and
counted `cufflink_policy_violation_total` on most `_fn` requests, burying
the violations that matter. The credentials are still stripped; each strip
is now counted in `cufflink_route_credentials_stripped_total{tenant,
service}`, so dashboards or alerts on `auth_header_forwarded` under
`enforce` go quiet and should watch that metric instead. Under `warn` the
violation is recorded and the credentials forwarded as before, and every
other `tenant_binding` reason is unchanged. Only the platform changes:
guests need no rebuild.

## v0.29.1 release notes

**Version set (tag `v0.29.1`):** `cufflink-types`, `cufflink-sdk-macros`,
`cufflink`, `cufflink-migrate` and `cufflink-pgcodec` 0.13.1;
`cufflink-fn` 0.29.1; `cufflink-cli` 0.20.1; `cufflink-nats` and
`cufflink-native` 0.1.1; the platform, worker, web-runner and ext-runner
images of the same commit. `cufflink init` scaffolds `cufflink = "0.13"`
and `cufflink-fn = "0.29"`.

Guests that enable uuid's `js` feature no longer import wasm-bindgen
functions. In v0.29.0 `cufflink-types` depended on `uuid` for the ids of
the extension-call and runner-API messages, so every guest compiled it
through `cufflink-fn`; a guest whose own `uuid` dependency enables `js`
then imported `__wbindgen_placeholder__` and `__wbindgen_externref_xform__`
functions no platform provides, and its deploy was refused. Those messages
are now behind the `cufflink-types` feature `protocol`, which the platform,
the runners and `cufflink-native` enable and `cufflink-fn` and `cufflink`
never do, so a guest's dependencies are v0.28.0's again. Nothing else
changes: rebuild a guest against `cufflink-fn` 0.29.1 and redeploy it.

## v0.29.0 release notes

**Version set (tag `v0.29.0`):** `cufflink-types`, `cufflink-sdk-macros`,
`cufflink`, `cufflink-migrate` and `cufflink-pgcodec` 0.13.0;
`cufflink-fn` 0.29.0; `cufflink-cli` 0.20.0; `cufflink-nats` and
`cufflink-native` 0.1.0, published for the first time (their first publish
needs a `CARGO_REGISTRY_TOKEN` with the `publish-new` scope whose crate
pattern covers both names: step 3 of the
[release checklist](#release-checklist)); the platform, worker, web-runner
and ext-runner images of the same commit. `cufflink init` scaffolds
`cufflink = "0.13"` and `cufflink-fn = "0.29"`.

This release adds extensions ([the guide](extensions.md)): `ext_call` from
WASM services, native services run by the new extension runner, and NATS
providers. It also closes the ways found for one tenant to reach another
(**tenant isolation**, below). With `CUFFLINK_EXTENSIONS` at its default
(`false`) and no extension runner, a platform of this release serves every
R3 service as R3 did, apart from the tenant-isolation changes below, some
of which apply at the defaults (`tenant_binding: warn` and `redis_scope:
warn`); a manifest that declares no `extensions` and is not `mode: native`
keeps its deploy hash.

**Before the first start of this release (operators):**

- Migrations `V5__extensions` and `V6__runner_keys` create the tables
  `tenant_extensions` and `runner_keys`. They are additive, so an R3
  binary runs against the migrated database.
- Find the tenants that share a realm and deploy role, which this release
  refuses to update (below), before the upgrade:

  ```sql
  SELECT keycloak_realm, deploy_role, array_agg(slug)
  FROM tenants
  WHERE source_tenant_id IS NULL AND keycloak_realm IS NOT NULL
  GROUP BY 1, 2 HAVING count(*) > 1;
  ```

  Each row's tenants keep working, but any update of one of them answers
  409 until it has a deploy role of its own. Create that role in the
  tenant's Keycloak realm and grant it to the tenant's deployers first,
  then set it (`cufflink tenants update <tenant> --deploy-role <role>`):
  a tenant whose deploy role nobody holds has no deployers.
- Find the callers that reach a tenant's data routes with another
  tenant's credentials: under `tenant_binding: warn`, the default, they are
  now served as unauthenticated (below). R3 already counts them in
  `cufflink_policy_violation_total{key="tenant_binding"}`, by `tenant`
  and `reason`; give each credentials of the route's tenant before the
  upgrade.
- Nothing else is required: registering providers and deploying native
  services stay refused (403) until the platform is started with
  `CUFFLINK_EXTENSIONS=true`. Upgrade the web-runners with the platform
  before turning it on: an R3 web-runner does not tell a native
  deployment's binary from a web artifact.

**What is new:**

- The platform and the worker serve `ext_call` (feature `ext_call`), and
  the platform takes `mode: native` deploys (feature `native_services`)
  with the tenant's ordinary deploy authority.
- A fourth image, `kingsleyh/cufflink-ext-runner`, runs one tenant's
  native services (`EXT_TENANT`) with that tenant's runner key, reading the
  platform's new runner API (`/api/runner/native`), and holds no database,
  secrets or storage credentials; its settings are in
  [deployment](deployment.md#extension-runner) and its metrics in
  [observability](observability.md). A platform admin mints runner keys,
  each for one kind of runner (`/api/tenants/{slug}/runner-keys`,
  `cufflink tenants runner-keys create <tenant> --for native|web`). The
  repository's compose runs one under the profile `ext-runner`, on a
  network with the platform and NATS alone.
- `native/` joins the storage prefixes no guest may touch.
- `cufflink-fn` gains the `ext-call` feature and the test host `host.ext`;
  `service!` gains `extensions`; `cufflink-native` (the SDK of native
  services and NATS providers) and `cufflink-nats` are published for the
  first time, which needs a token that may publish new crates (step 3 of
  the [release checklist](#release-checklist)).
- The CLI deploys, rolls back, deletes and switches native services with
  the environment's own credentials, administers NATS providers (`cufflink
  ext`) and runner keys (`cufflink tenants runner-keys`), and runs the
  extension runner in the development stack (`cufflink dev up
  --with-ext-runner`) as its tenant's, whose user `alice` is now a platform
  admin of it (for NATS providers and runner keys).
- The source Dockerfiles build again: their builders install `libssl-dev`,
  which `openssl-sys` needs.

**Turning extensions on** is an operator's decision: run an extension
runner per tenant that deploys native services, each with that tenant's
runner key, NATS user and cloud identity alone, on a network that reaches
the platform and NATS alone (no route to Postgres, Redis or object
storage, since any of the tenant's deployers can deploy the native code it
runs), and set `CUFFLINK_EXTENSIONS=true`. Turning it off again stops new registrations
and native deploys; native services can still be stopped, started and
deleted
([extensions](extensions.md#turning-extensions-on),
[security](extensions.md#security)). Roll a platform back below v0.29.0 only
after every service declaring `extensions` is rolled back to a version
that declares none and every native service is deleted: an R3 platform
cannot read either manifest.

**Tenant isolation.** This release also closes the ways found for one
tenant's deployed code or credentials to reach another tenant that needed
no change to a default; [tenant isolation](tenant-isolation.md) lists the
settings an install hosting more than one tenant still sets. What changes:

- Under `tenant_binding: warn`, the default, a principal of another tenant
  is served as unauthenticated (an `auth_required` table answers 401, and a
  guest receives no claims), where it kept its identity without its
  service-account, deploy and platform-admin flags. `enforce` still
  refuses it with 403.
- Another tenant's service id answers 404 on every `/api/services/{id}`
  route, as one that does not exist, where it answered 403.
- Creating or updating a tenant that is not a preview answers 409 while
  another tenant that is not a preview uses the same realm with the same
  deploy role (find those before the upgrade with the query above). A
  preview whose source tenant is deleted is no preview any more
  (`source_tenant_id` is cleared, and previews are tenants of their own,
  not deleted with it): while it shares its realm and deploy role with
  another tenant, updating it answers 409 too, so delete such previews
  with their source, or give each a deploy role of its own.
- The worker answers request/reply jobs only on `_INBOX.` inboxes
  (`cufflink_worker_reply_refused_total`), and runs a backup job from its
  row, once; a job whose worker stopped mid-run is run again by its
  message's redelivery, and one whose row could not be read is tried
  again, 30 s apart, rather than acknowledged.
- Under `redis_scope: warn`, the default, a guest's delete removes its
  prefixed key only (it removed the unprefixed key too, which may be
  another tenant's), leaving a tombstone there while the unprefixed key
  exists, so the deleted value is not read back from it.
- Under `db_roles: enforce`, `cufflink sql` runs as the service's role.
- The logs API quotes its `search` and `level`.
- An extension runner whose key the platform refuses (401), or answers
  for another tenant, stops every child and stays unready until a key it
  accepts is in place.
- A guest's `ext_call` that no subscriber received is sent again for up to
  a second within its timeout, so a runner that has just subscribed is not
  missed and an extension nothing serves is still unavailable within a
  second.
- The web runner makes itself undumpable, and serves one tenant from the
  runner API (`/api/runner/web`) with `WEB_TENANT`, `PLATFORM_URL` and a
  runner key minted `--for web`
  ([tenant-scoped web runner](deployment.md#tenant-scoped-web-runner)). It
  unpacks each bundle once per service and content
  (`APPS_DIR/{tenant}/{service}/{service id}-{sha256}`; the directories of
  earlier releases are removed as each app is next started) and takes from
  a deploy event only which app changed.

## R3 release notes

**Version set (tag `v0.28.0`):** `cufflink-types`, `cufflink-sdk-macros`,
`cufflink`, `cufflink-migrate` and `cufflink-pgcodec` 0.12.0 (migrate and
pgcodec are published for the first time, in step with types);
`cufflink-fn` 0.28.0; `cufflink-cli` 0.19.0; the platform, worker and
web-runner images of the same commit. `cufflink init` scaffolds
`cufflink = "0.12"` and `cufflink-fn = "0.28"`.

With every policy and manifest option at its default, a service of
v0.27.0 behaves as it did: its durables are named `{service}_{handler}`,
every message is acknowledged, `on_migrate` runs on every deploy that is
not skipped (one whose manifest and module are both unchanged runs
nothing, as in v0.27.0), the migrator drops nothing it was not told to,
and a manifest's deploy hash is unchanged. What follows is what an
operator upgrading from v0.27.0 meets anyway.

**Before the first start of this release (operators):**

- **`WEB_ENV_PASSTHROUGH=*` stops the web runner at startup**, naming the
  built-in allowlist; list the variables an app needs (`NAME,PREFIX_*`).
- **A long job's consumer is held to `LONG_JOBS_ACK_WAIT_SECS`, now 60 s**
  (it was an hour), with a heartbeat; a value you set is kept. During a
  rolling upgrade a v0.27.0 worker sends no heartbeat, so a job of its that
  outlasts the minute is delivered again, found held and acknowledged; the
  reclaimer publishes it again if that worker dies.
- **At the first start, the worker updates two consumers in place:**
  `CUFFLINK_LONG_JOBS/cufflink-long-jobs` to the ack wait above, and the
  after-hook consumer `CUFFLINK_WASM_JOBS/wasm-worker` from 35 s to 60 s.
  Neither is recreated or replays. The platform widens
  `CUFFLINK_LONG_JOBS`'s duplicate window from 120 s to 600 s and creates
  `CUFFLINK_DLQ` and `CUFFLINK_SCHEDULES` (with the outbox on,
  `CUFFLINK_AUDIT` and `CUFFLINK_WEBHOOKS` too): count them against the
  account's stream limits.
- Migration `V4__r3` waits up to 10 s at a time for its lock on
  `wasm_jobs` behind long readers of it, and startup applies it again
  until it has it; `/health` answers meanwhile and `/ready` once it has
  applied. A job a v0.27.0 replica enqueues during the rolling upgrade may
  be delivered a second time, which the worker acknowledges without
  running it.
- Secret encryption, per-service database roles and the transactional
  outbox are policies, off by default: see [policies](policies.md) and
  [database roles and secrets](db-roles-and-secrets.md) before turning
  them on. Each needs the same key on every replica:
  `CUFFLINK_SECRETS_KEK` (and `_KEK_ID`) on every platform, worker and
  web-runner replica for secrets and roles; `CUFFLINK_SECRETS_KEK` or
  `CUFFLINK_CACHE_SIGNING_KEY` on every platform and worker replica before
  `outbox: enforce`: without one the platform neither sets the policy nor
  starts with it as the default. Turning the outbox on creates the
  `_cufflink` schema in each tenant database it applies to.
- **Stay on `CUFFLINK_SECRET_STORAGE=dual` until rolling back below this
  release is ruled out**: a release before it reads no secret stored
  `encrypted` ([leaving `encrypted`](db-roles-and-secrets.md#stored-secrets)).
  Before rolling back from `db_roles`, turn the policy `off` and hand each
  service schema back with `REASSIGN OWNED BY <service role> TO <platform
  role>` in each tenant database: an earlier release runs as the
  platform's role and does not own them otherwise.

**What changes at default:**

- **Every replica runs the consumer loops of every service** (the deploying
  replica alone did), and reconciles them every
  `CONSUMER_RECONCILE_INTERVAL_SECS`. A durable the platform creates waits
  `CONSUMER_DEFAULT_ACK_WAIT_SECS` (30 s, as before). Leave it unset to keep
  v0.27.0's behaviour: any other value updates every durable the platform
  manages at its service's next deploy, and restarts its loops on every
  replica.
- **Deleting a service or a tenant deletes the durables the platform
  manages for it** (v0.27.0 left them); a durable a subscription binds
  (`durable = "…"`) is never deleted, and one whose service is being
  deployed at that moment is left, with a warning.
- **A deploy that changes a subscription's filter updates its durable in
  place** (it was deleted and recreated, which replayed a stream that keeps
  its messages); a deploy that removes every subscription deletes the
  service's durables. A subscription that cannot be placed is a 422 before
  anything changes, and a deploy that needs JetStream while it is down is a
  503, where both were a 500 after the version was activated.
- **After-hooks** (`wasm-worker`) are held to a 60 s ack wait (it was
  35 s), with a heartbeat while they run; one interrupted as the worker
  stops is handed back (it was acknowledged); one that fails its third
  delivery goes to the dead-letter queue (`cufflink dlq`, kept
  `CUFFLINK_DLQ_MAX_AGE_DAYS`, 14) where it was left undelivered.
- **Jobs:** a job route whose backlog is full answers 429 (it was 500), and
  a job whose publish failed is accepted with 202 and published by the
  reclaimer. A job's stored request keeps no credentials. A crashed job is
  attempted again after its backoff (30 s, doubling to an hour), not after
  the ack wait; a job that exhausts its attempts fails with
  `worker lost after N attempts`. A job that waits for a worker is published
  again every `JOB_REPUBLISH_AFTER_SECS` (300 s), and never less often than
  `CUFFLINK_LONG_JOBS`'s duplicate window, so each publish is stored. A
  message on a job subject that names no job is terminated (v0.27.0
  acknowledged it); what a handler asks a job to wait is held to the job's
  longest backoff.
- **`db-v2`: a guest whose connection checkout outlasts the pool's wait**
  gets `PoolTimeout`, as [db-v2](db-v2.md) documents; v0.27.0 could report
  it as `QueryCanceled` when the call's deadline fired first.
- **A NATS subject is 1024 bytes at most** (the server closes a connection
  whose control line passes 4096). A guest publish on a longer subject is
  refused, and so is a manifest whose subscription subject, filter subject
  or stream subject, as declared, is longer; a subscription subject that is
  not a subject pattern, which NATS refuses to filter on, is refused too,
  at build and at deploy. A guest `nats::publish`/`request` on what is not
  a subject (a wildcard, an empty token, a subject too long) is counted in
  `cufflink_nats_publish_denied_total{reason="invalid"}`, where v0.27.0
  counted it `reserved`.
- **A batch write publishes**, for each row it wrote, the event and the audit
  record a single write publishes; a batch `delete` of a soft-deleted row
  leaves it and publishes nothing.
- **The durable audit record of a write made with a user's API key names
  that user** (it named the tenant's owner). `dw.{tenant}.logs`, which
  audit services consume, is unchanged: it still names the owner.
- **Deploys run to their end** when the CLI gives up on them; a deploy of
  the same service meanwhile is a 409 until it ends. The deploy answer
  gains a `plan` key.
- **An archived column drops `NOT NULL`**; a restore sets it again, and
  fails if rows were written without the column in between. An index
  redeclared in another shape under its name is replaced only under
  `schema_guard: enforce`, with a warning in the plan elsewhere.
- **`cufflink sql --limit`** wraps the query (`SELECT * FROM (…) q LIMIT n`,
  without the comments and `;` that trail it) where it appended `LIMIT` to a
  query without one. It no longer applies to a statement that is not a
  query, to several statements, or to a query that writes (a `WITH` that
  changes data, `SELECT … INTO`): those are sent as typed, and the CLI says
  so.
- **`cufflink deploy`** prints the platform's version and features beside
  what the service needs, and a CLI of this release against a platform that
  advertises `async_deploy` deploys asynchronously and follows the deploy;
  `--plan` exits 3 only when the platform refuses the deploy.

**Per-service database roles** are turned on a tenant at a time, `warn`
before `enforce`, once the platform's role may create roles and the
key-encryption key is on every replica:
[database roles and secrets](db-roles-and-secrets.md#rollout-for-a-tenant).

**New, opt-in:** consumer configuration and scoped durables, delivery
control and the dead-letter queue (`cufflink consumers`, `cufflink dlq`),
streams, publish v2, schedules, jobs v2 and `cufflink jobs retry`, HTTP,
storage and util v2, the outbox and durable audit, webhook deliveries,
adopted schemas and SQL migrations, the schema guard, column types v2,
declared search and keyset lists, per-service database roles, secret
encryption, the native test host (`cufflink-fn/test-host`), the in-process
testkit and [`cufflink dev`](dev.md). The variables and metrics they add
are in [setup](setup.md#platform-configuration) and
[observability](observability.md).

**Upgrading the SDK (service authors):**

- Optional, and to be done for `cufflink` and `cufflink-fn` together: the
  macros of `cufflink` 0.12 build the manifest types of `cufflink-types`
  0.12, which `cufflink-fn` 0.28 uses too. A service that only declares
  its manifest builds unchanged, emits the same manifest and keeps its
  deploy hash; its first deploy after the bump is not skipped (the module
  changed) and changes no schema. Modules grow by 5–62 % (a small service
  by the most).
- Breaking changes, for code that constructs or matches the types:
  - `ColumnType::to_sql` returns `Cow<'static, str>`: `&*` or `.as_ref()`
    where a `&str` was used, `.into_owned()` where a `String` was.
  - `ColumnType` has new variants (`Numeric`, `Varchar`, `TimestampNaive`,
    `Time`, `Bytea` and five arrays) and `PolicyKey` three (`Outbox`,
    `DbRoles`, `SchemaGuard`; `PolicyKey::ALL` has 12): an exhaustive
    `match` needs arms for them.
  - `ServiceManifest`, `TableDefinition`, `CustomRouteDefinition`,
    `JobConfig`, `SubscriptionDefinition` and `IndexDefinition` have new
    public fields, and `JobContext` has `last_error` and `retry_on`: a
    struct literal ends in `..Default::default()`.
- `db-v2` still deprecates `db::sql_escape` in every workspace member
  built with it, through Cargo's feature unification: under
  `-D warnings`, enable it for every member at once or add
  `#![allow(deprecated)]` to each while it migrates ([db-v2](db-v2.md)).

## R2 release notes

**Version set (tag `v0.27.0`):** `cufflink-types`, `cufflink-sdk-macros` and
`cufflink` 0.11.0; `cufflink-fn` 0.27.0; `cufflink-cli` 0.18.0; the platform,
worker and web-runner images of the same commit. The crate changes are
breaking in the 0.x sense (new public fields and enum variants), which is
why every crate moves a minor version; a service that constructs none of
them builds unchanged. `cufflink init` scaffolds `cufflink = "0.11"` and
`cufflink-fn = "0.27"`.

**Before the first start of this release (operators):**

- Rotate every long-lived platform-admin key with the **0.18 CLI**
  (`cufflink auth keys rotate <id> --admin`; older CLIs have no `--admin`)
  and update the secret that holds it (a pipeline's
  `CUFFLINK_PLATFORM_API_KEY`, for one), or set `CUFFLINK_ADMIN_API_KEY_TTL_DAYS=0`.
  Otherwise such keys stop working 90 days after this release first starts,
  and rolling back does not stop the clock ([undo](deployment.md#api-keys)).
- Pin the CLI to 0.18 wherever the platform is upgraded.

**Upgrading the SDK:**

- Optional and drop-in: bump `cufflink` and `cufflink-fn` together.
- `serde_json`'s `float_roundtrip` is on for every guest and the platform
  (through `cufflink-types`): a float parses to the nearest `f64` exactly,
  where it could differ in the last bit before.
- `db-v2` deprecates `db::sql_escape`, and Cargo's feature unification
  applies that to every workspace member built with it: under
  `-D warnings`, migrate all members together or add `#![allow(deprecated)]`
  to each crate while it migrates ([db-v2](db-v2.md)).
- `Response::redirect` takes a `Redirect`; a response-v2 status is 200–599.

- **Web runner:** apps start with an allowlisted environment instead of the
  runner's whole environment, and listen on `127.0.0.1`. Verify web apps on
  staging before promoting; `WEB_ENV_PASSTHROUGH` widens the list
  (`*` restored the old behaviour for that release only and is refused
  since).
- **Platform-admin API keys expire** after `CUFFLINK_ADMIN_API_KEY_TTL_DAYS`
  (default 90), including existing keys, whose 90 days start at the first
  start of this release (rolling the image back does not stop the clock).
  Before rolling out, rotate long-lived admin keys, such as CI preview keys,
  with `cufflink auth keys rotate --admin`, or set the variable to `0` to
  keep them unbounded.
- **API key errors are specific:** an unknown key answers
  `401 {"error": "Invalid API key"}` and an expired one
  `401 {"error": "API key expired"}` (both were
  `Invalid or expired API key`). Telling them apart needs the secret, so
  neither reveals which keys exist.
- **Web runner operational routes** moved under `/_cufflink/` so an app's own
  paths reach it: readiness is `/_cufflink/ready`, and `/_cufflink/status`
  and `/_cufflink/metrics` need `Authorization: Bearer $WEB_STATUS_TOKEN`
  (not served without it). `/_cufflink/metrics` is new: earlier runners
  served no metrics ([catalogue](observability.md#web-runner)). `/health`
  is unchanged.
- **Invalid `?count=` or `?filter_mode=`** answers 400 (they were ignored):
  `?count=` and `?filter_mode=` on a list, unless the table has a column of
  that name, and `?filter_mode=` on a create, update or batch.
- `cufflink-fn`: `Auth` and `JobContext` derive `Default`; build them in
  tests with `..Default::default()` so later fields are not breaking.
- **CRUD constraint errors** answer 409 (a unique or exclusion violation, a
  referenced row, a serialisation conflict), 422 (an invalid reference on
  create or update, a check or not-null violation, a raised exception), 400
  (an invalid value) or 503 (a cancelled statement) with the same
  `{"error"}` body instead of an opaque 500, counted in
  `cufflink_crud_db_errors_total`. Delete still answers a JSON body.
- **A startup that can never succeed exits with an error** instead of
  running unready: rejected database credentials, a missing database or
  privilege, or applied migrations this binary contradicts. Orchestrators
  now restart (and surface) such a pod; `STARTUP_DEADLINE_SECS` optionally
  bounds a startup still waiting on a dependency.
- **Redeploying the same build heals a service whose module storage lost**:
  the upload stores it again (`"restored": true`).
- **Service calls** carry only their identity: a guest's `authorization`,
  `cookie`, `x-api-key` and forwarded client-address headers are dropped,
  and depth and budget apply to every `/svc` route, CRUD hooks included.
- A data route's `413` carries `connection: close`; a client still writing
  a larger body may see a reset instead ([HTTP layers](deployment.md#http-request-layers)).
- `CUFFLINK_WASM_LIMITS` is no longer read; set `CUFFLINK_POLICY_WASM_LIMITS`
  (the platform warns when the old name is set).
- **Custom routes** read their body only after the caller is authorized, with
  the same 4 MiB default and the same 413; an unauthenticated caller of a
  non-public route is refused before its body is read. The request and
  response JSON of a route using no R2 keyword is unchanged.
- Everything else is opt-in: strict routing, route limits, response v2,
  the error profile, event streams, typed routes, the `internal`, `api_key`
  and `scoped` postures, CRUD v2 (`?filter_mode=v2`, `?count=`, the
  `strict_filters` policy), `CUFFLINK_HTTP_PROFILE=hardened`, scoped tables,
  partner keys, `db-v2`, the cache, service calls, `TENANT_DB_POOLER`.

## Changes in v0.44.2

The packages the security scan reported as HIGH are upgraded in the published
images, or gone from them. The platform, the worker and the runners are
unchanged.

- **The Ubuntu packages are upgraded in the build.** `libc6`, `libc-bin`,
  `libc-gconv-modules-extra`, `login.defs` and `passwd` come from Ubuntu's
  archive as it stood at a fixed time, so two builds of one commit install the
  same versions of them.
- **`/usr/bin/pebble` is gone.** It is the Ubuntu base image's service
  manager. The images start their binary under `tini` and never ran it.
- **The web-runner image has no npm or npx.** The runner starts an app with
  `node` alone, and `next start` runs npm only to read an app's
  `next.config.ts` when the compiler package for its operating system is
  missing; a bundle the CLI packs never holds that file.
- **The web-runner image runs Node 24.24.0**, up from 24.22.1. Node 24.22.3
  and 24.24.0 are security releases. Node now comes from the official
  `node:24.24.0-slim` image, whose `node` is the one nodejs.org publishes;
  the rest of the image is still Ubuntu. `xz-utils`, which only unpacked
  Node's archive, is gone.
- CI builds the four images on a pull request too, checks that each one's
  binary runs, serves a Next.js app from the web-runner image, and scans
  them. A push to `main` publishes the web-runner image only after that
  passes.

**Upgrading (operators):** nothing to set. An app whose own code runs `npm`
or `npx` in the web runner needs an image that adds them
([Docker images](setup.md#docker-images)).

Crates: a patch release of the crate set, so the tagged commit publishes
every crate, each unchanged but for its version: cufflink-types,
cufflink-sdk-macros, cufflink-migrate, cufflink-pgcodec and cufflink 0.28.2,
cufflink-fn 0.44.2, cufflink-cli 0.35.2, cufflink-native 0.16.2,
cufflink-sql-parse 0.8.2, cufflink-nats 0.9.21 and cufflink-model 0.1.23.
`cufflink init` still scaffolds `cufflink = "0.28"` and
`cufflink-fn = "0.44"`.

Rolling a platform back from v0.44.2 to v0.44.1 needs nothing undone: the
two are the same platform, in images whose packages differ
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.44.1

- **A handler can tell an unreadable config value from an absent key.**
  `config::get` answers `None` both for a key that does not exist and for
  one whose value the platform could not read: its database did not answer,
  or a sealed value does not open. `config::try_get` answers
  `Result<Option<String>, ConfigError>`, with the failed read an `Err`, for a
  setting whose absence means something
  ([config module](wasm-guide.md#config-module)).
  - `config::get` is unchanged.
  - The host already answered the two differently, so a module that calls
    `try_get` imports nothing new, demands no platform feature and runs on
    the platforms already deployed.
  - In a test, `ConfigMap::fail(key)` makes a key's reads fail until the key
    is set or removed. `ConfigHost` gains `try_get` with a default, so an
    implementation of it still compiles.
- **The test host reads an empty config value as an absent key**, as the
  platform does: `config::get` answered `Some("")` there and `None` on the
  platform. A test that sets a key to `""` now sees what a deployed handler
  sees.

**Upgrading (operators):** nothing to set. The platform, the worker, the web
runner and the extension runner are unchanged, so a service that calls
`try_get` needs only cufflink-fn 0.44.1.

Crates: a patch release of the crate set, so the tagged commit publishes
every crate, each unchanged in its API but cufflink-fn, which only gains
items: cufflink-types, cufflink-sdk-macros, cufflink-migrate,
cufflink-pgcodec and cufflink 0.28.1, cufflink-fn 0.44.1, cufflink-cli
0.35.1, cufflink-native 0.16.1, cufflink-sql-parse 0.8.1, cufflink-nats
0.9.20 and cufflink-model 0.1.22. `cufflink init` still scaffolds
`cufflink = "0.28"` and `cufflink-fn = "0.44"`.

Rolling a platform back from v0.44.1 to v0.44.0 needs nothing undone: the
two are the same platform
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.44.0

- **Storage hand-off.** Under `storage_scope` `strict`, a service whose
  manifest names others in `storage: { handoff_from: [...] }` lets each of
  them upload, and only upload, under its
  `tenants/<tenant>/<service>/handoff/<sender>/` path, in a bucket the
  tenant's allowlist names, so one service can hand another a file with an
  event carrying only its key
  ([hand-off](wasm-guide.md#handing-a-file-to-another-service)).
  - A sender's download, head, presign, delete or image transform there is
    refused (`handoff_write_only`), as is a key under another sender's path
    (`handoff_wrong_sender`), any other key in the receiver's prefix
    (`handoff_outside_path`), a receiver that is not deployed and active or
    does not name the sender (`handoff_not_declared`) and another tenant's
    path (`handoff_foreign_tenant`). Every other key is refused as before
    (`key_outside_prefix`).
  - `legacy` scope, tenant buckets, the reserved checks and the receiver's
    own access are unchanged.
  - A manifest naming `storage` demands `storage_handoff`; one without it is
    byte for byte what it was. `handoff_from` names at most 16 services,
    each a service name, none twice and not the receiver; a web app or
    native service names none.
  - Every activation, status change and delete of a service now refreshes
    the tenant catalog, so a change of senders reaches every replica and
    worker on the change notice.

**Dependencies.**

- All four images are built on the current `rust:1.100.1-slim-bookworm`
  digest, the platform, worker and ext-runner on the current
  `debian:bookworm-slim`, and the web runner on `node:26.15.1-slim` (from
  26.15.0); `docker-compose.yml` pins the current digests of its images.

**Upgrading (operators):** nothing to set. A service hands another a file
only once the platform runs v0.44.0: deploy the receiver, built with
`cufflink` 0.28 and naming its senders, then the senders, which upload into
its hand-off path with any SDK. The receiver's hand-off
objects are its own to delete, and Cufflink storage cannot list a bucket, so
give the receiver's `handoff/` prefix a lifecycle rule that removes what is
never collected.

Crates: a minor release, as `ServiceManifest` gains the public field
`storage`, which breaks a struct literal, and cufflink-sdk-macros 0.28.0
emits it, so 0.28 and 0.27 crates cannot be mixed. cufflink-types 0.28.0,
with cufflink-migrate, cufflink-pgcodec, cufflink-sdk-macros and cufflink at
0.28.0 beside it; cufflink-cli 0.35.0, built on
them; cufflink-fn 0.44.0, cufflink-native 0.16.0 and cufflink-sql-parse
0.8.0, unchanged but exposing cufflink-types items in their public API;
cufflink-nats 0.9.19 and cufflink-model 0.1.21, unchanged.
`cufflink init` scaffolds `cufflink = "0.28"` and `cufflink-fn = "0.44"`.

Rolling a platform back from v0.44.0 to v0.43.1 drops every hand-off
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.43.1

- **A failed object-storage call is warned with the store's whole error.**
  A guest `storage::upload` or `head` that ends `not_configured`, `timeout`
  or `backend` logs one `WARN` line under target `cufflink::storage`, with
  its `op`, its `kind` and the store's whole error chain as `error`; the
  guest is still told only the outermost text. A denied or too-large call is
  the guest's own refusal and is counted, not warned.
- **Every guest object-storage call is counted.**
  `cufflink_host_storage_v2_total{op, result}` counted only `upload` and
  `head`. It now also counts `download`, `delete`, `presign_upload` and
  `presign_download` with the same results, so an alert on the counter sees a
  failed download or delete
  ([metrics](observability.md#metrics)).
  - A download of a missing object is `not_found`, and one past the
    response cap or the run's memory budget `too_large`. Each object of a
    `download_many` counts as one `download`: a batch the fan-out cap
    refuses counts each of its objects as `too_large`, and the objects a
    batch had not read when it ended count as `too_large` for a size
    refusal, `timeout` for a deadline and `backend` for a result the
    platform could not write, with one warn line for the batch when a
    deadline or an unwritten result ended it.
  - These calls warn as an upload or head does. Their store and deadline
    failures were `ERROR` lines prefixed `[wasm] s3_*`; they are now `WARN`
    lines under `cufflink::storage`. A failed object of a `download_many`,
    which logged nothing, now logs one too. A `download_many` whose items
    cannot be parsed still logs `[wasm] s3_download_many: bad input` as an
    `ERROR`.
  - What the guest is answered is unchanged.
  - A call whose arguments the platform could not read from the guest or
    hold, a streamed object response and the image transforms are not
    counted.
- **The platform caps glibc's allocator arenas at two.** On glibc every new
  thread gets an arena of its own, up to eight per core, and memory freed in
  one is reused only by the threads allocating there. A burst of deploys or
  requests over many blocking threads therefore left the process's resident
  memory higher after each burst, until a container limit ended it. The
  platform and the worker now set `M_ARENA_MAX` to 2 before any runtime thread
  starts, in every budget mode. `MALLOC_ARENA_MAX`, or
  `glibc.malloc.arena_max` in `GLIBC_TUNABLES`, overrides it: set at all,
  whatever its value, even an empty one, it is the operator's, and glibc
  interprets it, as with `MALLOC_MMAP_THRESHOLD_`. A `GLIBC_TUNABLES` entry
  counts for either setting only when it names exactly its tunable: the
  `M_MMAP_THRESHOLD` check, which counted any entry containing the
  tunable's name, now uses the same exact match. The never-seen
  `mallopt(M_MMAP_THRESHOLD) was refused` warn is gone, as glibc accepts both
  values. The trade-off is that more threads share each arena's lock
  ([two allocator arenas](deployment.md#guest-memory-budget)).

**Security.**

- The lockfile takes wasmtime 36.0.25, patched for RUSTSEC-2026-0691 (a
  nested Wasm entry on an async fiber got a fresh stack limit, so a guest
  could abort the host) and RUSTSEC-2026-0693 (a collection on another
  thread could miss Wasm stack roots and corrupt the GC heap, panicking the
  host). The platform's engine runs core modules synchronously, with
  neither the component model nor GC, so neither path is reachable; its
  images take the patched release, and `cargo audit` passes again.

**Dependencies.**

- The web runner's image is built on the current `node:26.15.0-slim`
  digest, and `docker-compose.yml` pins the current digests of its images
  (Prometheus 3.17, Grafana 13.4, the OpenTelemetry collector 0.167), now
  Tempo's and Loki's too (2.10 and 3.7).

**Upgrading (operators):** nothing to set. An install that already sets
`MALLOC_ARENA_MAX` keeps its own value. Alerts on
`cufflink_host_storage_v2_total` that filter on `op` should add the new ops,
and an alert on the old `[wasm] s3_*` error lines for store or deadline
failures should move to the counter or to `WARN` lines under target
`cufflink::storage`.

Crates: a patch release of the crate set, so the tagged commit publishes
every crate, each unchanged in its API: cufflink-types,
cufflink-sdk-macros, cufflink-migrate, cufflink-pgcodec and cufflink
0.27.1, cufflink-fn 0.43.1, cufflink-cli 0.34.1, cufflink-native 0.15.1,
cufflink-sql-parse 0.7.1, cufflink-nats 0.9.18 and cufflink-model 0.1.20.
`cufflink init` still scaffolds `cufflink = "0.27"` and
`cufflink-fn = "0.43"`.

Rolling a platform back from v0.43.1 to v0.43.0 needs nothing undone: the
platform has no migration and the guest is answered as before
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.43.0

- **The CLI packs a web app's bundle itself.** `cufflink deploy` in a web
  project no longer runs the host's `tar czfh`: it writes the archive in
  process, with one entry order, no owners and one modification time
  (`SOURCE_DATE_EPOCH` when set), so the same tree packed with one time by
  one CLI version gives one SHA-256 on every host
  ([web releases](deployment.md#web-releases)). Apart from the caches and
  links below, the archive holds the directories, files, contents and
  executable bits it held before. What differs:
  - **Modes** are `0755` for directories and executable files and `0644`
    for every other file, rather than each file's own;
  - **owners** are 0 with no names, and **every entry carries one time**;
  - outside `.next`, a file whose content and mode an earlier path already
    holds is a hard link to that path, so a package that pnpm links into
    many places, or that its store holds once for many packages, is
    packed once, as the host's tar packed a file with more than one link.
    This also links identical files the host's tar stored twice; under
    `.next`, which `next start` writes into, and for empty files, only
    paths that resolve, through symbolic links, to one real path are
    linked;
  - **every `node_modules/.cache`** is left out, at any depth, as every
    `.next/cache` already was. Nothing reads either at run time;
  - **a link that leads nowhere, or back to a directory it is under**, is
    left out with a warning naming it, where bsdtar stored it as a link
    and GNU tar failed on a link to nothing; a link that cannot be read
    through for any other reason, such as a denied permission, is
    refused;
  - a socket, a FIFO or a device in the app is refused with its path, and
    a tree without `.next/BUILD_ID` or `node_modules/next` is refused
    before upload rather than by the runner;
  - an archive above the platform's 250 MiB upload limit is refused as it
    is packed, before anything is sent;
  - a `SOURCE_DATE_EPOCH` that is not a non-negative whole number is
    refused before the app is reserved or built.

- **Web apps are bundled.** `cufflink build --bundle <file> --env <env>`
  in a web project runs the checks, builds the app and writes the archive
  the platform stores, sending nothing and needing no platform
  credential; `cufflink deploy --bundle <file>` releases that file with no
  build ([web apps](deployment.md#web-apps)). The archive's first entry is
  its record, `.cufflink/bundle.json`, in every web archive the CLI
  writes, a deploy from source's included.
  - **`[web].build_env`** in `Cufflink.toml` names the values a web build
    is given. Absent, a build is given every value as before. The bundle
    records the names and one digest of names and values, and `deploy
    --bundle` refuses a bundle whose digest is not the target
    environment's, computed from `Cufflink.toml` alone, before anything is
    sent. An older CLI ignores the table.
  - **`CUFFLINK_COMMIT_HASH`** is given to every web build: the commit the
    bundle records.
  - A shell's `NEXT_PUBLIC_*` variable that is not one of the build's
    values is warned of, and its name, never its value, is recorded.
  - **`cufflink build` takes `--skip-script`**, as `deploy` does, and the
    record says which checks ran and which were skipped.
  - **A deploy from source runs its checks first.** `typecheck`, `lint`
    and `test` run before the platform is asked anything, `/api/version`
    included; before, they ran after it. A failing check still reserves
    nothing and syncs no config.
  - **A deploy from source reads the platform's configs or stops.** A read
    that fails is no longer a build with only the local values, and a
    secret, answered as `***`, is no longer handed to the build.
  - **`--skip-script` with `--bundle` is a usage error** (exit 2, from
    clap) for a bundle of either kind; a WASM bundle's exited 1 before.
  - **`--plan`, `--allow-destructive`, `--accept-drift` and `--purge` are
    refused for a web app** (exit 1, before anything is sent), from source
    or from a bundle: a web app has no schema, `--plan` used to release
    it, and the others were ignored. A script that passes them to every
    deploy passes them to its services alone.
  - **`deploy --bundle` refuses a file above the platform's 250 MiB body
    limit before reading it**, for a bundle of either kind.
  - **`build --bundle` refuses a path under what the archive packs**
    (`.next`, `node_modules`, `public` or `package.json`), before any check
    runs.
  - **A web bundle without `.next/BUILD_ID`, or with its record twice, is
    refused** by `deploy --bundle` before anything is sent.
  - A failed build or config sync inside a web deploy says `nothing was
    released` and the version that still runs, then its own words; the
    `the build failed;` prefix is gone.
  - A web bundle's SHA-256 depends on the CLI version and the toolchain the
    record names, so after a CLI upgrade the first deploy of an unchanged
    tree releases a new version rather than skipping.
  - A web bundle cannot be deployed by a CLI before v0.43.0 (`it is not a
    bundle`).

  The platform and the web runner are unchanged.

**Security.**

- The lockfile takes serde_json 1.0.157, patched for RUSTSEC-2026-0649
  and RUSTSEC-2026-0650. Under 0649, deserializing a `RawValue` from a
  `serde_json::Map` that holds untrusted data could yield content that is
  not a single valid JSON value. Under 0650, parsing a `Value` from
  untrusted input could exhaust the stack through a crafted `RawValue`,
  bypassing the 128-level nesting limit.

**Dependencies.**

- The images are built on the current `rust:1.100.1-slim-bookworm`,
  `ubuntu:26.04` and `node:26.14.0-slim` digests, and `docker-compose.yml`
  pins the current digests of its images.

Crates: a minor release for the new CLI features, so the crate set moves
minor as it did at v0.42.0. cufflink-cli 0.34.0, which packs web bundles
itself and gains `build --bundle` for web apps; cufflink-types 0.27.0,
which gains `ARTIFACT_BODY_LIMIT`, with cufflink-migrate,
cufflink-pgcodec, cufflink-sdk-macros and cufflink at 0.27.0 beside it;
cufflink-fn 0.43.0, cufflink-native 0.15.0 and cufflink-sql-parse 0.7.0,
unchanged but exposing cufflink-types items in their public API;
cufflink-nats 0.9.17 and cufflink-model 0.1.19, unchanged. `cufflink init`
scaffolds `cufflink = "0.27"` and `cufflink-fn = "0.43"`.

Rolling a platform back from v0.43.0 to v0.42.0 needs nothing undone: the
platform has no migration and reads the same values
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.42.0

Every run of a handler leaves one structured record, its run event, with
the same fields on its root span, and one request id follows a request
from its first hop to its last consumer ([run events](observability.md#run-events),
[the request id](observability.md#the-request-id)). A guest built with
`cufflink-fn`'s `wide-events` feature adds fields of its own, on a platform
that advertises `wide_events`
([features](#features-added-in-v0420), [wide events](wasm-guide.md#wide-events)).
Neither the platform database nor a tenant's gains a migration. Every
metric keeps its name, labels and values, and one counter is added,
`cufflink_guest_event_fields_dropped_total`.

- **One record per run.** A request under `/svc` (`_meta/health`
  excepted), a message its handler ran, a schedule fire, a worker's job, a
  failed or stopped reduction and an `on_migrate` hook each end in one log
  record of target `cufflink::run`, `cufflink_event="run"` in Loki. It
  carries the scope, the route and status or the subject and delivery, the
  duration, the outcome (`ok`, `refused`, `failed` or `cancelled`, in
  `cufflink_outcome`), the error's class (`error_type`), the request id,
  the verified caller, the run's tallies and the deployment's commit. It
  is logged at `info`, or at `error` when the run failed. A service whose
  CRUD requests logged nothing before writes one record, about 1.2 KiB over
  OTLP, for each request. A schedule run whose guest calls `event::idle()`
  writes none when it ends `ok`, logged no warning or error and had none of
  its fields dropped; any other idle run, one that fails included, still
  writes its record, with `cufflink_idle`.
- **Removed lines.** Five lines are no longer logged. A query or an alert
  on one of them stops matching; each has a replacement on the run's
  record:

  | Removed line | Read instead |
  |--------------|--------------|
  | `Executing WASM handler '<h>'`, of a custom route | `{service_name="<service>"} \| cufflink_event="run" \| cufflink_handler="<h>"` |
  | `Executing WASM <kind> handler '<h>'` and `WASM <kind> handler '<h>' completed: <preview>`, of a subscription message and an inline fire | the same query. The answer's preview (`response_preview`) is not recorded: the record holds the status the guest answered, `cufflink_answered_status` |
  | `Schedule '<name>' failed: <reason>` | `{service_name="<service>"} \| cufflink_event="run" \| cufflink_outcome="failed" \| cufflink_schedule_name="<name>"` |
  | `Subscription handler error for <subject>: <reason>` | `{service_name="<service>"} \| cufflink_event="run" \| cufflink_outcome="failed" \| messaging_destination_name="<subject>"` |
  | `A fire's job is enqueued` | the job's record on the worker, which carries `cufflink_schedule_name` and `cufflink_job_id` |

  A failed record's reason is `error_type` and `cufflink_error_message`.
  tower-http's `response failed` line is no longer logged for a 5xx under
  `/svc` that leaves a record, whose `failed` record carries the same
  status and duration. It is still logged outside `/svc` and for
  `_meta/health` ([stdout](observability.md#stdout)).
- **`RUST_LOG`.** A guest's lines move from the target
  `cufflink_platform::wasm_runtime::host::log` to `cufflink::guest`: a
  directive naming the old target no longer matches them. The platform's
  default filter names `cufflink::guest=debug`, so a guest's debug lines
  are kept as before. `cufflink::run=off` turns the run records off and
  keeps the span attributes.
- **Spans.** A request span gains `http.request.method` (`_OTHER` for a
  method outside the known ones) and `http.route`, and carries
  `http.response.status_code` once. Its `http.method` is **deprecated**: it
  is kept in this release and removed in the next minor release, so move a
  TraceQL query or alert from `span.http.method` to
  `span.http.request.method` now. `url.path` stays. The canonical
  dashboards name neither. The run's root span carries every attribute of
  its record, every span and record under a run carries `request.id`, and
  the `db.v2.*` spans gain `db.system.name`, `db.operation.name`,
  `db.response.returned_rows` for a read and `error.type` on a failure.
- **The inbound request id.** An incoming `X-Request-Id` is kept only when
  it is 1 to 64 bytes of `A-Z`, `a-z`, `0-9`, `.`, `_`, `:` and `-`; any
  other value, which was kept before, is replaced by a new UUID, and the
  response echoes the new id. `CUFFLINK_REQUEST_ID_INBOUND=mint` (default
  `keep`) mints an id for every request but an authentic service call's,
  for a platform that faces clients with no edge setting one
  ([the request id](observability.md#the-request-id)).
- **The outbound request id.** Every message the platform publishes, and
  every outbox row it writes, carries `X-Request-Id` beside `traceparent`:
  a consumer or a recorded transcript that compares a message's headers
  exactly sees one more header, as it already sees `Nats-Msg-Id`. A
  guest's own `X-Request-Id` is dropped from its publishes and service
  calls and kept on its fetches. A guest that enqueues outbox rows in its
  own transaction passes `event::run_headers()` as their headers to carry
  the id ([wide events](wasm-guide.md#wide-events)). A message from an older
  platform, or a row written before the upgrade, carries none, and its
  consumer mints one.
- **The resource** gains `service.instance.id`, the host's name
  (`HOSTNAME`). Loki's own defaults make it a stream label; the canonical
  `loki-config.yaml` keeps it structured metadata, and a Loki of your own
  should too ([the process](observability.md#the-process)).
- **The caller's claims.** A manifest may name, in `observability.claims`,
  up to 8 token claims a run records as `cufflink.claim.<name>`; the
  `service!` macro and the deploy refuse a claim that identifies a person
  ([what a run records of its caller](building-on-cufflink.md#what-a-run-records-of-its-caller)).
  A manifest without `observability` is byte for byte what it was, and so
  is its hash.
- **The canonical dashboards.** Tenant services gains the panel "Runs",
  the tenant's failed and refused runs a second by service and outcome,
  read from the run records ([dashboards](observability.md#dashboards)).
  A deployment that vendors `infra/monitoring/` takes it with the release's
  copy.

**Upgrading (operators):** upgrade every worker with the platform, before
any module built with `wide-events` is deployed: a worker links the host
functions of its own release and the deploy check reads only the
platform's features, so an older worker cannot instantiate such a module,
emits no job records and ignores `X-Request-Id`. Before upgrading, move
every query and alert on the five removed lines to the run records, rename
`cufflink_platform::wasm_runtime::host::log` to `cufflink::guest` in every
`RUST_LOG`, and check that the ids an edge in front of the platform sets
are well formed, or they will be replaced. Move TraceQL on request spans
from `span.http.method` to `span.http.request.method` before the minor
release after this one removes it; the `http.fetch` spans of a guest's
fetches keep `http.method`.

**Security.**

- The lockfile takes rand 0.8.6 and 0.9.3, patched for
  GHSA-cq8v-f236-94qc (low severity). No workspace crate depends on rand
  directly: 0.8 reaches it through async-nats (`nkeys`, `nuid`,
  `tokio-websockets`) and `sqlx-postgres`, 0.9 through `governor`,
  `metrics-util`, `opentelemetry_sdk` and `rav1e`.

Crates: a minor release for the new feature, so the crate set moves minor
as it did at v0.41.0. cufflink-types 0.26.0, which gains the `event`
module, `features::WIDE_EVENTS` and the manifest's `observability`, with
cufflink-migrate, cufflink-pgcodec, cufflink-sdk-macros (whose `service!`
accepts `observability`) and cufflink at 0.26.0 beside it; cufflink-fn
0.42.0, which gains `wide-events`; cufflink-cli 0.33.0, whose `cufflink dev
up` stack keeps a guest's debug lines under `cufflink::guest`;
cufflink-native 0.14.0 and cufflink-sql-parse 0.6.0, unchanged but
exposing cufflink-types items in their public API; cufflink-nats 0.9.16
and cufflink-model 0.1.18, unchanged. `cufflink init` scaffolds `cufflink
= "0.26"` and `cufflink-fn = "0.42"`. A CLI of an earlier release deploys
a manifest naming `observability` as well: it sends the manifest as the
service emits it.

Rolling a platform back from v0.42.0 to v0.41.3 needs every
service built with `wide-events` rolled back first
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.41.3

- **A web runner can run without NATS.** `WEB_EVENTS` (`on` or `off`,
  default `on`) chooses how a web runner learns of a release. On, it
  subscribes to `deploy.web` and `undeploy.web` as before. Off, it makes no
  NATS connection, uses no `NATS_*` setting (each one set beside it is
  logged as ignored; a `NATS_PASSWORD_FILE` or `NATS_NKEY_SEED_FILE` is
  still read at start, as every secret file is) and converges by its
  reconcile alone, so a runner on a network with no route to NATS no longer
  retries a connection forever. The runner logs its mode as it starts
  (`events="on"` or `events="off"`), and `/_cufflink/ready` does not wait
  for a deploy listener it does not have
  ([without NATS](deployment.md#web-runner)).
- **What a runner with events off gives up** is what only an event does:
  - a release or a rollback lands within one `WEB_RECONCILE_SECS` (default
    30) instead of at once;
  - **a deleted app is not stopped**: its processes keep serving until the
    runner restarts. A [tenant-scoped](deployment.md#tenant-scoped-web-runner)
    runner still stops every app of its tenant once the tenant is deleted,
    since the platform then refuses its key; a shared runner keeps a deleted
    tenant's apps too, as it does with events on;
  - a version whose bundle records no hash is never switched to, and a
    bundle whose new process failed its health check is tried again only
    once the app's current bundle changes;
  - a host the runner found no deployment for is remembered as unknown for
    up to 10 s, so an app's first requests after its first release can
    still answer 404 for that long.
- The on/off parser the platform uses for `WASM_WAIT_RELEASE` is now shared
  with the web runner; it accepts exactly what it did.
- A telemetry test no longer depends on the order the tests run in.
- The local stack's `docker-compose.yml` keeps Postgres 18, whose data
  directories it already holds; CI's service containers run Postgres 19.

**Upgrading (operators):** nothing changes until a runner sets
`WEB_EVENTS=off`. Set it only on a web runner with no route to NATS, and
give that runner a network that reaches `PLATFORM_URL` alone
([network](deployment.md#tenant-scoped-web-runner)). A runner that reaches
NATS keeps the default: it applies releases, rollbacks and undeploys at
once. Upgrade the runner before setting the variable: an older runner
ignores `WEB_EVENTS` and keeps connecting to NATS. To retire the runner's
NATS user, unset its `NATS_*` settings first: a `NATS_PASSWORD_FILE` or
`NATS_NKEY_SEED_FILE` is still read at start, and one naming a file that
cannot be read stops the runner from starting. `WEB_RECONCILE_SECS` (or
`WEB_POLL_SECS`) of `0` is refused at startup, as before, so a runner with
events off always reconciles.

Crates: a patch release of every published crate, none of which changes.
cufflink-types, cufflink-migrate, cufflink-pgcodec, cufflink-sdk-macros
and cufflink 0.25.3, cufflink-fn 0.41.3, cufflink-cli 0.32.3,
cufflink-nats 0.9.15, cufflink-native 0.13.3, cufflink-model 0.1.17 and
cufflink-sql-parse 0.5.3 are bumped so the tagged commit publishes them.
`cufflink init` still scaffolds `cufflink = "0.25"` and `cufflink-fn =
"0.41"`.

Rolling a platform back from v0.41.3 to v0.41.2 needs nothing undone
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.41.2

- **A task that runs as long as its binary starts no trace.** The
  platform's, worker's and runners' loops (change listeners, the consumer
  reconciler, schedulers, relays, the deploy fan-out, event streams, a
  child's supervisor) used to run under one span each for the life of the
  process, so the lines they logged carried a trace that grew without end
  and was never exported whole. They now run under a root span of the
  target `cufflink::untraced`, which no exporter receives, and a line they
  log outside other work carries no trace id
  ([tasks that run as long as their binary](observability.md#tasks-that-run-as-long-as-their-binary)).
- **What those loops do is traced as its own unit of work.** A reload a
  change notification brings, what the consumer reconciler does or fails to
  do for a service, a deploy-ready message, a web runner's deploy and
  undeploy events, an extension runner's pass that acts or fails, and an
  event stream closed on overflow are each a root span; a pass that finds
  nothing to do exports none. A failure is logged in its span and marks it
  as an error. Every trace id a line carries now names spans that are
  exported.
- **A message an event stream's reducer handles starts a trace of its own**
  and links to the publisher's trace, rather than continuing it, so a
  message many open streams reduce no longer adds a span to its publisher's
  trace for each stream. The `sse_event` span covers the reducer alone, not
  the delivery to the client, and a reducer that fails or answers a state
  over its limit marks it as an error.
- **`RUST_LOG`.** These tasks used to run under spans of the target
  `cufflink_shutdown`. A directive naming `cufflink_shutdown` no longer
  matches them; name `cufflink::untraced` instead.
- The images are built on the current `rust:1.100.0-slim-bookworm` and
  `debian:bookworm-slim` digests.
- **Wasmtime 36.0.24.** The engine moves from 36.0.21 to 36.0.24, which
  fixes RUSTSEC-2026-0633, 0634, 0637, 0638, 0639, 0640, 0642, 0646 and
  0648 (Cranelift offsets, fuel accounting, Spectre guards on bulk memory
  operations, stack limits on re-entry, component instantiation).
- **RUSTSEC-2026-0620 is ignored by `cargo audit`.** It concerns
  curve25519-dalek's AVX-512 backend, which reaches the workspace only
  through async-nats's `nkeys` 0.4 and, in curve25519-dalek 4.x, is compiled
  only on a nightly compiler; every binary and image is built on stable.
  `.cargo/audit.toml` says why, and the entry comes out once an async-nats
  release takes `nkeys` 0.5 or newer.

Crates: a patch release of every published crate, none of which changes.
cufflink-types, cufflink-migrate, cufflink-pgcodec, cufflink-sdk-macros
and cufflink 0.25.2, cufflink-fn 0.41.2, cufflink-cli 0.32.2,
cufflink-nats 0.9.14, cufflink-native 0.13.2, cufflink-model 0.1.16 and
cufflink-sql-parse 0.5.2 are bumped so the tagged commit publishes them.
`cufflink init` still scaffolds `cufflink = "0.25"` and `cufflink-fn =
"0.41"`.

Rolling a platform back from v0.41.2 to v0.41.1 needs nothing undone
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.41.1

- **Stream claims by prefix.** An administrator may claim `CATALOG_*`,
  which admits the streams the tenant's services declare under it
  ([claiming streams by prefix](subscriptions.md#claiming-streams-by-prefix)).
  Setting one checks the live streams under it and answers 503 while
  JetStream cannot be reached. A deploy reads the declared streams from the
  platform database while its tenant holds a prefix; tenants without one see
  no change. An older platform refuses `CATALOG_*` as an invalid stream
  name, and the deploy credential still cannot write claims.
- **Rolling back below v0.41.1 with a prefix claimed.** An older platform
  reads `CATALOG_*` as a stream named so, which admits nothing: a subscriber
  held through it is refused at its next deploy, and the older platform
  does not hold other tenants' names clear of the stem. Before rolling any
  replica back, replace each prefix with the names of the streams it admits
  (`cufflink tenants nats-claims show <slug>` lists the claims, and the
  tenant's manifests their streams).

Crates: a patch release of every published crate, of which only
`cufflink-cli` changes, in the help of `nats-claims set --stream`.
cufflink-types, cufflink-migrate, cufflink-pgcodec, cufflink-sdk-macros
and cufflink 0.25.1, cufflink-fn 0.41.1, cufflink-cli 0.32.1,
cufflink-nats 0.9.13, cufflink-native 0.13.1, cufflink-model 0.1.15 and
cufflink-sql-parse 0.5.1 are bumped so the tagged commit publishes them.
`cufflink init` still scaffolds `cufflink = "0.25"` and `cufflink-fn =
"0.41"`.

Rolling a platform back from v0.41.1 to v0.41.0 needs each stream prefix
replaced with the names it admits first
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.41.0

A service can declare its database role, and its first deploy binds it
with the deploy key alone ([declaring a role](db-roles-and-secrets.md#declaring-a-role-with-the-service)).
Migration `V11` adds `service_db_roles.declared` and a unique index on
`service_db_roles.role_name`. Roll out platforms first, then CLIs, then set
`declared_roles`.

- **Before upgrading**, check that no role is bound twice; the migration
  fails naming the roles, and the platform does not start, while one is:

  ```sql
  SELECT role_name FROM service_db_roles GROUP BY 1 HAVING count(*) > 1
  ```

- **The first-version gate (a change of behaviour).** Under
  `db_roles: enforce`, the first deploy of a service with no verified role
  is refused (422) with what it lacks, where it used to be activated and
  answer 503 to every request. A redeploy of a running service is never
  refused this way, and a service recorded by a refused first deploy no
  longer stops its tenant from moving to `enforce`. Such a service, active
  and never run, may be deployed `--inactive`.
- **The ordering rule for `declared_roles`.** A replica older than v0.41.0
  reads a `db_roles` config holding it as the default config, losing
  `readers` and `login_pool_max`. Set it only once every platform, worker,
  web-runner and ext-runner replica runs v0.41.0, and remove it from every
  tenant before rolling any replica back below v0.41.0. An entry is a role
  name or a stem of at least three characters followed by `*`, and admits
  no `svc_`, `pg_` or `postgres` name.
- **During a rolling upgrade**, a `db-role set` served by a replica older
  than v0.41.0 over a declared binding writes the administrator's role but
  leaves `declared` true, so the binding still reads as declared. Run
  `db-role set` again once every replica runs v0.41.0.
- **A declared role must log in with a password.** `pg_hba.conf` admits it
  from the platform's hosts with password authentication, since the
  platform proves the password by logging in as the role.
- **Retiring a role the platform did not make.** Deleting a service bound
  by an administrator, or replacing that binding with another role, now
  revokes what the platform granted the role: `USAGE` on `_cufflink` and
  `EXECUTE` on the outbox functions, with its mapping to the service. The
  `REVOKE` also takes away such grants that a superuser made to the role by
  hand. A platform-made role that a binding of another role replaces is
  made `NOLOGIN`, as on deletion.
- **Outbox mappings.** Granting a role the outbox no longer removes the
  mapping of the role bound before; that is removed once the new role is
  written as the binding, so a binding refused on the way keeps the
  service enqueueing as it did.
- **A login probe** that authenticates and is then refused
  (`insufficient_privilege`) proves the password, and the verification
  judges `database_connect` on its own.
- **CLI.** Declarations need a CLI of v0.41.0 or later; an older one ignores
  `[environments.<env>.db_role]` and sends nothing, a rotated password
  included. Pin the CLI in CI wherever a declaration is used.

**Rollout order.** Upgrade every platform, worker, web-runner and
ext-runner replica first, then the CLIs that deploy declaring services,
and only then set `declared_roles` on a tenant.

Crates: a minor release for the new feature and the CLI's declarations,
so the crate set moves minor as it did at v0.40.0. cufflink-types 0.25.0,
which gains `features::DB_ROLE_DECLARATIONS`, and cufflink-pgcodec 0.25.0,
which gains `REACH_OF_THE_ROLE`, with cufflink-migrate,
cufflink-sdk-macros and cufflink at 0.25.0 beside them; cufflink-fn
0.41.0; cufflink-cli 0.32.0, which sends the role that
`[environments.<env>.db_role]` declares; cufflink-native 0.13.0 and
cufflink-sql-parse 0.5.0, unchanged but exposing cufflink-types items in
their public API; cufflink-nats 0.9.12 and cufflink-model 0.1.14,
unchanged. `cufflink init` scaffolds `cufflink = "0.25"` and `cufflink-fn
= "0.41"`.

Rolling a platform back from v0.41.0 to v0.40.6 needs `declared_roles`
removed from every tenant first
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.40.6

The platform streams the single web upload into object storage as it
arrives. No new feature, route, answer or setting, and no migration; the
CLI is unchanged, and a CLI of v0.40.5 uploads to this platform as to the
last. A service built for v0.40.5 deploys and runs on this platform
unchanged.

- `PUT /api/services/{id}/web/artifacts/{sha256}` hands the body to the
  store as it arrives, through the multipart upload the assembly of parts
  already uses (the storage trait's `upload_stream`), and hashes it on the way.
  Until v0.40.5 the platform received the whole body, then hashed it, then
  wrote it: the receive and the write added up. Now they overlap, so an
  upload takes about the longer of the two.
- The bundle is stored only when its bytes are its hash: the hash is
  checked, and an empty body refused, after the last byte and before the
  upload completes. A body that is not its hash (`422`), an empty one
  (`400`), a client that disconnects or a body that breaks off (`400`), a
  body past the 250 MiB limit (`413`) and a failed write (`500`) abort the
  multipart upload, and nothing is stored at the bundle's key. The limit
  holds while the body streams, for a body of no declared length too; a
  declared length above it is refused before a byte is read, with the
  `413` the platform answered before.
- The platform holds a few parts of the bundle, not the bundle: one
  multipart threshold of it (32 MiB), the part being filled and the parts
  in flight, where it held up to about twice the bundle.
- A bundle already stored at the request's declared size is read through
  for its hash and not written again (`"stored": "present"`), as before. A
  body sent with no declared length (chunked) is written again, its bytes
  verified, and answered `"uploaded"`; the CLI always declares the length.
- A refusal that needs no body, a malformed hash (`400`) or a service of
  another mode (`409`), and a failed write (`500`), are answered without
  reading the rest of the body; a client still sending may see its
  connection closed before it reads the answer. Refusals of the body
  itself keep the plain-text answers of earlier releases.
- A stalled part is cut short and sent again, and so is a stalled
  completion, as for every multipart write
  ([stalled storage requests](observability.md#stalled-storage-requests)).
- `Web bundle uploaded` gains `receive_ms` and `store_ms` for the single
  upload, and a failed one logs `Web bundle not stored`
  ([web uploads](observability.md#web-uploads)).

Crates: a patch release of every published crate, none of which changes;
only the platform does. cufflink-types, cufflink-migrate,
cufflink-pgcodec, cufflink-sdk-macros and cufflink 0.24.6, cufflink-fn
0.40.6, cufflink-cli 0.31.6, cufflink-nats 0.9.11, cufflink-native 0.12.6,
cufflink-model 0.1.13 and cufflink-sql-parse 0.4.6 are bumped so the
tagged commit publishes them. `cufflink init` still scaffolds `cufflink = "0.24"` and
`cufflink-fn = "0.40"`.

Rolling a platform back from v0.40.6 to v0.40.5 needs nothing undone
([rolling a platform back](#rolling-a-platform-back)): a bundle streamed
into storage reads back as any other, and v0.40.5 receives the single
upload whole again before it writes it.

## Changes in v0.40.5

The CLI sends a web bundle in one request first, and in parts only when
that request gets no answer. No platform change and no new feature: the
single upload (`PUT /api/services/{id}/web/artifacts/{sha256}`) is the one
every platform since v0.38.0 answers, and a CLI of this release deploys to
a platform of v0.40.0 to v0.40.4 as to this one. A service built for
v0.40.4 deploys and runs on this platform unchanged. There is no migration
and no new setting.

- A bundle above 32 MiB on a platform with `web_bundle_parts` goes up in
  one request, which the platform receives whole, hashes and stores once.
  From v0.40.0 to v0.40.4 such a bundle went in parts at once, and its
  assembly read every part back from the store for the bundle's hash, then
  streamed or copied the parts into the bundle: on a store whose reads and
  copies are slow, the assembly took longer than the whole upload in one
  request.
- When the one request gets no answer (the CLI's 120 s request timeout, or
  a refused or dropped connection), the CLI prints
  `Uploading bundle 3f9a1c2b4d5e: no answer after 120.0 s; sending it in
  parts` and sends the bundle in parts as before. A link too slow for one
  request costs that one attempt first, and the upload's summary names it:
  `Sent 156.0 MB in 310.3 s (0.5 MB/s): unanswered 120.0 s, parts 183.6 s,
  assembly 6.7 s`. A bundle the request stored although its answer was
  lost is answered `present` by the assembly, and no part is sent.
- An answer to the one request is final: a refusal, such as a `413` above
  the platform's body limit or a `500` from its store, stops the upload in
  the platform's words, and no part is sent. So does an answer from a proxy
  in front of the platform, such as a gateway's `502` or `504`, which the
  parts of v0.40.0 to v0.40.4 got through: such a proxy needs a body limit
  of at least the bundle's size, and a timeout above the CLI's 120 s, on
  the artifact route.
- The platform holds the bundle in memory while it stores it, as the
  single upload always has, up to the 250 MiB body limit.

Crates: a patch release of every published crate, of which only
`cufflink-cli` changes. cufflink-types, cufflink-migrate,
cufflink-pgcodec, cufflink-sdk-macros and cufflink 0.24.5, cufflink-fn
0.40.5, cufflink-cli 0.31.5, cufflink-nats 0.9.10, cufflink-native
0.12.5, cufflink-model 0.1.12 and cufflink-sql-parse 0.4.5 are bumped so
the tagged commit publishes them. `cufflink init` still scaffolds
`cufflink = "0.24"` and `cufflink-fn = "0.40"`.

Rolling a platform back from v0.40.5 to v0.40.4 needs nothing undone
([rolling a platform back](#rolling-a-platform-back)): the platform does
not change. A CLI rolled back to 0.31.4 sends a bundle above 32 MiB to a
platform with `web_bundle_parts` in parts at once again.

## Changes in v0.40.4

A web bundle assembled by copying its parts inside S3 is stored by a strict
S3-compatible store too, a copy is no longer cut short at the stall
timeout, and a failed assembly says why. No new feature. A service built
for v0.40.3 deploys and runs on this platform unchanged, and a CLI of this
release deploys to a v0.40.3 platform as a v0.40.3 CLI does. There is no
migration. New environment variable: `OBJECT_STORE_COPY_TIMEOUT_SECS`, not
set by default, which only the platform's copies use; the platform, the
worker and the web runner all warn at startup when it is set not below the
request timeout and `OBJECT_STORE_STALL_ATTEMPTS` is above 1
([setup](setup.md)).

- Each UploadPartCopy request names its empty body's length
  (`Content-Length: 0`). v0.40.3 sent none, and a strict S3-compatible
  store (Ceph RGW) answers such a copy `411 Length Required`
  (`MissingContentLength`), so every copied assembly on it failed.
- A part copied inside the store is no longer cut short at the stall
  timeout, a measure of bytes in flight: a copy sends no bytes, and its
  time is the store's. It is sent once and waits up to
  `OBJECT_STORE_REQUEST_TIMEOUT_SECS`, which must exceed the store's
  slowest copy (about 60 s on a strict S3-compatible store, so raise it
  above the request timeout's default of 30 s there, and
  `OBJECT_STORE_RETRY_TIMEOUT_SECS` to at least it); a copy the
  store answers `5xx` is still sent again after a pause. On a strict
  S3-compatible store a copy that is slow stays slow when sent again, so
  cutting it only adds the time cut.
  `OBJECT_STORE_COPY_TIMEOUT_SECS`, not set by default, cuts a copy after
  that long and sends it again, at most `OBJECT_STORE_STALL_ATTEMPTS`
  times, the last bounded by the request timeout, for a store that
  answers a copy sent again sooner, so a copy slower than it succeeds on
  its last attempt if it finishes within the request timeout. A copy cut
  short is not cancelled on the store; each attempt copies the same source
  into the same part number, which is safe on a store that names a part by
  its content's MD5, as for a part sent again since v0.40.3.
- A failed assembly's `500` answer names the store's status and error
  code when the store refused it (`Failed to assemble web bundle {sha256}:
  store answered 411 MissingContentLength`), and no longer the bundle's
  storage key. Its `Web bundle not assembled` log line carries the whole
  error, the store's answer included, as `cause`.

Crates: a patch release of every published crate, none of which changes:
the change is in `cufflink-storage` and the platform, which ship in the
images. cufflink-types, cufflink-migrate, cufflink-pgcodec,
cufflink-sdk-macros and cufflink 0.24.4, cufflink-fn 0.40.4, cufflink-cli
0.31.4, cufflink-nats 0.9.9, cufflink-native 0.12.4, cufflink-model 0.1.11
and cufflink-sql-parse 0.4.4 are bumped so the tagged commit publishes
them. `cufflink init` still scaffolds `cufflink = "0.24"` and
`cufflink-fn = "0.40"`.

Rolling a platform back from v0.40.4 to v0.40.3 needs nothing undone
first ([rolling a platform back](#rolling-a-platform-back)), but a strict
S3-compatible store fails every copied assembly on v0.40.3 again.

## Changes in v0.40.3

A multipart upload's part whose answer stalls is sent again, the
upload's completion is bounded on its own, and a web bundle assembled from
its parts is copied from them inside S3 or GCS. No new feature. A service built
for v0.40.2 deploys and runs on this platform unchanged, and a CLI of this
release deploys to a v0.40.2 platform as a v0.40.2 CLI does. There is no
migration. New environment variable: `OBJECT_STORE_COMPLETION_TIMEOUT_SECS`
on the platform, the worker and the web runner, which all reach object
storage through `cufflink-storage` ([setup](setup.md)).

- A part of a multipart upload to S3 or GCS is cut short and sent again
  as a whole write is: a part that has not finished within
  `OBJECT_STORE_STALL_TIMEOUT_SECS` (default `20`) for each 8 MiB it holds
  is sent again under its own part number, so the resend replaces it, at
  most `OBJECT_STORE_STALL_ATTEMPTS` times, the last bounded only by
  `OBJECT_STORE_REQUEST_TIMEOUT_SECS`. A slow but healthy part still
  succeeds on its last attempt.
- A multipart upload's completion is cut after
  `OBJECT_STORE_COMPLETION_TIMEOUT_SECS` (default: the stall timeout) and
  sent again, at most `OBJECT_STORE_STALL_ATTEMPTS` times, the last bounded
  by the request timeout. A completion that finds the upload no longer
  open, because one sent before it, by the platform or by the storage
  library, completed the upload and its answer was lost, stands only when
  the object stored at the key is the size sent; otherwise it fails.
- The web bundle's assembly logs `write_wait_ms`, the time it waited on the
  bundle's writes, and `complete_ms`, the time the store took to complete
  the bundle, beside `read_wait_ms` ([observability](observability.md)).
- A part or completion cut short logs
  `A storage request made no progress in time; trying it again` with
  `request` `part` or `complete`.
- A web bundle assembled from its parts is stored without the platform
  sending its bytes: on S3 the store copies each part into the bundle's
  multipart upload (UploadPartCopy, eight at a time) when every part but
  the last holds 5 to 64 MiB, and on GCS it composes them, 32 at a time
  through intermediate objects it then removes. The platform still reads
  the parts once for the bundle's hash, and completes the bundle only once
  the hash is checked; a bundle whose bytes are not its hash is never
  stored. Any other layout, and the memory and local backends, stream the
  parts as before. A copy or compose cut short logs `request` `copy` or
  `compose` ([deployment](deployment.md), [setup](setup.md)).
- The assembly logs `parts_in_flight`, `part_store_max_ms` and
  `part_store_ms`: the most part stores that ran at once, the longest one,
  and the time from the first one's start to the last one's end
  ([observability](observability.md)).

Crates: a patch release of every published crate, none of which changes:
the change is in `cufflink-storage` and the platform, which ship in the
images. cufflink-types, cufflink-migrate, cufflink-pgcodec,
cufflink-sdk-macros and cufflink 0.24.3, cufflink-fn 0.40.3, cufflink-cli
0.31.3, cufflink-nats 0.9.8, cufflink-native 0.12.3, cufflink-model 0.1.10
and cufflink-sql-parse 0.4.3 are bumped so the tagged commit publishes
them. `cufflink init` still scaffolds `cufflink = "0.24"` and
`cufflink-fn = "0.40"`.

Rolling a platform back from v0.40.3 to v0.40.2 needs nothing undone
first ([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.40.2

Object-storage requests that stall are cut short and tried again, and a
web bundle's assembly reads its parts ahead. No new feature. A service
built for v0.40.1 deploys and runs on this platform unchanged, and a CLI
of this release deploys to a v0.40.1 platform as a v0.40.1 CLI does.
There is no migration. New environment variables:
`OBJECT_STORE_STALL_TIMEOUT_SECS` and `OBJECT_STORE_STALL_ATTEMPTS` on the
platform, the worker and the web runner, which all reach object storage
through `cufflink-storage` ([setup](setup.md)).

- A whole upload that has not finished within
  `OBJECT_STORE_STALL_TIMEOUT_SECS` (default `20`) for each 8 MiB of its
  bytes is sent again, as is an open with no answer within the stall
  timeout. The last of `OBJECT_STORE_STALL_ATTEMPTS` (default `3`) attempts
  waits up to `OBJECT_STORE_REQUEST_TIMEOUT_SECS`, so a slow but healthy
  request still succeeds where it did before. A request that never answers
  now fails after `OBJECT_STORE_STALL_ATTEMPTS` − 1 deadlines plus the
  request timeout (70 s at the defaults);
  `OBJECT_STORE_STALL_ATTEMPTS=1` keeps the old bound. A conditional
  upload and a part of a multipart upload are never sent again, since a
  repeat could fail on, or add to, what the first attempt left.
- A read that receives nothing for the stall timeout, or whose body breaks
  or ends early, resumes from its next byte with a ranged request pinned to
  the ETag of its first answer. An object that changed fails the read, one
  answered without an ETag is never cut short, any byte received resets
  the count of attempts, and the last answer waits up to the request
  timeout. A download longer than the request timeout now finishes,
  resuming at each cut, where it failed before. Downloads, the web
  runner's bundle download and every streamed read go through it. A body
  that ends before the object's size is now an error, where it was a short
  read.
- A web bundle's assembly fetches up to four parts ahead of the one it
  streams, in order, so its reads overlap its writes. An assembly holds at
  most five parts in memory, the one it streams and four ahead, besides
  the four the multipart upload has in flight, and two assemblies run at
  once. Its logged `read_wait_ms` is the time the upload waited for a part
  not yet fetched, so it falls as the read-ahead keeps up.
- Each cut-short request and each resume logs a warning with the object,
  the attempt and the cause ([observability](observability.md)).

Crates: a patch release of every published crate, none of which changes:
the change is in `cufflink-storage` and the platform, which ship in the
images. cufflink-types, cufflink-migrate, cufflink-pgcodec,
cufflink-sdk-macros and cufflink 0.24.2, cufflink-fn 0.40.2, cufflink-cli
0.31.2, cufflink-nats 0.9.7, cufflink-native 0.12.2, cufflink-model 0.1.9
and cufflink-sql-parse 0.4.2 are bumped so the tagged commit publishes
them. `cufflink init` still scaffolds `cufflink = "0.24"` and
`cufflink-fn = "0.40"`.

Rolling a platform back from v0.40.2 to v0.40.1 needs nothing undone
first ([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.40.1

Timings of a web upload, in the deploy's output and the platform's log
([design](design-notes/web-bundle-parts.md#9-timings-of-an-upload)), so
that a slow upload says where its time went: the parts on the network,
the platform's writes to object storage, the wait for an assembly or the
assembly's reads and writes. No new feature. A service built for v0.40.0
deploys and runs on this platform unchanged. There is no migration and no
new environment variable. A CLI of this release deploys to a v0.40.0
platform as a v0.40.0 CLI does; that platform ignores the part's query and
logs no timings.

Crates: a patch release of every published crate. cufflink-cli 0.31.1,
the only crate that changes, prints the timings; cufflink-types,
cufflink-migrate, cufflink-pgcodec, cufflink-sdk-macros and cufflink
0.24.1, cufflink-fn 0.40.1, cufflink-nats 0.9.6, cufflink-native 0.12.1,
cufflink-model 0.1.8 and cufflink-sql-parse 0.4.1 are unchanged and bumped
so the tagged commit publishes them. `cufflink init` still scaffolds
`cufflink = "0.24"` and `cufflink-fn = "0.40"`.

- `cufflink deploy` of a web app prints a line for every attempt at a part
  or an assembly: a part's bytes, time and rate, an assembly's time, or a
  failed attempt's reason and how long it waited for it. The retry line
  keeps its words and gains that time, and the last attempt of a request
  that fails for good prints it too. The upload ends with `Sent {MB} in
  {s} ({MB/s})`, followed for a bundle in parts by the time spent sending
  the parts and on the assembly. A part is numbered by its place in the
  bundle in every line, a part sent again included.
- The CLI adds `?bundle={sha256}&index={n}` to a part's request, which the
  platform logs and otherwise ignores; an older platform ignores it.
- The platform logs each part as `Web part stored`, with the time to
  receive its body (`receive_ms`), to store it (`store_ms`) and in all
  (`elapsed_ms`), and each assembly as `Web bundle assembly answered`,
  with its outcome and the time spent waiting for its turn (`turn_ms`) and
  a slot (`slot_ms`), streaming the bundle (`stream_ms`) and, within that,
  waiting for the parts' reads (`read_wait_ms`). A part not received, not
  stored or whose request was dropped, and an assembly that failed or
  whose request was dropped, are logged at warn with the times they
  reached ([observability](observability.md#web-uploads)). The lines the
  store wrote for each part and bundle it stored are gone: the part's line
  above replaces the first, and the single upload's unchanged `Web bundle
  uploaded` line the second. `Web bundle assembly answered` replaces `Web
  bundle assembled`.

Rolling a platform back from v0.40.1 to v0.40.0 needs nothing undone
first; its log then has no timings of an upload
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.40.0

Web bundles uploaded in parts. One new platform feature,
`web_bundle_parts`, which no manifest demands
([features added in v0.40.0](#features-added-in-v0400)). A service built for
v0.39.0 deploys and runs on this platform unchanged. New migration:
`V10__web_upload_parts`, additive only. There is no new environment
variable. A CLI of this release deploys to a v0.39.0 platform as a v0.39.0
CLI does, sending each web bundle in one request.

Crates: a minor release for the new feature and the CLI's new upload, so
the crate set moves minor as it did at v0.36.0 to v0.39.0. cufflink-types
0.24.0, which gains `features::WEB_BUNDLE_PARTS`, with cufflink-migrate,
cufflink-pgcodec, cufflink-sdk-macros and cufflink at 0.24.0 beside it;
cufflink-fn 0.40.0; cufflink-cli 0.31.0, which uploads a large web bundle
in parts and sends a part or its assembly again; cufflink-native 0.12.0
and cufflink-sql-parse 0.4.0, unchanged but exposing cufflink-types items
in their public API; cufflink-nats 0.9.5 and cufflink-model 0.1.7,
unchanged. `cufflink init` scaffolds `cufflink = "0.24"` and `cufflink-fn
= "0.40"`. cufflink-storage, which gains `ObjectStorage::upload_stream`,
is not published.

- `cufflink deploy` of a web app sends a bundle above 32 MiB as parts of
  8 MiB, four at a time, to `PUT /api/services/{id}/web/parts/{sha256}`,
  then asks the platform to assemble them with
  `POST /api/services/{id}/web/artifacts/{sha256}/parts`. Each part is its
  own request under the CLI's 120 s request timeout, so a slow link no
  longer has to carry the whole bundle in 120 s. The CLI asks for the
  assembly first, so a bundle the platform already stores sends no part,
  sends each distinct part once, and sends again, once, a part the
  platform no longer stores when it assembles. A part or an assembly that
  gets no answer, or a `5xx` (except `501` and `505`), `408` or `429`, is
  sent again, up to three times in all, after the answer's `Retry-After`
  when it is longer than the pause; only that request is sent again. Any
  other refusal stops the upload and releases nothing.
- The platform takes a part of at most 16 MiB, stores it by content and
  records it in `web_upload_parts`. Assembly names 1 to 1024 parts. It
  streams them in order into the bundle's content key, through the same
  multipart upload as a large single upload, hashing as it goes, and
  completes the object only when the bytes are the bundle's hash;
  otherwise it answers `422` and nothing is stored. It holds a few parts
  in memory rather than the bundle, runs at most two assemblies at once a
  replica, lets an assembly of the same bundle wait for the one running,
  runs on, audited, even when its request is dropped, and answers an
  assembly asked again once the bundle is stored with
  `"stored": "present"`. Its answer, audit record and
  `cufflink_web_uploads_total` count are the single upload's. The parts
  are then removed; any left behind are removed with the unreleased
  bundles, once older than `WEB_UPLOAD_RETENTION_SECS`.
- `cufflink-storage`: `ObjectStorage::upload_stream` stores what a stream
  yields, in parts above the multipart threshold (at most 10,000 of
  them), and stores nothing when the stream yields an error.

**Security.**

- The lockfile takes url 2.5.9 (with form_urlencoded 1.2.3), the first
  release patched for RUSTSEC-2026-0592, a stack overflow in
  `Url::origin()` on nested `blob:` URLs.

Rolling a platform back from v0.40.0 to v0.39.0 needs nothing undone
first, though a CLI of v0.40.0 then sends each web bundle in one request
again ([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.39.0

Adopted tables checked after the deploy's own migrations, public API
documents served with an embedded Swagger UI, consumer loops whose
hand-back spends no delivery beyond the one that brought a message in,
and the lockfile on the patched quinn and wasmtime releases. One new
platform feature, `public_docs`, which a manifest needs only when its
`openapi` block declares `docs`
([features added in v0.39.0](#features-added-in-v0390)). A service built
for v0.38.1 deploys and runs on this platform unchanged (but see the
behaviour changes below).
There is no migration and no new environment variable. A CLI of this
release deploys to a v0.38.1 platform as a v0.38.1 CLI does. The hand-back
fix was first published as the pre-release v0.38.2-rc.1
([v0.38.2](#changes-in-v0382)); there is no final v0.38.2.

Crates: a minor release for the change in when adoption is checked and
for public documents, whose new public field `OpenApiOptions::docs`
breaks a struct literal of `OpenApiOptions`, so the crate set moves minor
as it did at v0.36.0, v0.37.0 and v0.38.0. cufflink-types 0.23.0, which
also gains `SqlMigration::stem_of`, the public document types
(`PublicDoc`, `PublicDocInfo`, `ContactDoc`, `ApiKeyDoc`, `PublicDocCors`,
`PublicDocError`), `openapi::{public_doc, public_doc_spec,
mount_segments}`, `route_path::is_literal`, `ServiceManifest::public_docs`
and `features::PUBLIC_DOCS`, with
cufflink-migrate, cufflink-pgcodec, cufflink-sdk-macros (which reads
`docs: [...]` in the `openapi` block) and cufflink at
0.23.0 beside it; cufflink-fn 0.39.0; cufflink-cli 0.30.0, whose plan
names the adoption that waits for the migrations and whose `openapi --doc`
prints or fetches one public document; cufflink-native 0.11.0
and cufflink-sql-parse 0.3.0, unchanged but exposing cufflink-types items
in their public API; cufflink-nats 0.9.4 and cufflink-model 0.1.6,
unchanged. `cufflink init` scaffolds `cufflink = "0.23"` and `cufflink-fn
= "0.39"`.

**Adopted tables and the deploy's migrations.** A deploy checks the tables
a service adopts after its own SQL migrations when those migrations are
pending, so that a migration and the column or table it makes ship in one
release
([adopted tables and the deploy's migrations](schema-ownership.md#adopted-tables-and-the-deploys-migrations)).
It changes no manifest, SDK or host function.

- When the deploy adopts a table (`schema: adopted`, `managed = false` or
  `private_tables`), its history is in `apply` mode and migrations are
  pending, a table declared as the running version declared it is still
  checked before anything runs, and drift on it refuses the deploy as
  before. Every adopted table is then checked again on a fresh read after
  the migrations, before `on_migrate`, the destructive changes and
  activation, and a new or changed declaration is checked only there. A
  declaration the migrations do not make true is refused (422) with the
  migrations applied named; they stay applied and recorded. The previous
  version keeps serving over whatever they made: the refusal is a safety
  net, not a rollback, and migrations the running version can run over
  remain the author's part. Every other deploy checks the adoption before
  anything runs, as before.
- A table counts as declared as the running version declared it when that
  version adopted it and it is the same in everything that can make the
  check fail (columns and types, primary key, `owner_field`,
  `soft_delete`, `search.vector_column` and `search.config`). A table the
  running version declared managed waits for the migrations when this
  release adopts it, since the platform made it and never checked its
  shape as adopted. Over a running version stored without adoption
  records, whichever release or path wrote it, no table counts as
  declared as it declared it, so every table this deploy adopts waits for
  the migrations and is checked after them.
- Every failure of the check after the migrations names the migrations
  applied. A refusal is a 422; a failure to check stays a server error.
  An asynchronous deploy reports the phase `adoption` while it runs.
- A plan of such a deploy no longer fails on what the pending migrations
  are to make for new or changed declarations. Its `adoption` carries
  `deferred: true` with those findings in `errors`, and `cufflink deploy
  --plan` prints `Adoption:       checked after the pending migrations`,
  then each finding as `not there yet: …`. `deferred` is present only
  when true.
- Compatibility: an older CLI ignores `deferred`. Its plan of such a
  deploy succeeds and prints nothing about the adoption that waits for
  the migrations, findings included.

**Public documents.** A service on `routing: strict` declares `docs` in
its `openapi` block: each a name, a mount, the tags it includes, its own
info, servers and tags, and a CORS mode (`restricted`, `any` or
`mirror`). The platform serves each one without a token at
`<mount>/openapi.json`, with Swagger UI 5.17.14, embedded in the image, at
`<mount>/swagger-ui/` ([public documents](openapi.md#public-documents)).
A document is built once per deployed version; one that cannot be built
answers `404` and is counted in `cufflink_public_docs_build_errors_total`,
and the service keeps serving. `GET /api/version` advertises
`public_docs`. A manifest built with this SDK requires `public_docs` when
it declares documents, so its deploy to a platform without the feature is
refused by the feature check.

**Parameter examples in every spec.** A parameter's examples move from
its schema onto the Parameter object, as its description already did: one
example becomes `example`, several become an `examples` map keyed `"0"`,
`"1"`, …. This shows in every service's `_meta/openapi.json` and `cufflink
openapi`, documents or not. The built-in client generator's output is
unchanged; a client generated with another tool may differ.

**Consumer hand-back.**

- A consumer loop that hands back its batch, because its consumer stopped
  being consumed on this platform or the platform is shutting down, closes
  its pull request before it naks anything, and naks each message it holds
  once. It used to nak every arrival at once for up to a second while the
  pull was still open. The server then redelivered each nacked message into
  the same pull, where it was nacked again. A pull asks for up to the
  consumer's concurrency, so a consumer whose concurrency was at least its
  `max_deliver` could have a message's deliveries all spent by one stop or
  restart: the message was given up on with no dead letter. A message
  handed back now spends only the delivery that brought it to the loop,
  and a message published while the loop stops is not delivered to it,
  with two exceptions, neither of which loses a message. A message already
  on its way when the pull closes comes back once its `ack_wait` has
  passed. On a server with leaf nodes or gateways, a message handed back
  just after the pull closed can spend one extra delivery. Subscriptions,
  webhook deliveries and the worker's consumers all change
  ([what a stopping loop does with its messages](subscriptions.md#durable-names)).

**Security.**

- The lockfile takes quinn-proto 0.11.19 and quinn-udp 0.5.16, the first
  releases patched for RUSTSEC-2026-0523 and RUSTSEC-2026-0524
  (quinn-proto) and RUSTSEC-2026-0538 (quinn-udp). Both are transitive
  dependencies of reqwest, which no workspace crate builds with the
  features the workspace enables (`cargo tree -i quinn --target all`
  prints nothing). The fix is the lockfile's, which the images and `cargo
  install --locked` build from: it no longer names the vulnerable
  versions, and `cargo audit` passes again.
- The lockfile takes wasmtime 36.0.21, patched for RUSTSEC-2026-0566,
  RUSTSEC-2026-0569 and RUSTSEC-2026-0571. The platform's engine runs
  every guest module, so this one is the platform's own: its images take
  it. New engine tests pin what the production engine refuses: shared
  memory, `memory.atomic.notify`, a GC struct type and an `externref`.

**Images and release tooling.**

- The published platform, worker, web-runner and ext-runner images
  (`sha-<commit>` and `latest`, from the `Dockerfile.*.ci` files) take the
  current Ubuntu 26.04 digest. Their binaries are still built by CI with
  Rust 1.93.1, and the web runner's image still installs Node v24.22.1.
- The source-build Dockerfiles (`Dockerfile.platform`, `Dockerfile.worker`,
  `Dockerfile.web-runner` and `Dockerfile.ext-runner`, which `cufflink dev
  up --from-source` builds) build with Rust 1.100.0. Their runtime stays
  debian bookworm-slim, except the web runner's, which moves to Node
  26.13.1.
- `docker-compose.yml` takes the current digests of its images.
- `publish.yml` refuses a tag whose workspace requires one of its own crates
  at a version other than the one it builds
  (`.github/scripts/workspace-requirements.sh`, which CI runs too), and
  publishes a tag whose name holds a hyphen, such as `v0.38.2-rc.1`, as a
  GitHub pre-release rather than as Latest.

**Behaviour changes:**

- A deploy whose pending migrations drop, rename or retype a declared
  column, or drop a declared table, is now refused after the migrations
  ran. It used to be activated over a schema its version could not serve.
- The snapshot of the adopted columns stored for a version deployed with
  pending migrations in `apply` mode, which the data routes read their
  casts and defaults from, is now read after the migrations. It used to
  hold the columns as they were before them.
- A plan checks the migration history before any schema refusal: when
  the history is wrong and so is the adoption, the guard or a search
  configuration, it reports the history's error, as the deploy does.
- A text search configuration that an adopted declaration names, and that
  a pending migration creates, no longer refuses the deploy before the
  migrations; it is checked after them.
- A message handed back at a stop or a shutdown spends one delivery, not
  up to all of them (above).

Rolling a platform back from v0.39.0 to v0.38.1 needs nothing undone
first, though every public document then answers `404`
([rolling a platform back](#rolling-a-platform-back)).

## Changes in v0.38.2

Not released as final: its one change, the hand-back fix, is released in
[v0.39.0](#changes-in-v0390).

Pre-release v0.38.2-rc.1 was a release candidate of that fix, published so
that its platform image could be tried first. Every published crate was at
its next patch with `-rc.1`: cufflink-types, cufflink-migrate,
cufflink-pgcodec, cufflink-sdk-macros and cufflink 0.22.2-rc.1;
cufflink-fn 0.38.2-rc.1; cufflink-cli 0.29.2-rc.1; cufflink-nats
0.9.4-rc.1; cufflink-native 0.10.2-rc.1; cufflink-model 0.1.6-rc.1;
cufflink-sql-parse 0.2.2-rc.1. It changed no manifest, SDK or host
function, needed no migration and added no setting. Rolling a platform
back from it to v0.38.1 needs nothing undone. A requirement such as
`cufflink-fn = "0.38"`, which `cufflink init` scaffolded, never selects a
pre-release: a service tried the candidate's crates only by naming their
exact versions. A platform on v0.38.2-rc.1 moves to v0.39.0 like one on
v0.38.1.

## Changes in v0.38.1

Large object-storage uploads in parts, a configurable request timeout, and
web deploys that can skip a check their caller has already run. No new
module-declared feature. A service built for v0.38.0 deploys and runs on
this platform unchanged. There is no migration. New environment variable:
`OBJECT_STORE_REQUEST_TIMEOUT_SECS` on the platform, the worker and the
web runner, which all reach object storage through `cufflink-storage`.

- An object-storage upload above 32 MiB goes up as a multipart upload, in
  parts of at least 8 MiB (fewer than 10,000), four at a time, with the
  object's content type, disposition, cache control and canned ACL. A
  failed or cancelled upload is aborted in the background, which needs
  `s3:AbortMultipartUpload` on S3; a bucket lifecycle rule that aborts
  incomplete multipart uploads catches an abort that fails. Each part is
  its own request, so the request timeout bounds a part rather than the
  whole upload. A conditional put still goes up in one request. On S3,
  the ETag of an object uploaded in parts is the store's multipart ETag,
  not the MD5 of its content.
- `OBJECT_STORE_REQUEST_TIMEOUT_SECS` (default `30`) sets the timeout of
  one request to S3 or GCS ([setup](setup.md)). Downloads are still one
  request each, so it bounds a whole download. A request that times out is
  retried only when `OBJECT_STORE_RETRY_TIMEOUT_SECS` is at least the
  request timeout, which the defaults (`20` and `30`) are not; when
  either is set, the platform warns at startup if it is below.
- `cufflink deploy --skip-script <typecheck|lint|test>`, repeatable, leaves
  a web app's script out of the deploy's checks, for a caller that has
  already run it on the same commit, and prints `Skipping tests
  (--skip-script test)` for each one it skips. Without the flag every
  defined script runs as before; the flag is refused in a deploy that is
  not of a web app ([deploying a web app](deployment.md)).

## Changes in v0.38.0

Web apps released with their bundle, recorded by content and rolled back
with it; web runners that converge without an event and drain a replaced
process; guest calls that give back their execution slots while they wait;
and a delegated end user inside a service identity. No new module-declared
feature: a service built for v0.37.1 deploys and runs on this platform
unchanged, and the platform advertises two new features, `web_releases`
and `wait_release` ([features](#features-added-in-v0380)). Migration
`V9__web_uploads` adds the `web_uploads` table. New environment variables:
`WEB_UPLOAD_RETENTION_SECS` and `SERVICE_IDENTITY_REPLAY_MAX` on the
platform; `WASM_WAIT_RELEASE`, `WASM_WAIT_RELEASE_AFTER_MS`,
`WASM_MAX_PARKED` and `WASM_MAX_PARKED_PER_SERVICE` on the platform and
the worker; `WEB_RECONCILE_SECS` and `WEB_DRAIN_GRACE_SECS` on the web
runner. A CLI of this release deploys a web app only to a platform of this
release ([CLI, SDK and platform together](#cli-sdk-and-platform-together)).

- A web app is released with its bundle: a version exists only once its
  bundle is stored, so a failed build or upload leaves the running version
  as it was. New routes reserve the app (`POST /api/services/web`) and
  upload its bundle by content
  (`PUT /api/services/{id}/web/artifacts/{sha256}`), and a deploy names the
  uploaded bundle in `web_artifact`, which the version records in the
  transaction that activates it. The answer adds `web_artifact` and
  `runners_told` ([web releases](deployment.md#web-releases)).
- Versions by content: a new bundle is a new version whatever
  `package.json` says, and the same bundle and manifest are skipped, the
  runners told again. Bundles are stored as
  `web/{service_id}/{sha256}.tar.gz` and never rewritten; keys recorded by
  earlier releases keep working.
- A web deploy that names no bundle, as earlier CLIs send, is accepted
  with a warning and counted as `cufflink_web_legacy_deploys_total`. The
  upload route of earlier CLIs stores by content, and never replaces a
  recorded bundle: it fills a version that has none, or releases a new
  version. Its answer adds `version` and `released`.
- Pruning or deleting a version removes its web bundle once no retained
  version and no recent upload holds it; deleting a web app or its tenant
  removes every object under `web/{service_id}/`. An upload no version
  records is removed after `WEB_UPLOAD_RETENTION_SECS` (default 86 400, at
  least 3 600, at most 2 592 000: a value outside that range stops the
  platform at start).
- Uploads are audited as `web.upload` and counted as
  `cufflink_web_uploads_total{result}`, where `error` counts an upload the
  platform failed to store (object storage or its database) apart from one
  it `refused`; a release's audit row carries `artifact_hash`.
- `cufflink deploy` of a web app releases it in one step: it asks for
  `web_releases` and refuses a platform without it before building, runs
  the app's checks, reserves the app, builds the bundle, uploads it by its
  SHA-256 unless the running version already records it, and releases it
  in one deploy naming it in `web_artifact`. A release the platform refuses
  with `409` (the bundle not uploaded or no longer stored, or another
  deploy holding the lock) is uploaded and released once more. The CLI
  checks that the answer names the bundle it sent, prints
  `Released site v8 (bundle 3f9a…)` or that the running version already
  runs it, and warns when the runners were not told. A
  failed build or upload, or a refused release, says that nothing was
  released and which version still runs
  ([web releases](deployment.md#web-releases)).
- `cufflink rollback` of a web app switches: the version it activates
  records the target's bundle, under the key the target records, and the
  platform publishes `deploy.web` so the runners serve it. A target that
  records no bundle, or whose bundle is missing from object storage or of
  another size, is refused with `409` before anything is written; the
  first refusal names the newest earlier version that has a bundle
  ([rolling back](deployment.md#web-apps)). Before this release such a
  rollback activated a version with no bundle and told no runner.
- The rollback answer gains `artifact_hash`, the bundle's hash for a web
  app and the binary's for a native service, and, for a web app,
  `runners_told`. `native_hash` is set for native services alone, as
  before. The CLI prints `  Bundle:         <sha256>` for a web app.
- A failed `deploy.web` publish is counted as
  `cufflink_web_announce_failures_total`.
- Web runners converge without an event: at start and every
  `WEB_RECONCILE_SECS` (default 30) a runner reads the current deployment
  of the apps it runs, in one query or one runner API call, and switches an
  app whose current version records another bundle than the one it runs,
  so a runner that missed a deploy event serves the current version within
  one period. It never stops an app, starts none that is not running, and
  does not retry a bundle that failed its health check until a deploy event
  or a new bundle ([converging](deployment.md#web-runner)). Deploy events
  and the reconcile share one queue, so two starts of an app never overlap
  and a burst of events runs one deploy of the newest version. A deploy
  event clears the app's remembered failed cold start and unknown host. A
  tenant-scoped runner's key check is the same call; its `WEB_POLL_SECS` is
  kept as an alias, read only when `WEB_RECONCILE_SECS` is unset. Runner
  setting only: no platform change, and runners upgrade in any order.
- **Waits that release slots.** `http_fetch_v2` and `service_call` accept
  `"wait": "release"` (platform feature `wait_release`). A call still
  outstanding after `WASM_WAIT_RELEASE_AFTER_MS` gives back the guest's
  service slot, class cap, background cap and global slot, and takes them
  back before the host function returns. The guest keeps its memory, its
  thread, its route slot and its database connections. A call from a
  nested or committed invocation or an SSE reducer, inside an open
  guest-owned transaction, or that finds a wait pool full holds its slots
  as before. A guest that cannot take its slots back by its deadline ends
  `DeadlineExceeded`, and the call's effects stand
  ([wait pools](scaling.md#wait-pools)). Requests without the field are
  answered and admitted exactly as before. `cufflink-fn` does not send the
  field yet: a guest asks for it only in the raw host-call request.
- **Resumes first.** A guest taking its slots back is granted each one
  ahead of every arrival waiting for it, including arrivals queued before
  it. Arrivals keep their order among themselves and resumes theirs, and
  an arrival held behind resumes is refused at its admission deadline. Under
  `warn`, a slot admission only tried for is only tried for again; a guest
  that finds it taken goes on without it, counted as a `warn` refusal.
- **Pool sizes.** With the new `WASM_WAIT_RELEASE` at its default `on`,
  the blocking pool's ceiling is
  `(WASM_MAX_CONCURRENT + WASM_MAX_PARKED) × 5 + 64` threads and the nested
  pool is `(WASM_MAX_CONCURRENT + WASM_MAX_PARKED) × 4` permits, room for
  the guests that wait without their slots. With the defaults, the
  ceiling rises from 1 344 to 2 624 threads; idle threads still exit after
  2 s, so it is reached only under that much waiting load.
  `WASM_WAIT_RELEASE=off` holds every call's slots and keeps today's
  sizes. `WASM_WAIT_RELEASE_AFTER_MS`, `WASM_MAX_PARKED` and
  `WASM_MAX_PARKED_PER_SERVICE` configure the waits
  ([setup](setup.md#wasm-runtime-limits-platformsrcwasm_runtimemodrs)), and
  a malformed value stops the process at startup.
- **`pids.max`.** Where the process's cgroup is v2, startup warns when the
  blocking pool's ceiling, the worker threads and 64 more reach the
  cgroup's `pids.max`. A deployment that sees it lowers `WASM_MAX_PARKED`
  or raises the limit.
- **Metrics.** `cufflink_wasm_wait_release_total`, `cufflink_wasm_parked`,
  `cufflink_wasm_parked_seconds`, `cufflink_wasm_resume_wait_seconds` and
  `cufflink_wasm_blocking_threads` ([observability](observability.md)).
- A service identity can carry a delegated end user, signed inside it
  (`act`). The target admits that user as on a direct call (an `api_key`
  route sets it aside), refuses one whose token has expired or that is
  used a second time with 401 on every posture, and records the user as
  the audit actor with the calling service as `actor.via`
  ([service calls](service-calls.md#a-delegated-user)). Nothing mints one
  yet; identities without one are byte-for-byte as before. New setting
  `SERVICE_IDENTITY_REPLAY_MAX`.
- `docs/service-calls.md` no longer says every replayed identity is
  refused: an identity is bound to one call and lives at most 60 s, and is
  single-use only when it carries a delegated user.
- A web app's replaced process is drained: on a swap it gets no new
  request, may finish the requests the runner forwarded to it within
  `WEB_DRAIN_GRACE_SECS` (default 30, at most 3600), and only then gets
  SIGTERM, then SIGKILL after `WEB_CHILD_STOP_TIMEOUT_SECS`
  ([draining](deployment.md#web-runner)). `WEB_DRAIN_GRACE_SECS=0` kills it
  at once, as before. Its directory is kept until it has exited. New
  metrics: `cufflink_web_runner_drains_total{outcome}`,
  `cufflink_web_runner_drain_seconds`, `cufflink_web_runner_draining`.
  Runner setting only: no platform change, and runners upgrade in any
  order.

Known limitations, for later releases:

- `cufflink-fn` has no builder for `"wait": "release"` yet: a guest opts in
  only by sending the field in its raw `http_fetch_v2` or `service_call`
  request. A parked guest keeps its memory charge, so under `enforce` a full
  memory budget can hold a resume until an arrival's admission deadline,
  and a service call to the caller's own service cannot park when that
  service has no free slot ([wait pools](scaling.md#wait-pools)).
- A web bundle upload is at most 250 MiB, is held whole in memory by the
  CLI and by the platform, and must finish within the CLI's 120 s request
  limit. The bundle's tarball is not built deterministically, so a rebuild
  of unchanged sources is usually uploaded and released again rather than
  skipped.
- A web runner always connects to NATS, though its reconcile alone would
  converge it.

## Changes in v0.37.1

No new module-declared feature. A service built for v0.37.0 deploys and
runs on this platform unchanged. There is no migration and no new
environment variable.

- `db-role verify` requires CREATE on the service's schema only when the
  platform runs DDL there as the role: a managed schema, SQL migrations in
  `apply` mode, or `on_migrate`. A role of a service whose adopted schema
  sees none of these is verified on USAGE alone, mended with
  `GRANT USAGE ON SCHEMA`, and a role bound with `--role` that may create
  there anyway is reported as excess (`schema_create_unneeded`), failing
  nothing ([database roles](db-roles-and-secrets.md)). Every other
  service's role is checked as before.

## Changes in v0.37.0

PostgreSQL's parse tree of a statement for guests, from confined parser
processes beside the platform ([features](#features-added-in-v0370)). There
is no migration. Also:

- `db_call` takes a new operation, `statement_timeout`, and `cufflink-fn`
  a new feature, `guest-statement-timeout`: `Tx::statement_timeout` sets
  a transaction's own timeout, and each of its statements, savepoints and
  its commit run under the shorter of that and the platform's
  ([features](#features-added-in-v0370)). With no value set, a
  transaction's statements are timed exactly as before. The feature adds
  only a method, so turning it on changes no other code in the build.
- The native test host now sets its `statement_timeout` before each
  statement of a transaction, as the platform does.
- The platform and the worker serve `sql_parse` (feature `sql_parse`), and
  `cufflink-fn` gains the `sql-parse` feature: `sql::parse` answers
  `pg_query` 6.2.1's tree of a statement, with the parser's identity and the
  fingerprint of its probe corpus
  ([design](design-notes/sql-parse.md)). The parse runs in
  `cufflink-sql-parser` processes, which the platform and worker images
  ship beside their binaries and which confine themselves with a seccomp
  allowlist before they serve; `SQL_PARSER_BIN`, `SQL_PARSE_PROCESSES`,
  `SQL_PARSE_PER_TENANT`, `SQL_PARSE_TENANT_COOLDOWN_MS`,
  `SQL_PARSE_TENANT_BUSY_MS`, `SQL_PARSE_MEMORY_MB` and
  `SQL_PARSE_TIMEOUT_MS` configure them ([setup](setup.md#sql-parser)). A
  statement is at most 96 KiB, and a process serves one tenant. The probe
  corpus's fingerprint is `PROBE_FINGERPRINT` in `cufflink-sql-parse`.
- The platform and the worker make themselves undumpable on Linux at
  start, as the runners do, so they no longer write core dumps.
- The new crate `cufflink-sql-parse` 0.1.0 is published before
  `cufflink-fn`. With `test-host` and `sql-parse` both on, `cufflink-fn`
  builds `pg_query`, which needs a C compiler and libclang.
- The test host's embedded Postgres gives each `initdb` and `pg_ctl`
  command the seconds `CUFFLINK_TEST_POSTGRES_COMMAND_TIMEOUT_SECS` names,
  60 when it is unset ([testing](testing.md#the-database)).

## Changes in v0.36.0

Tenant buckets with their own credentials, exact keys and canned ACLs, and
pre-rendered JSON responses ([features](#features-added-in-v0360)).
Migration `V8__tenant_buckets.sql` adds a table. Also:

- `ServiceRole::existing(name, password)` lets a `TestHost` log in as a
  role the test set up, as a service bound with `services db-role set
  --role` logs in under `db_roles: enforce`. The role is not created, given
  the schema or granted the read-only role, its own settings apply where
  the session prelude does not set them, and a missing role or a wrong
  password fails `build()` with `TestHostError::Role`, naming the role
  ([testing](testing.md#the-database)). `ServiceRole`'s `Debug` no longer
  prints the password.
- `TestTemplate::get_or_create(name, build)` builds a template database
  once, on the server `TestDb::start` uses, and `TestDb::from_template`
  clones each test's database from it with `CREATE DATABASE … TEMPLATE`,
  optionally with a `CloneStrategy`
  ([testing](testing.md#template-databases)). `TestHostError` has a new
  variant, `Template`, for a template that could not be built or a
  database of its name that is not one.
- `Response::json_text(text)` answers with JSON the handler has already
  rendered, which the platform sends byte for byte without parsing or
  encoding it ([features](#features-added-in-v0360),
  [responses](routing.md#pre-rendered-json-cufflink-fn-feature-response-raw-json)).
- **`db_roles` grants the outbox only to a service the platform enqueues
  for.** A service whose manifest declares no served table (`tables`;
  `private_tables` do not count) and nothing it `publishes` has its role
  granted nothing of `_cufflink`: no `USAGE`, no
  enqueue function and no `service_roles` row. Provisioning still takes the
  shared `outbox_enqueue_many` from it and unmaps any other role mapped to
  the service, as it does for every role. Its route audit records are
  written in the platform's own session. `db-role verify` no longer
  requires those grants of it, and reports a role that holds them as
  `EXCESS`, with the `REVOKE` that takes each back, without failing it
  ([database roles](db-roles-and-secrets.md)). Existing grants are kept.
  A deploy that adds a table or `publishes` grants a verified role before
  the version serves, whatever the tenant's `db_roles` policy, and fails
  the deploy when it cannot. A guest with no served table (only
  `private_tables`, or an adopted schema with none served) that calls
  `_cufflink.outbox_enqueue_own` from its SQL must now declare `publishes`
  ([outbox](outbox.md#enqueueing-from-a-guest)); without it, a role bound
  from now on is refused the call.

## Changes in v0.35.0

The guest memory budget and route concurrency limits
([features](#features-added-in-v0350)), with `WASM_MEMORY_BUDGET_MODE`
`warn` by default. v0.34.0 was versioned but never published, so its
licence change below first ships in this release.

Also the first release of `cufflink-model` (0.1.0), which runs trained text
classifiers inside a service, with a Python toolkit in `ml/` to train and
export them ([Text classifiers](models.md)). It's a separate crate with no
platform feature; services that don't depend on it are unaffected.

## Changes in v0.34.0

No new module-declared feature and no change in behaviour. The platform and
server components (`platform`, `worker`, `web-runner`, `ext-runner` and the
crates they are built from) are licensed under the Elastic License 2.0; the
published crates and `examples/` are MIT OR Apache-2.0
([license](../README.md#license)).

## Changes in v0.33.1

No new module-declared feature.

- A caller holding `roles:manage` may read another user's roles and
  permissions (`GET /api/tenants/{t}/users/{u}/permissions`), as it may
  already assign and unassign them. v0.32 had limited the read to the user,
  deploy authority and service accounts.
- The web runner image runs apps on Node 22.
