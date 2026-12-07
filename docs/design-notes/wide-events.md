# Wide events: one structured event per handler run

Accepted. Issue #140. PRs 1–6 of section 13 are merged (#145, #142, #147,
#148, #149, #157); this note describes what they built, and the rest as
designed.

A handler run leaves no single record of what happened today. The status
and the duration exist only as metrics. A guest can log only prose. The
request id stops at the platform's edge. This note designs the "wide event"
(also called the canonical log line) for Cufflink:

- one structured record for each run of a handler, built during the run and
  emitted once when it ends;
- the same fields on the run's root span;
- a guest API that adds business fields to it;
- structured fields on guest log lines;
- one request id from the first hop to the last consumer.

Section 16 records the owner's decisions. Nothing in this note is left to
the implementation to decide. The
implementation leaves no todo and no partial path behind. It writes no
comment that is not strictly needed, and it duplicates no code: where two
paths do the same thing today, they become one (sections 4.3 and 7.3).

## Outcome

- **One record per run.** Every run that table 2.1 says emits (an HTTP
  request under `/svc/`, a NATS message, a schedule fire, a worker job, a
  failed or stopped event-stream reduction and an `on_migrate` run) ends in
  one OTLP log record, `cufflink.event=run`. The exceptions are the ones
  table 2.1 and section 2.3 list: `_meta/health` and everything outside
  `/svc/`, a passed-over fire, a delivery that never started or was
  deferred, and an idle schedule run. It carries:
  - the scope (tenant, service, version, handler, kind);
  - the route, the method and the status, or the subject, the consumer and
    the delivery attempt;
  - the duration and the outcome (`ok`, `refused`, `failed` or
    `cancelled`), plus the error class when the run failed;
  - the request id, the trace and the span;
  - the verified caller and the claims the service names;
  - the run's database, fetch, service-call and publish counts and times;
  - the deployment's commit and the platform's version;
  - every field the guest added.

  It is logged at `info`, or at `error` when the run failed. The same fields
  go onto the run's root span as attributes.
- **Guests add context in one line.** `event::set("order.id", id)` puts a
  typed field on the current run's event and span. Keys are namespaced, the
  platform's prefixes are reserved, and the key count and value size are
  bounded per run. A guest log line can carry fields too:
  `log::info_with("…", &[("order.id", id.into())])`. Both need the platform
  feature `wide_events`. The string-only `log::*` keeps working, byte for
  byte.
- **Less noise.** Five lines are removed: `Executing WASM … handler`,
  `… completed: <response preview>`, `Schedule … failed`, `Subscription
  handler error for …` and `A fire's job is enqueued` (6.2). A schedule run
  that did nothing says so with `event::idle()` and emits no record.
  tower-http's `response failed` line for a 5xx is kept outside `/svc/`
  (section 3).
- **One request id end to end.** An incoming `X-Request-Id` is kept only when
  it is well formed; otherwise the platform mints one. Every log record
  carries the id. It travels:
  - on NATS publishes, as an `X-Request-Id` header;
  - with the outbox rows the platform writes, stored with the row, and with
    a guest's own rows when it passes `event::run_headers()`;
  - on worker jobs, service calls and extension calls;
  - on outbound fetches, unless the guest set its own.

  A consumer's event names the request that caused it.
- **Metrics unchanged.** Every existing series keeps its name, labels and
  values. One counter is added (section 5.5).

## 1. What the platform does today

Line numbers are those of `main` once PRs 1–5 merged. Where those PRs
changed a fact, the row says what the code does now.

| Fact | Where |
|------|-------|
| The guest log import takes a level and a string. The host logs it as `"[wasm] {}"` at the guest's level, target `cufflink::guest` (PR 6). Under `wide_events`, `cufflink_log_fields` logs a line with fields under the same target (6.1) | `cufflink-fn/src/log.rs`, `platform/src/wasm_runtime/host/log.rs` |
| Guest lines run inside the `wasm_handler` span, which carries the scope; the `[wasm]` lines therefore carry `cufflink.*` and the trace | `platform/src/wasm_runtime/mod.rs:1026-1032`, `telemetry/src/scope.rs:156-200` |
| An OTLP log record is stamped with the scope and the trace and span ids by `ScopeLogProcessor`, from a thread-local `EventScope` the `ScopeLayer` sets around each event. Records of the targets `cufflink::run` and `cufflink::guest` are built by the `ScopeLayer` itself (2.4) | `telemetry/src/scope/layer.rs:85-170`, `322-340`, `telemetry/src/scope/logs.rs` |
| The request span holds `http.method`, `url.path` and `otel.status_code`, and the scope's `request.id` (7.2). It is renamed `{tenant}/{service}/{leaf}`, or `{tenant}/{leaf}` for a scope that names no service (`_jobs`), once a handler resolves it. `http.request.method` and `http.response.status_code` are set by the run's `finish`, or by `record_response` on a request that leaves no record (8) | `platform/src/telemetry.rs:153-196` |
| `TraceLayer` opens the request span and records nothing on it (`on_response(())`). It keeps tower-http's other defaults: `on_request` and `on_eos` log at debug, which the default filter drops, and `on_failure` logs `response failed` at error, with the status and the latency. Its classifier (`Unrecorded`, PR 6) counts no 5xx answer as a failure on a path that leaves a run record (`middleware::run::emits`), so the line is written for a 5xx outside `/svc/` and for `_meta/health` (section 3) | `platform/src/app/layers.rs` |
| Every request under `/svc/` but `_meta/health` leaves one `cufflink::run` record (section 4). The custom route's `Executing WASM handler '<h>'` line is gone | `platform/src/middleware/run.rs` |
| Every run table 2.1 says emits (a subscription message, an inline schedule fire, a worker job, a failed or stopped reduction, an `on_migrate` run) leaves one `cufflink::run` record, through one guard, `runs::Running` (2.4). The `Executing WASM <kind> handler`, `completed:`, `Schedule … failed`, `Subscription handler error` and `A fire's job is enqueued` lines are gone (6.2) | `platform/src/runs.rs` |
| `PlatformError::into_response` calls `report`, which logs `Database error: {:?}` (`Database`, and `DatabaseOp` at 5xx), `Pool error: {:?}` and, for `Eyre`, `Internal error: {:?}` at error. The `Debug` of a Postgres error can hold row values | `platform/src/errors.rs:98-100`, `185-198` |
| `db.v2.*` spans carry `db.system.name`, `db.operation.name`, `db.response.returned_rows` for a query, and `error.type` on failure (2.6, PR 6) | `platform/src/wasm_runtime/host/db_v2/mod.rs` |
| `middleware::request_id::accept` keeps the first incoming `X-Request-Id` that is well formed, mints one otherwise, and writes the chosen id onto the request; the response echoes it. `CUFFLINK_REQUEST_ID_INBOUND` sets the rule (7.1) | `platform/src/middleware/request_id.rs`, `app/layers.rs:251-258` |
| The request id is the scope's sixth attribute: every span and record under a run carries it. It also reaches the custom-route audit record and the outbox's audit rows | `telemetry/src/scope.rs`, `platform/src/telemetry.rs:168-170`, `router/custom/dispatch.rs:375-381`, `outbox/emit.rs:63,140` |
| `traceparent`, `tracestate` and `X-Request-Id` travel together. Every outbound path goes through `telemetry::inject_current_context` or `traced_nats_headers`: NATS publishes, the outbox (headers stored with the row), worker dispatch, jobs, extension calls, fetches and service calls. A `traceparent` or `tracestate` a guest sets is dropped; a guest's `X-Request-Id` is dropped except on a fetch (7.3) | `platform/src/telemetry.rs:198-333`, `host/nats.rs:190-215`, `255`, `host/http.rs:123`, `270`, `590`, `host/service_call.rs:328`, `worker_dispatch.rs:153,225`, `router/jobs/mod.rs:98,263`, `host/ext.rs:246` |
| An in-process service call opens its own `request_span` and serves the callee through `run::serve`, the function the HTTP layer `run::http` serves every request through, so the callee leaves its own record (4.3) | `platform/src/wasm_runtime/host/service_call.rs:374-381`, `middleware/run.rs:25-65` |
| `telemetry::running` keeps the run's `RunEvent` and the route a handler resolved in the task-local `RUN`. `run::http` labels `cufflink_http_request_duration_seconds` with that route | `platform/src/telemetry.rs:59-91`, `middleware/run.rs:25-40` |
| Host functions are grouped into features (`HOST_FEATURES`). A module declares the SDK features it uses in its `cufflink.features` section, and a platform that does not advertise one refuses the deploy | `platform/src/wasm_runtime/host/mod.rs:530-597`, `cufflink-fn/src/features.rs` |
| The SDK's native build routes host calls to a thread-local `HostSet`, which the `test-host` feature installs. Off wasm, `log::*` is a no-op | `cufflink-fn/src/host/mod.rs`, `cufflink-fn/src/log.rs:35-38` |
| `cufflink_testkit::otlp::Capture` receives a platform's OTLP export in integration tests | `platform/tests/telemetry_scope.rs` |
| A subscription's `ack` defaults to `always`: every answered delivery is `Outcome::Ok`, whatever its status. Only `on_success` reads the answer (`answered`) to settle the delivery; the run's record reads it under either mode (2.3) | `types/src/manifest/subscription.rs:78-85`, `nats_manager/subscriptions.rs:604-614` |
| The platform's own outbox rows (CRUD events, audit, webhooks) go through `_cufflink.outbox_enqueue_own` whenever the service has a role of its own (`RoleMode::SetLocal`, `Login`), with the headers `traced_nats_headers` gave at write time | `outbox/writer.rs:112-146`, `outbox/emit.rs:383` |
| A guest that enqueues in its own transaction calls the same function from its SQL. The function takes arrays (`TEXT[], TEXT[], BYTEA[], JSONB[], UUID[]`) and stores each row's `headers` as given, so those rows carry whatever the guest passed, usually nothing | `platform/tenant_migrations/V2__service_enqueue.sql` |
| A tenant migration a platform does not embed fails its plan (`PlanError::Missing`): the outbox's bootstrap and the relay's leader then refuse the tenant | `migrate/src/plan.rs:99-102`, `outbox/bootstrap.rs:117-133`, `outbox/relay.rs:475-478` |
| The worker runs guests through the platform crate's `WasmEngine`, so it links the host functions of its own release | `worker/src/main.rs:143` |
| `cors_layer` already exposes every response header (`expose_headers(Any)`) under an origin list, and `permissive` does too | `platform/src/app/layers.rs:149-158` |

## 2. The run and its event

### 2.1 What a run is, and which runs emit

A **run** is one unit of work a binary does for a service. Its event is
emitted by the binary that did the work, when the work ends.

| What runs | Root span | Emits | When |
|-----------|-----------|-------|------|
| A request to a custom route, a table, GraphQL, `_meta/*` other than `_meta/health`, or a job poll | `request` | yes | when the response head is ready |
| An event-stream request (SSE) | `request` | yes, kind of its route | when the stream opens (the response head). Its close stays the existing `sse_close` span. Emitting at close would keep a run open for hours and lose the record to a restart |
| A request under `/svc/` no handler resolved (`METHOD unmatched`), or one answered before a handler ran (429, 413, 503, a CORS preflight) | `request` | yes, unscoped | when the response head is ready |
| `_meta/health` | `request` | **no** | a probe: gateways and monitors poll it every few seconds for each service. It stays a metric |
| Anything outside `/svc/`: `/health`, `/ready`, `/metrics`, the management and runner APIs (`/api/*`), and unknown paths | `request` | **no** | these are not runs of a tenant's handler. Runners poll the runner API every few seconds, and a deploy is logged by the deployer. They stay metrics |
| An in-process service call | the callee's `request` | yes, the callee's event | as a request (section 4.3) |
| A subscription message, to a guest handler or to one of the platform's own (`delete_cascade`, `update_field`, `webhook`) | `subscription` | yes | once its delivery is settled, which alone knows whether it was deferred or dead-lettered; its duration stops when the handler answers or fails (2.2) |
| A schedule fire run inline | `schedule` | yes, unless the run is idle (section 6.2) | as a subscription message |
| A schedule fire enqueued as a job | `schedule` | only when the enqueue fails (`failed`, `error.type=enqueue`) | the job is the fire's unit of work: its record, on the worker, carries `cufflink.schedule.name` and `cufflink.job.id` (not `fire_at` or `catch_up`), and an idle job emits none (section 6.2) |
| A schedule fire passed over (`superseded`, `Coalesced`) | `schedule` | no | the handler did not run; `cufflink_schedule_runs_total` counts it |
| A worker job (`worker_route`, `hook`, `job`) | `worker_job` | yes, on the worker | when the job ends: as a subscription message for an async or long job, at once for a sync job |
| An event-stream reduction | `sse_event` | only when it fails or is stopped | a reducer runs once per open stream per message: success stays a span (2.3) |
| `on_migrate` | `on_migrate`, under the deploy | yes | when the handler ends |
| A before or after hook run in the request | inside `request` | no record of its own | its fields and tallies go on the request's event |
| An outbox relay pass, a backup job, a reconcile, a deploy | their own spans | no | they are not handler runs; their logging is unchanged |

A sync worker route therefore leaves two records: the platform's request
event (route, status, caller) and the worker's job event (the guest's
fields). They share the request id and the trace. Merging them would make
the request's record depend on a reply that a timeout can lose. One record
per binary and per unit of work is the rule that always holds.

### 2.2 The fields

Names follow the OpenTelemetry semantic conventions where a stable or
current one exists. Everything the platform owns that has no convention
lives under `cufflink.`, so no platform field can collide with a guest's
(section 5.3). The column "Loki" is the name a query uses: Loki turns every
`.` into `_` in structured metadata.

**Always**

| Attribute | Type | Loki | Value |
|-----------|------|------|-------|
| `cufflink.event` | string | `cufflink_event` | `run` |
| `cufflink.tenant`, `cufflink.service`, `cufflink.version`, `cufflink.handler`, `cufflink.kind` | string | `service_namespace`, `service_name`, `service_version`, `cufflink_handler`, `cufflink_kind` | the scope, as every scoped record carries it (`docs/observability.md`, "The scope"). The collector moves the first three to the resource. An unresolved request carries none |
| `cufflink.outcome` | string | `cufflink_outcome` | `ok`, `refused`, `failed` or `cancelled` (section 2.3) |
| `cufflink.duration_ms` | double | `cufflink_duration_ms` | from the run's start to its end, to the microsecond. A request ends when its response head is ready; a message, schedule or job run ends when its handler answers or fails (`Running::ended`), not when the delivery is settled (#149, PR 5) |
| `request.id` | string | `request_id` | section 7 |
| trace id, span id | record fields | `trace_id`, `span_id` | the root span's, so the record opens its trace |
| `cufflink.commit` | string | `cufflink_commit` | the deployment's `commit_hash` as the registry holds it; absent when the deploy named none |
| `cufflink.platform.version` | string | `cufflink_platform_version` | the binary's release, `cufflink_telemetry::release()`: the build's `CUFFLINK_VERSION`, as `/api/version` reports it, or `<crate version>-dev` |
| `deployment.environment.name`, `cufflink.component`, `service.instance.id` | resource | label, label, metadata | the first two are already on the resource. `service.instance.id` is on the resource from `HOSTNAME`, so a fault confined to one replica can be found; it is absent when `HOSTNAME` is unset or empty, and one named in `OTEL_RESOURCE_ATTRIBUTES` wins |

**HTTP** (requests, including SSE opens and in-process calls)

| Attribute | Type | Value |
|-----------|------|-------|
| `http.request.method` | string | the method, from the set the metrics name. A method outside it is `_OTHER`, as semconv asks; the metric's own label for it stays `other` |
| `http.route` | string | the route template the handler resolved, relative to the service and always starting with `/`: the declared path, its parameters as `:name` (`/orders/:id/confirm`), or `/_fn/{handler}` under `_fn`; CRUD's `/{table}`, `/{table}/:id`, `/{table}/batch`, `/{table}/stream`, `/graphql` and `/graphql/schema`, and `/:id` (or `/:id/:id`) for a table the service does not serve, as its span name is; `/_meta/{leaf}`; `/_jobs/:id`; a public document's `/{mount}/*file`. Absent when unresolved |
| `http.response.status_code` | int | the status |
| `user_agent.original` | string | the `User-Agent`, cut to 256 bytes |

`url.path` and the query string are **not** on the event. A generic platform
cannot know which segment of a path is a token, an email or an id. The route
template is bounded, and a guest adds the ids that matter as fields. The
request span keeps the `url.path` it exports today (section 8).

**Messaging** (subscription messages)

| Attribute | Type | Value |
|-----------|------|-------|
| `messaging.system` | string | `nats` |
| `messaging.destination.name` | string | the message's subject |
| `messaging.consumer.group.name` | string | the durable consumer |
| `messaging.message.id` | string | the `Nats-Msg-Id` header, when the publisher set one |
| `cufflink.delivery.attempt` | int | JetStream's delivered count |

**Schedules and jobs**

| Attribute | Type | Value |
|-----------|------|-------|
| `cufflink.schedule.name` | string | the schedule |
| `cufflink.schedule.fire_at` | string | the fire's instant, RFC 3339 |
| `cufflink.schedule.catch_up` | bool | whether the fire was caught up |
| `cufflink.job.id` | string | the job a fire enqueued, on the fire's span, or the long-running job a worker ran |
| `cufflink.job.kind` | string | `sync`, `async` or `long` (worker) |

**Caller** (section 2.5)

| Attribute | Type | Value |
|-----------|------|-------|
| `user.id` | string | the verified subject (`sub`) |
| `cufflink.auth.method` | string | `jwt`, `api_key` or `service` |
| `cufflink.auth.api_key_id` | string | the key's id, for `api_key` |
| `cufflink.auth.service_account` | bool | the token is a service account's |
| `cufflink.caller.service` | string | the calling service, for a service call |
| `cufflink.caller.delegated` | bool | the call carries the end user (`as_caller`) |
| `cufflink.claim.<name>` | string, int, double or bool | each claim the manifest names (section 2.5) |

**Tallies** (section 2.6)

| Attribute | Type | Value |
|-----------|------|-------|
| `cufflink.db.calls`, `cufflink.db.duration_ms` | int, double | guest database calls (`db_call`, `db_query`, `db_execute`, …) and a CRUD route's own statements |
| `cufflink.http.calls`, `cufflink.http.duration_ms` | int, double | outbound fetches |
| `cufflink.service_calls`, `cufflink.service_call.duration_ms` | int, double | service calls |
| `cufflink.nats.published` | int | NATS publishes and requests |
| `cufflink.wasm.wait_ms` | double | time spent waiting for admission before the guest started |
| `cufflink.event.dropped` | int | guest fields refused by sections 5.3 and 5.4; absent when none |
| `cufflink.event.truncated` | int | guest string values cut to the limit (5.3); absent when none |
| `cufflink.idle` | bool | the guest called `idle()` on a run whose record is still emitted (6.2) |
| `cufflink.answered.status` | int | the status a subscription's guest answered, when it answered one |
| `cufflink.delivery.dead_lettered` | bool | the run's message or job was dead-lettered and its dead letter filed (2.3) |

A tally is present only when non-zero, so a run that queried nothing has no
`cufflink.db.calls`.

**Failure** (section 2.7)

| Attribute | Type | Value |
|-----------|------|-------|
| `error.type` | string | the class of the failure (section 2.7); only on `failed` and `cancelled` |
| `cufflink.error.message` | string | the platform's own text for the failure, cut to 512 bytes |
| `cufflink.error.code` | string | the guest's domain code, set with `event::error_code` (section 5.2); any outcome |

`error.message` is deprecated in the semantic conventions in favour of
domain attributes, and `error.type`'s own note asks for domain-specific
attributes for domain error identifiers. A name under `error.` that the
conventions do not define could be given another meaning by a later
release of them. So the platform's text is `cufflink.error.message`, and the
guest's code, which the platform writes for it, is `cufflink.error.code`.

**The guest's fields** follow, under the rules of section 5.3.

The record's **body** is a short sentence for people reading Loki. All its
facts are also fields, and nothing parses it:

```text
POST /orders/:id 422 refused 12.4ms
subscription on_order_created ok 3.1ms
schedule sweep failed 30001.0ms: WASM execution timed out after 30s
```

### 2.3 Outcome and level

`info` for `ok`, `refused` and `cancelled`, and `error` for `failed`. The
level is the record's severity, so Loki's `detected_level` and
`cufflink logs --level` follow it.

**HTTP**

| Answer | Outcome | `error.type` |
|--------|---------|--------------|
| 1xx–3xx | `ok` | — |
| 4xx | `refused` | — |
| 5xx | `failed` | the status (`500`, `503`, …), or a finer class when the platform knows one (section 2.7) |
| the client went away before the head was ready (the future is dropped) | `cancelled` | `cancelled` |
| a Rust panic in the run | `failed` | `internal` (#149, PR 5) |

**Subscriptions and inline schedules** (`nats_manager::delivery::Outcome` and `HandlerFailure`)

The run's outcome is read from what the handler did, never from the ack
mode. Under `ack = always`, the default, every answered delivery is
`Outcome::Ok` and is acknowledged. The root therefore reads the guest's
answer with the same `guest_response::answer` that `on_success` uses, and
passes its status to `finish` as `RunEnd::Delivery`'s `answered`. `finish`
counts a 4xx answer `refused` and a 5xx `failed`, while the `Decision`
stays `Ack`. The answered status is `cufflink.answered.status`.

`RunEnd` speaks telemetry's own words, because `cufflink-telemetry` cannot
depend on the platform crate that defines `Outcome`, `Decision` and
`HandlerFailure`. The platform reads what the handler did as a
`runs::Ended` (`Ran { settled, answered }`, `Overloaded`, `Cancelled`,
`NotStarted` or `Enqueued`), where `Settled` is `Handled` (the answered
status still decides), `Refused`, `Failed { class, message }` or
`Interrupted`. Once the delivery is settled, `Ended::end(Settlement)` turns
it into the `RunEnd`: the `Settlement` (`Deferred`, `Settled` or
`DeadLettered`) is what decides whether a run refused for capacity is a run
at all, and whether it was dead-lettered. The table below is that mapping.

| What happened | Outcome | `error.type` | Record |
|---------------|---------|--------------|--------|
| `Outcome::Ok` | `ok` | — | yes, or none for an idle schedule run |
| `Outcome::Terminal`, the guest answered 4xx | `refused` | — | yes |
| `Outcome::Terminal` from `DeliveryControl::Terminal` (the guest gave the message up) | `refused` | — | yes |
| `Outcome::Invalid` (the payload is not JSON or not a fire) | `refused` | — | yes |
| `Outcome::Retry` from `DeliveryControl::RetryAfter` (the guest asked) | `refused` | — | yes. The guest chose to wait, so it is not a fault |
| `Outcome::Retry`, the guest answered 5xx or an unreadable answer | `failed` | the status, or `invalid_answer` | yes |
| `HandlerFailure::Failed`: a trap, an out-of-memory, a timeout, or a fault of the platform's before the guest ran (a module not loaded) | `failed` | `ExecutionError::class` through `Ended::unanswered`, the one classification every kind of run uses (2.7); `internal` for the platform's fault | yes |
| a Rust panic in the run, before its handler ended | `failed` | `internal` | yes |
| `HandlerFailure::Settled` (undelivered with an answer) | `failed` | `runtime`, whatever its status does to the delivery | yes |
| `HandlerFailure::Interrupted`, or `Outcome::Interrupted` (shutdown in the run) | `cancelled` | `interrupted` | yes |
| `HandlerFailure::NotStarted`, or `Outcome::NotStarted` (the binary was stopping before the handler started) | — | — | **no**: the handler never ran, and the redelivery is its run |
| `HandlerFailure::Deferred`, `Outcome::Deferred` (capacity), put off within the deferral limit (`Decision::Nak`, `Settlement::Deferred`) | — | — | **no**: `cufflink_wasm_*` metrics count it, and the redelivery is its run |
| `HandlerFailure::Deferred`, `Outcome::Deferred`, given up once its deliveries run out (`Settlement::Settled`, or `DeadLettered` when its dead letter is filed) | `failed` | `503` | yes |
| A platform handler (`delete_cascade`, `update_field`, `webhook`) that returns an error | `failed` | `runtime`, with no `cufflink.error.message` | yes |

Capacity ends a run of any kind the same way: `failed` with
`error.type=503`, unless its delivery is deferred. `Ended::unanswered`
reads an `ExecutionError::Overloaded` as `Ended::Overloaded` with class
`503` and `execution_message`'s text for it, whether the guest had started
(`ran: true`) or not. `Ended::end` then makes it no record when the
delivery is deferred and a `failed` run with `error.type=503` otherwise,
with `cufflink.delivery.dead_lettered=true` when its dead letter is filed.
Where the deferral limit lies is the delivery's: a message, an inline fire
and an async job are given up once JetStream's deliveries run out
(`delivery::decide`); a long-running job once it has used the capacity
deferrals it is allowed (`capacity_deferrals_allowed`), after which each
overload spends an attempt. A sync job, a reduction and an `on_migrate`
run are never deferred, so an overload always records `failed` with `503`.
The last two reach it through `Ended::errored`: the overload has already
become `PlatformError::RetryLater`, so the record's message is its text
(`guest capacity exhausted; the request was not run`, or `… while the
request ran; it may have been partly applied`).

The mapping from what the handler did to `Ended` (`HandlerOutcome::ended`,
`HandlerFailure::ended`) and `Ended::end` have no wildcard arm, so a
variant added later fails to compile until it is mapped. The readings of
an `ExecutionError` and the settlement rules do end in a catch-all, by
design: `Ended::stopped` reads every execution error it does not name as a
failure of its own class; `HandlerFailure::unanswered` makes every one it
does not name `HandlerFailure::Failed`; a long-running job's `unanswered`
(`router/jobs/state.rs`) fails the attempt of every one it does not name
as a handler error; and `pump::settlement` and `long_jobs::settlement`
count every delivery that was neither deferred nor dead-lettered as
`Settled`. The ack mode never enters the mapping, and the
mapping is tested with the outcome each ack mode gives.

A dead-lettered message or job is a `refused` or `failed` run with
`cufflink.delivery.dead_lettered=true`, set only once its dead letter is
filed: the pump sets it when the dead letter is published, and not when
there is no dead-letter queue or its publish fails (the message is then
terminated, or redelivered, and the record does not carry the attribute,
which is present only when `true`); a long-running
job sets it only when `dead_letter::file` filed one. A schedule fire whose
job cannot be enqueued is `failed` with `error.type=enqueue`. The cause of
a platform handler's failure or of a failed enqueue is logged as a separate
error-level line inside the run's span, beside its record, as the
`Database error` lines are (2.7, 6.2). The enqueue's record carries only
the platform's own text, and the platform handler's none.

`Subscription handler error for <subject>: <reason>` is gone (6.2): the
run's `failed` record, at error, carries the same facts. Its `reason` could
quote a guest's answer, which never enters a record (2.7).

**Worker jobs**: by the job's result, as for subscriptions, with one
difference: a long-running job whose answer is not a valid envelope
completes with that answer as its result, so its record is `ok`, where a
subscription's or a sync or async job's is `failed` with `invalid_answer`.
A long-running job whose result is too large to read fails, and its record
is read by `Ended::unanswered` from the refusal: `503` or `out_of_memory`
for the memory budget, `invalid_answer` past the answer's cap. A job whose
module is not loaded is `failed` with `internal`. A job whose payload does
not parse, whose deployment cannot be read or is unknown, or whose identity
does not match its deployment is not a run of the guest and leaves no
record; a refused identity stays the existing
`cufflink_worker_job_identity_mismatch_total` and warning.

**`on_migrate`**: its execution error reaches the run as a
`PlatformError`, so `Ended::errored` reads it. One its execution stopped
ends as any run that execution stops, in a hook's words (`Hook execution
error: WASM trap: unreachable`); one refused for capacity is `failed` with
`503` and `retry_later`'s text; a fault of the platform's is `failed` with
`internal`; and one the guest answered with anything but a 2xx, or with a
2xx whose body carries a string `error`, is `failed`, not `refused`, with
the status the deploy answers for it (`401`, `403`, `404`, `422`, and `400`
for any other status, a 5xx included) as its `error.type` and no message,
since the words are the guest's: such a hook fails its deploy.

**Failed reductions**: a reduction its execution stopped ends as any run
that execution stops: `failed` with the execution's class (`trap`,
`deadline_exceeded`, `internal` for a failure a worker answered and
`deadline_exceeded` for a worker that timed out, `503` for want of
capacity), `cancelled` with `error.type=interrupted` for a shutdown and
with `cancelled` for a cancellation, and no record when the
binary was stopping before it started. One whose request the memory budget
has no room for is `failed` before the reducer runs, as a request is
(`request_text`, through `router::request_refused`): `503` while the budget
is spent, `out_of_memory` when the request alone passes its service's
share, and `internal` when the request cannot be written for any other
reason. One whose answer is not a reduction is `failed` with
`reducer_failed`, and one that answered a state over its limit with
`state_over_limit`. A reduction that succeeds finishes `RunEnd::Reduced`,
which records nothing, and so does one whose future is dropped before it
ends (`Running::abandoned_as(…, RunEnd::Reduced)`), unless a panic dropped
it.

### 2.4 How it is emitted

**The accumulator.** `cufflink_telemetry::run::RunEvent` is a cheap,
cloneable handle (`Arc<Mutex<RunFacts>>`) to the run's facts: its kind, the
attributes set so far, the tallies, the idle mark, the drop count and its
start time. Only one thread writes at a time (the host functions of one
guest, or the request task), so the lock is never contended. It is a handle,
not a value returned with the guest's output, because the fields a guest
set before a trap or a timeout must survive the failure. Those are the runs
whose fields matter most.

- The root of each run (table 2.1) creates the `RunEvent` and finishes it.
  A schedule's run, inline or as a fire's job, is created with
  `RunEvent::scheduled(root)`; every other run with `RunEvent::new(root)`.
  Whether `idle()` can leave a run unrecorded is fixed there (6.2).
- `Invocation` gains `event: RunEvent`, and `HostState` holds it, so every
  host function of the guest reaches it directly. A retry for capacity
  happens before the guest starts, so it has set nothing.
- On the HTTP path the `tokio::task_local!` `RUN` (`telemetry.rs:59-91`)
  holds the request's `RunEvent` and the route name, through
  `telemetry::running`.
  - `telemetry::resolve(Resolved { scope, leaf, route, commit })` records
    `http.route` and `cufflink.commit` on it, and the scope on the request
    span. The record takes the scope from stamping (2.4), like every record
    under the span, and the span exports it when it closes.
  - Route authorization records the caller, where the principal and the
    manifest's claims are both known (2.5).
  - Every statement a tenant session runs under it is tallied (2.6).
  - Dispatch hands it to the guest's `Invocation` (PR 6).

**Emission is one function**, `RunEvent::finish(self, end: RunEnd)`. It
computes the outcome, level and body from `RunEnd`, sets every attribute on
the root span, and emits the record. It emits once, whichever clone calls
it:

```rust
pub enum RunEnd {
    Http { status: u16, failure: Option<Failure> },
    Cancelled,
    Delivery { settled: Settled, answered: Option<u16>, dead_lettered: bool },
    Failed(Failure),
    Enqueued { job_id: Uuid },
    Reduced,
    NotStarted,
}

pub struct Failure { pub class: ErrorClass, pub message: String }

pub enum Settled {
    Handled,
    Refused,
    Failed { class: ErrorClass, message: Option<String> },
    Interrupted,
}
```

- `Http`'s `failure` is the `ErrorClass` the response carries (2.7) and the
  message the client received.
- `Enqueued` sets the root span's attributes and emits no record: the job's
  own record is the fire's (table 2.1).
- `Reduced`, an event-stream reduction that succeeded, sets the root
  span's attributes and emits no record (table 2.1).
- `NotStarted` records nothing: the handler never ran (2.3).
- `Settled::Failed`'s `message` is the platform's own text for the failure,
  when it has one (2.7).
- `RunEvent::ended()` marks where the run's work ended: the duration runs
  to the first mark, or to `finish` when nothing marked it (2.2).
- **The record** is one `tracing` event, target `cufflink::run`, at `INFO` or
  `ERROR`, emitted inside the root span. Its message is the body. It has one
  field, `cufflink.attributes`, which holds the attributes as a JSON object
  encoded as a string, because `tracing-subscriber`'s JSON formatter cannot
  nest a field. That field is what the stdout JSON line shows, so stdout
  carries the whole event as every other line is carried.
- **The OTLP record** is built by the existing `ScopeLayer`. For an event of
  target `cufflink::run` or `cufflink::guest` (6.1), `on_event` builds the
  `SdkLogRecord` itself and emits it through a logger of the same provider
  as the bridge: each entry of `cufflink.attributes` becomes a typed
  `AnyValue`, and the string itself is not exported. `stamp` then adds the
  scope and the trace, as for every record. Every other event goes through
  the bridge as before. The SDK's `SdkLogRecord` cannot remove an attribute
  the bridge has added, so the layer never hands these two targets to it.
- **The root span** receives the same attributes through
  `OpenTelemetrySpanExt::set_attribute`, typed (`KeyValue` with `i64`, `f64`,
  `bool` or string values). Its status becomes an error for `failed`, as
  `record_response` and `failing` already do.
- A `RunEvent` dropped without `finish` emits nothing and is a bug; a debug
  assertion catches it in tests.
- **One guard, every kind of run.** The platform's roots hold the event in
  a `runs::Running`, whose `Drop` finishes a run dropped before it ended:
  as its root said when it began (`Running::new`: `cancelled`, the
  `cancelled` row of 2.3; a reduction's `Running::abandoned_as(…,
  RunEnd::Reduced)`: no record), or, when `std::thread::panicking()`,
  `failed` with `error.type=internal` and `cufflink.error.message` "the
  platform panicked during the run". HTTP's `Finishing` holds a
  `Running`, so a request, a message, a fire, a job, a reduction and an
  `on_migrate` run (held across the hook's await; the deploy job's
  `catch_unwind` (`deployer/job.rs`) catches the panic only after
  `Running`'s `Drop` has recorded it) all take this one path. `Running::ended(Ended)` marks the end of the
  handler's work and hands over to an `Ending`, which the delivery's
  settlement finishes; an `Ending` dropped first, a panic's drop included,
  is finished as `Settlement::Settled`, since its handler had already
  ended.

`RUST_LOG` filters `cufflink::run` like any target. The default filter
`info,cufflink_<component>=debug` passes it. An operator who sets
`cufflink::run=off` turns the records off and keeps the span attributes.

### 2.5 The caller

The platform records who called, from the identity it verified. It never
records who a body says called.

- `user.id` is the token's `sub`.
  - The `user.*` registry is the current semantic convention.
  - `enduser.*` has moved out of the registry to the client-side conventions.
- `cufflink.auth.method` is `jwt`, `api_key` or `service`. An API key adds
  `cufflink.auth.api_key_id`, the key's id, never the key; a partner API key
  is an `api_key` too, with its own id. A service account adds
  `cufflink.auth.service_account`.
- A service call adds `cufflink.caller.service`, and `cufflink.caller.delegated`
  when it carries the end user.
- A consumer, a schedule or a job has no caller. A job that carries an
  `AuthSnapshot` records its `sub` as `user.id`.
- `middleware::run::Caller { user, partner, call }` records these on the
  current run, with the manifest's claims, at route authorization, `_meta`
  and `_jobs`: the auth extractor does not know the service's claims.

**Names, emails and usernames are never recorded.** `AuthUser.name`,
`email` and `preferred_username` stay off the event, the span and every
line.

**Claims are opt in, per service, in the manifest:**

```rust
// types/src/manifest/service.rs
#[serde(default, skip_serializing_if = "Observability::is_empty")]
pub observability: Observability,

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observability {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub claims: Vec<String>,
}
```

```rust
cufflink::service! {
    name: "orders",
    observability: { claims: ["org_id", "account_id"] },
    …
}
```

- Each named claim whose value is a string, a number or a bool becomes
  `cufflink.claim.<name>`. A string is cut to 256 bytes. An array, an object
  or a missing claim records nothing.
- The `service!` macro, at build time, and the deploy validator refuse a
  manifest that:
  - names more than 8 claims;
  - names a claim that is not `[a-z][a-z0-9_]{0,63}`;
  - names one of the identity claims of OpenID Connect:
    - `email`, `email_verified`, `name`, `given_name`, `family_name`,
      `middle_name`, `nickname`;
    - `preferred_username`, `phone_number`, `phone_number_verified`,
      `address`, `birthdate`, `picture`, `profile`, `website`;
    - `sub`, which is `user.id` already.
- It is per service, not per tenant: the service's author knows what its
  tokens hold.

### 2.6 Tallies

Each tally is two numbers on the `RunFacts`: a count and a total duration.

- **db**: each `db_call` is tallied by `telemetry::tallied_on` around
  `db_v2::call_into`, with the invocation's event, since the call runs on a
  blocking thread outside `RUN`. The v1 `db_query`, `db_execute`,
  `db_execute_all` and `db_query_read_only` are tallied once per host call
  in `on_guest_session_until`, which every one of them goes through (PR 6). On the HTTP path every statement a
  tenant session runs under `RUN` is tallied by `telemetry::tallied`
  (`tenant_sessions.rs`), so a CRUD route's statements and its hooks'
  count without a call site of their own.
- **http**: `http_fetch*` add theirs.
- **service calls**: `service_call` adds its own.
- **NATS**: `nats_publish*` and `nats_request` add theirs.
- **admission**: `admit` measures `cufflink.wasm.wait_ms`.

The `db.v2.*` spans also gain:

- `db.system.name=postgresql`;
- `db.operation.name=<op>`;
- `db.response.returned_rows` for reads;
- `error.type=<DbErrorKind>` on failure.

No statement text is recorded. A guest's SQL can carry literals, and the
platform cannot tell them apart from the parameters.

### 2.7 Errors

`error.type` is a closed set, so it can be grouped:

| Class | From |
|-------|------|
| `500`, `502`, `503`, `504`, … | an HTTP status the guest or the platform answered; for an `on_migrate` hook the guest answered with anything but a 2xx, or with a 2xx whose body carries a string `error`, the status the deploy answers for it (`401`, `403`, `404`, `422`, and `400` for any other status, a 5xx included; 2.3) |
| `trap`, `out_of_memory`, `deadline_exceeded`, `runtime`, `invalid_answer`, `interrupted`, `cancelled`, `503` | `ExecutionError::class`: a trap; the memory limit or an answer too large; the deadline; a handler not found, undelivered or a runtime fault; an unreadable answer; a shutdown (a run not started has this class too, but records nothing); a cancellation; an overload, whether the guest had started or not, which is recorded only when its delivery is not deferred (2.3) |
| `runtime` | also a platform handler's failure (`delete_cascade`, `update_field`, `webhook`), recorded with no message |
| `fuel_exhausted` | reserved in `ErrorClass` for a fuel limit; nothing produces it yet |
| `database`, `pool` | `PlatformError::Database`, `DatabaseOp` at 5xx, `Pool` |
| `internal` | `PlatformError::Internal`, `SchemaMigration`, `Eyre`, a module not loaded, a failure a WASM worker answered (its wire carries no class; only the worker's own timeout is `deadline_exceeded`), and a Rust panic in the run (2.4) |
| `enqueue`, `reducer_failed`, `state_over_limit` | as in 2.3 |

- `PlatformError::Execution { class, message, unanswered }` carries an
  execution error's class to the response; its wire body is that of
  `Internal`. `unanswered` keeps the `ExecutionError` itself, so a run
  that is not a request (a reduction, `on_migrate`) reads it as
  `Ended::unanswered` does (`Ended::errored`); a worker's failure carries
  none.
- `PlatformError::into_response` inserts a `Failure { class, message }`
  extension on the response for every class above, which the HTTP path
  passes to `finish` as `RunEnd::Http`'s `failure`.
- `cufflink.error.message` is only ever text the platform wrote: the message
  the client received (`"Internal database error"`). An execution error is
  read in the words `router::execution_message` gives a client, whatever
  kind of run it stopped: `WASM …` for a message, a fire, a job and a
  reduction (`"WASM execution timed out after 30s"`, `"WASM execution
  error: WASM trap: unreachable"`), and `Hook …` for `on_migrate`; an
  overload that reached a reduction or `on_migrate` as
  `PlatformError::RetryLater` keeps `retry_later`'s text (2.3). A
  worker's failure, which carries no execution error, keeps the platform's
  text for it (`"WASM worker error: …"`, or `"WASM worker execution timed
  out"` when the worker did not answer in time). A 5xx the guest
  answered, an answer the platform cannot read as an answer, and a
  platform handler's failure carry no message.
- It is never a `Debug` of a driver error, and never a guest's body.
- The detailed `Database error: {:?}` lines of `errors.rs:185-198`
  (`PlatformError::report`) stay as they are: error-level diagnostic lines
  in the request span. They now
  carry `request.id` (section 7.2), so they sit beside their event. Their
  text can hold row values, so it never moves into the event.

### 2.8 Deployment

`cufflink.version` (the deployment), `cufflink.commit`,
`cufflink.platform.version`, `deployment.environment.name` and
`service.instance.id` tie each run to the deploy and the replica that
served it. The worker reads the job's version and commit from the job
identity it already checks.

## 3. Volume

A record is about 1.2 KiB in OTLP with no guest fields, and up to about
5 KiB with the full guest allowance. Per service:

- **added**: one record per request, per non-idle message or fire, and per
  worker job;
- **removed**: two records of about 1 KiB per subscription message and per
  inline fire. The `completed:` line carried up to 200 characters of the
  answer, so it could hold up to 200 characters of guest data too;
- **removed**: one `Executing WASM handler` record per custom-route request;
- **removed**: every record of an idle schedule run;
- **kept outside the run records (PR 6)**: tower-http's `response failed`
  line at error for a 5xx answer (section 1). Under `/svc/` it sits beside the run's
  `failed` record, which carries the same status and duration. For a
  request that leaves no record (the management and runner APIs, the
  probes) it is the one line every 5xx gets: `PlatformError::Database`,
  `DatabaseOp` at 5xx, `Pool` and `Eyre` log a line of their own, but other
  5xx answers log nothing else. PR 6 therefore suppresses it only where a
  run record captures the failure: every path under `/svc/` that leaves a
  record (`middleware::run::emits`), so a 5xx of `_meta/health`, which
  leaves none, keeps its line. It keeps the line for a 5xx outside `/svc/`
  (the management and runner APIs, `/health`, `/ready`, `/metrics`), and
  tests both (`app::layers::tests`).

A service whose traffic is mostly idle schedules writes far fewer records.
A service with many CRUD requests, which logged nothing before, writes one
record per request.

The Loki defaults of 3.x allow 128 structured-metadata entries and 64 KiB of
them per record. These limits matter:

- One run holds at most 43 attributes of section 2.2. An HTTP run is the
  widest: the 11 that are always present, 4 of HTTP, 14 of the caller with
  8 claims, 11 tallies and 3 of failure. A message run holds at most 32,
  a job run 39.
- The resource holds 9 attributes (`event::attribute::RESOURCE`). Loki
  indexes some of them as stream labels, but the bound counts all 9 as
  metadata, so it holds under any label model.
- Loki also stores the record's own fields and its scope as structured
  metadata: `trace_id`, `span_id`, `severity_text`, `severity_number`,
  `flags`, `observed_timestamp`, `scope_name` and `scope_version`, and it
  adds `detected_level` (`event::attribute::LOKI_OWN`). That is 9 more.
- The guest's limit of 48 keys (5.4) therefore keeps a record at 109
  entries at most, 19 under the limit.
- The guest's 4 KiB of values keeps a record far under the size limit.

`telemetry/tests/run.rs` builds the widest record of each kind with every
attribute it can hold, asserts the HTTP one holds exactly 43, a message's
at most 32 and a job's at most 39, and asserts that 43 plus the 48 guest
keys, `RESOURCE` and `LOKI_OWN` stays at or under 128.

## 4. The HTTP path

### 4.1 One layer

`middleware::run::http`, which replaced `middleware::http_metrics::record`,
serves every request:

1. it serves the request through `run::serve` (4.3), which opens `RUN` and
   runs the inner service;
2. it records the existing histogram, with the same name, labels and
   values, under the route the handler resolved.

It sits directly inside `TraceLayer`, so the event is emitted in the
request span and stamps its trace. The histogram's duration excludes the
time `TraceLayer` spends opening the span, a few microseconds. Its labels
did not change.

```rust
// app/layers.rs: each `.layer` wraps the ones before it, so `run::http`
// sits inside `TraceLayer`, outside the rate limiter and CORS
.layer(axum::middleware::from_fn(middleware::run::http))
.layer(TraceLayer::new_for_http().make_span_with(…).on_response(()))
.layer(middleware::request_id::propagate_layer())
.layer(axum::middleware::from_fn_with_state(
    middleware::request_id::Accepting { inbound: state.config.request_id, keys: state.service_identity.clone() },
    middleware::request_id::accept,
))
```

Sitting outside the rate limiter and CORS is what lets a 429 and a
preflight leave their unscoped records (table 2.1).

On a request that emits no record (table 2.1: outside `/svc/`, or
`_meta/health`), `run::serve` runs the inner service and creates no
`RunEvent`; `record_response` sets the span's method and status (8). The
predicate is one function, `run::emits(path)`, unit-tested on each row of
table 2.1.

### 4.2 What reaches `RUN`

| Who | Records |
|-----|---------|
| `run::serve` | `http.request.method` and `user_agent.original` when it opens the event, and the answer when it finishes it |
| `telemetry::resolve` | `http.route` and `cufflink.commit`; the scope goes on the span, as it renames it, and reaches the record by stamping |
| route authorization, `_meta` and `_jobs` | the caller and its claims (2.5) |
| a tenant session | the tally of every statement it runs (2.6) |
| custom dispatch | hands `RUN` to the `Invocation`, and the guest's host functions write to it (PR 6) |
| `PlatformError::into_response` | a `Failure { class, message }` on the response (2.7) |

### 4.3 In-process service calls

Both paths call one function:

```rust
pub(crate) async fn serve<F>(root: &Span, request: Request, inner: impl FnOnce(Request) -> F)
    -> (Response, Option<String>)
where F: Future<Output = Response>
```

The caller opens the request span and passes it as `root`: `TraceLayer`
on the HTTP path, and `service_call.rs:374-381` in process. `serve` opens
the event when the path emits one, runs `inner` under `RUN`, and finishes
the event with the answer. `Finishing` holds the run's `runs::Running`
(2.4), so a future dropped first finishes `cancelled`, or `failed` with
`internal` when a panic dropped it. It answers the route name the handler
resolved,
which `run::http` labels its histogram with. An in-process call therefore
emits its callee's event exactly as an HTTP call to the callee does.

## 5. Guest enrichment

### 5.1 Host functions

Feature `wide_events`:

```rust
("wide_events", &[
    "cufflink_event_set",
    "cufflink_event_idle",
    "cufflink_log_fields",
    "cufflink_run_headers",
]),
```

| Function | Signature | Does |
|----------|-----------|------|
| `cufflink_event_set` | `(fields_ptr: i32, fields_len: i32) -> i32` | reads a JSON object of scalars and sets each entry on the run's event; returns how many entries were dropped |
| `cufflink_event_idle` | `() -> i32` | marks the run idle (6.2); returns 1 when the mark applies to this run's kind, 0 otherwise |
| `cufflink_log_fields` | `(level: i32, msg_ptr: i32, msg_len: i32, fields_ptr: i32, fields_len: i32)` | logs `msg` at `level` with the fields (section 6) |
| `cufflink_run_headers` | `() -> i32` | answers the run's propagation headers (7.3) as a JSON array of `[name, value]` pairs, the shape of the outbox's `headers` column, through `respond` and `get_host_response` as `get_config` does; returns the answer's length |

- **One encoding for every function: a JSON object whose values are strings,
  integers, floats or booleans.** An integer that fits `i64` is an `i64`.
  Any other number is an `f64`. A `null`, array or object value drops that
  entry.
- JSON keeps the ABI at two pointers. It matches every other host function's
  request, and the encoding cost is negligible next to a host call.
- A body that is not a JSON object drops the whole call.
- The import reads at most 16 KiB, through `read_guest_string` with the
  existing guest-memory checks.

### 5.2 SDK

`cufflink-fn` feature `wide-events`, marker `b"wide_events\n"` in
`declare_features!`:

```rust
// cufflink-fn/src/event.rs
pub enum Value<'a> { Str(Cow<'a, str>), I64(i64), F64(f64), Bool(bool) }
// From<&str>, From<String>, From<&String>, From<i64>, From<i32>, From<u32>,
// From<usize> (saturating to i64), From<f64>, From<bool>. No From<Uuid>: the SDK links uuid only off wasm,
// so a guest passes an id as text

pub fn set<'a>(key: &str, value: impl Into<Value<'a>>);
pub fn extend<'a>(fields: &[(&str, Value<'a>)]);
pub fn error_code(code: &str);
pub fn idle();
pub fn run_headers() -> Vec<(String, String)>;
pub use cufflink_types::event::{check_key, KeyError};
```

```rust
// cufflink-fn/src/log.rs (additions)
pub fn error_with(msg: &str, fields: &[(&str, event::Value<'_>)]);
pub fn warn_with(msg: &str, fields: &[(&str, event::Value<'_>)]);
pub fn info_with(msg: &str, fields: &[(&str, event::Value<'_>)]);
pub fn debug_with(msg: &str, fields: &[(&str, event::Value<'_>)]);
```

- The `event` module and the `log::*_with` functions exist only under the
  `wide-events` feature. A module that does not enable it can never import
  a function of 5.1, so it instantiates on every platform and worker.
- **None of the enrichment calls return anything.** Enrichment must never fail a handler or
  make it branch. A dropped field is counted on the event
  (`cufflink.event.dropped`) and in a metric (5.5), and the guest's work goes
  on.
- `error_code(code)` sets `cufflink.error.code`, the one `cufflink.`
  attribute a guest may write. It goes through `cufflink_event_set` under
  that key. `Fields` admits that key on a run's event alone, and only with
  a value matching `[a-z0-9_.]{1,64}` (`event::is_error_code`); any other
  value is dropped (reason `value`). `set("cufflink.error.code", …)`
  therefore acts as `error_code` does, which is harmless: the value can
  only be a code of that syntax. Every other `cufflink.` key reaches the
  host and is refused there as `reserved`, and counted. On a log line the
  key is `reserved` too. The code does not count toward the 48 keys.
- `extend` sends one host call for many fields.
- `run_headers()` is what a guest passes as the `headers` of the outbox rows
  it enqueues in its own transaction (7.3). Off a run it is empty.
- `check_key` is the rule of 5.3, re-exported so that a guest's own tests
  can hold its key constants to it without depending on `cufflink-types`.

**Off wasm.**
- With `test-host`, the calls go to the thread's `HostSet`, which gains
  `event: Option<Rc<dyn EventHost>>`.
- Without a host, they are no-ops, as `log::*` is, and `run_headers()` is
  empty.

**The test host** gains `pub events: EventRecorder`. It records one
`RecordedRun { fields: BTreeMap<String, RecordedValue>, error_code, idle,
dropped, lines: Vec<RecordedLine> }` for each `TestHost::call`, and it
applies exactly the platform's rules (5.3, 5.4). A service's test can then
assert:

```rust
let run = host.events.last();
assert_eq!(run.fields["order.id"], RecordedValue::Str(order_id.to_string()));
assert_eq!(run.error_code.as_deref(), Some("order_closed"));
assert!(host.events.runs().iter().all(|run| !run.idle));
```

`TestHost::call` starts a run before the handler and ends it after, so each
call's fields are its own. The test run's `run_headers()` is one
`X-Request-Id`, minted per call and readable as `run.request_id`, so a test
can assert the headers a guest stored with its outbox rows.

### 5.3 Keys

The rules live in one place, `cufflink-types::event`. The platform and the
SDK's test host both call it, so a test fails exactly where production would
drop.

- **Syntax.** A key is 1–64 bytes matching
  `[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*`. Dots separate namespaces. Use
  `order.id` and `order.status.from`.
- **Reserved prefixes, which only the platform writes:**
  - `cufflink.`, `http.`, `url.`, `user.`, `user_agent.`
  - `messaging.`, `db.`, `error.`, `exception.`, `service.`
  - `deployment.`, `telemetry.`, `otel.`, `client.`, `server.`, `network.`
  - `code.`, `log.`, `event.`, `request.`
- **Reserved exact keys:** `level`, `severity`, `message` and `body`.
- **Loki names.** A key's Loki name is the key with every `.` turned to
  `_`. Two keys with one Loki name make a Loki query ambiguous, and a guest
  sets its fields before the platform adds most of its own at `finish`. So
  a key is dropped when its Loki name:
  - begins with `cufflink_`, which the open-ended `cufflink.claim.<name>`
    takes;
  - equals the Loki name of any attribute the platform writes (2.2) or of
    any resource attribute (`service_name`, `service_version`,
    `service_instance_id`, `deployment_environment_name`, …). The list is
    the platform's own attribute constants, so it cannot drift from them;
  - equals a field Loki stores of its own (section 3): `trace_id`,
    `span_id`, `severity_text`, `severity_number`, `flags`,
    `observed_timestamp`, `scope_name`, `scope_version` or `detected_level`;
  - equals the Loki name of a different guest key already on the run, so
    `order_id` is dropped after `order.id`.

  The entries of one call are applied in key order, whatever order the body
  wrote them in (`event::entries`), so which of two keys with one Loki name
  survives never depends on the JSON encoder: `order.id` sorts before
  `order_id`.

  `request_id`, `user_id` and `cufflink_outcome` are therefore always
  dropped, whatever the order of the calls.
- **Setting a key again** replaces its value. It does not count again
  against the limit.
- **Values.**
  - A string is cut at a character boundary to 256 bytes, ending in `…`. The
    entry counts toward `cufflink.event.truncated`.
  - A float that is NaN or infinite is dropped.

### 5.4 Limits, per run

| Limit | Value | Past it |
|-------|-------|---------|
| distinct guest keys | 48 | the entry is dropped |
| bytes of all guest values | 4 KiB | the entry is dropped |
| one string value | 256 bytes | cut, as above |
| one call's body | 16 KiB | the call is dropped whole (reason `bytes`) |
| fields on one log line | 16 keys and 4 KiB | the extra fields are dropped from that line |

A value's size is its length for a string, 8 bytes for a number and 1 for a
bool. Only a key's current value counts. A body that is not a JSON object is
dropped whole too (reason `not_json`). The allowances are
`event::Allowance::Run` and `Allowance::Line`.

The limits are constants in `cufflink-types::event`, not settings. They
protect Loki's per-record limits (section 3), which hold for every install.

A call made outside any run drops everything and returns the count, for
example from a module's start function or from a native test with no
`TestHost`. In wasm every guest call is inside a run, so this is a guard,
not a path a guest takes.

### 5.5 The one new metric

`cufflink_guest_event_fields_dropped_total{tenant, service, reason}`.
`reason` is one of `syntax`, `reserved`, `collision`, `count`, `bytes`,
`value`, `not_json` or `no_run`. A guest that writes more than its allowance
shows up here without reading a single record.

## 6. Guest log lines and less noise

### 6.1 Structured guest lines

- `cufflink_log_fields` logs at the guest's level, target `cufflink::guest`.
  The message is the event's message, with no `[wasm]` prefix. The fields
  are typed attributes, stamped as the run's are (2.4).
- On stdout they appear as `cufflink.attributes`, a JSON object encoded as
  a string (2.4).
- The line carries the scope, the trace and `request.id` (7.2), like every
  record under the run.
- Keys follow 5.3. The 48-key allowance is the run's alone: a line has its
  own 16 fields.
- `cufflink_log` keeps its signature and its output: `[wasm] <msg>` at the
  guest's level. Its target moves from
  `cufflink_platform::wasm_runtime::host::log` to `cufflink::guest`, so one
  `RUST_LOG` directive covers both. That is the only change an old guest's
  lines see.

### 6.2 Removed lines and idle runs

**Removed** (PR 4 the first, PR 5 the other four):
- `Executing WASM handler '<h>'` of a custom route;
- `Executing WASM <kind> handler '<h>'` and `WASM <kind> handler '<h>'
  completed: <preview>` of a subscription message and an inline fire, and
  `response_preview` with them;
- `Schedule '<name>' failed: <reason>`. The run's `failed` event, at
  error, says the same thing with its fields;
- `Subscription handler error for <subject>: <reason>`, for the same
  reason (2.3);
- `A fire's job is enqueued`: the job's event carries
  `cufflink.schedule.name` and `cufflink.job.id`.

**Kept.** All but the worker's warning are logged in the run's span, so
they carry its `request.id`:
- `A platform handler failed`, at error, with the fields `handler_type`
  and `error`: the cause of a platform handler's failure, whose record
  carries no message (2.3);
- `A schedule fire was not enqueued: <message>`, at error, with the field
  `error`: the cause of a failed enqueue, whose record carries only
  `<message>`;
- `Async WASM job failed: <error>`, at warn, on the worker, for an async
  job (an after-hook) that ended in an error, with the job error's text.
  For a job whose payload does not parse or whose deployment cannot be read
  or is unknown, it is the only line, since such a job leaves no record; a
  job whose identity does not match also logs the mismatch warning. For
  any other job it repeats what its record says, except one put off for
  capacity, which leaves no record until its deliveries run out. A job a
  shutdown stops logs `Async WASM job interrupted by shutdown (<error>);
  handing it back` at info instead;
- `Invalid JSON in event: <error>`, at warn, beside the `refused` record
  of a message whose payload is not JSON;
- `Event-stream reducer failed; message dropped` and `Event stream closed:
  the reducer's state is over <n> bytes`, at warn, beside the reduction's
  record. They no longer mark the `sse_event` span as an error themselves:
  the record's `finish` does.

**Idle.** A schedule run, inline or the job a fire enqueued, is idle when its handler found nothing to do: no
candidate rows, the feature switched off, nothing due. It is not idle when
it did any work, even if the work failed.
- The guest says so with `event::idle()`. Only the guest knows.
- An idle run that ends `ok` emits no record. Its root span is still
  exported, and the metrics still count it as today, so
  `cufflink_schedule_runs_total{result="ok"}` keeps its meaning.
- The idle mark is ignored, and the record is emitted, when any of these
  holds:
  - the run's outcome is not `ok`;
  - the guest logged a line at error or warn during the run;
  - the run's `cufflink.event.dropped` is non-zero.

  So idle never hides a fault.
- On a run of any other kind, `idle()` returns 0 and does not suppress the
  record; it only adds `cufflink.idle=true` to it. A consumer that skipped a
  message still leaves its event, because a message's journey is exactly
  what a reader looks for.

## 7. The request id

### 7.1 Inbound

`SetRequestIdLayer` is replaced by `middleware::request_id::accept`. It:

- **keeps** an incoming `X-Request-Id` that is 1–64 bytes of
  `[A-Za-z0-9._:-]` (`request_id::well_formed`); of several, the first
  well-formed one;
- **mints** a UUID v4 (hyphenated) for anything else, and for an absent
  header;
- **writes** the chosen id onto the request's headers, replacing every
  copy, so every reader downstream sees one value;
- **echoes** it on the response through `PropagateRequestIdLayer`, unchanged.

The id is correlation, not authority. Nothing is granted or refused by it.
A client can pick its own id, which is how an edge proxy in front of the
platform makes its id the run's. Bounding it stops a client writing
arbitrary or huge text into spans, records and headers.

| Setting | Values | Default |
|---------|--------|---------|
| `CUFFLINK_REQUEST_ID_INBOUND` | `keep` (keep a well-formed incoming id), `mint` (mint for every request but a service call's) | `keep` |

`mint` is for a platform that faces clients directly with no edge that sets
the id. Under `mint`, a well-formed id on a request that carries the
service-identity header (`service_identity::HEADER`) is still kept, so a
service call made over HTTP keeps its caller's id (7.3). The layer checks
that token itself (`service_identity::authentic`: format, key, signature and
lifetime, against `CUFFLINK_SERVICE_IDENTITY_KEYS`) and keeps the id only
when it is authentic, since a public posture logs an invalid identity and
continues rather than refusing the request. The tenant, service, method and
path checks stay in `service_identity::verify`. A client that sends a
forged, foreign-key or expired token therefore gets a minted id.

A browser app can already read the id of a failed call: `cors_layer`
exposes every response header (`expose_headers(Any)`, section 1), so
nothing changes there.

### 7.2 The id in the scope

`request.id` becomes the sixth inherited attribute of the scope
(`telemetry/src/scope.rs`):

- `Fields` holds it beside the five;
- `scopable_span!` and `scoped_span!` declare it;
- `Scope` gains `request_id: Option<Arc<str>>` and `with_request_id`;
- `scope::current_request_id()` reads it from the current span alone.

The consequences:

- **Every record under a run carries `request.id`:** guest lines, platform
  lines, the `Database error` diagnostics. Stamping already does this for
  the scope, so nothing new is needed.
- **Every span under a run carries it too.** TraceQL can then find a trace
  by `span.request.id`.
- The propagation code (7.3) reads it with `scope::current_request_id()`,
  not `Scope::current()`, which answers only under a tenant: a hop under a
  span with a request id and no tenant (an admin request, the deploy
  fan-out, their audit publishes) still carries the id.
- `docs/observability.md`'s scope table gains the row.

| Root | Where its id comes from |
|------|-------------------------|
| `request` | 7.1 |
| `subscription` | the message's `X-Request-Id` header, checked by the same rule (`request_id::of_message_or_minted`); minted when absent or malformed |
| `schedule` | minted per fire |
| `worker_job` | for a sync or async job, the job message's header, checked; for a long job, the id stored with the job (`enqueued_request_id`); minted when either is absent or malformed |
| `sse_event` | the message's header, checked (`request_id::of_message_or_minted`); minted when absent or malformed |
| `on_migrate` | the deploy request's id, which its `on_migrate` span inherits |

### 7.3 Outbound

There is one function and one header name.
`telemetry::inject_current_context(&mut impl Carrier, GuestId)` drops any
`traceparent` and `tracestate` the carrier holds, writes the current ones,
and writes `X-Request-Id` from `scope::current_request_id()`. `Carrier` is
a small trait over `HashMap<String, String>` and `HeaderMap`, so the fetch
and service-call paths inject straight into their header maps, and the
stripping their call sites each did is in the function once. Its second
argument says what becomes of a guest-set id: `GuestId::Replace` on every
platform hop, `GuestId::Keep` on a fetch. `traced_nats_headers` passes
`Replace`, so every NATS path of section 1 carries the id with no change at
its call site. The three fetch paths (`host/http.rs:123`, `270` and
`traced` at `590`) pass `Keep`.

`telemetry::PROPAGATED_HEADERS` (`traceparent`, `tracestate`,
`x-request-id`) is the one list of the headers the platform sets on a
message.

| Path | The id | A guest-set `X-Request-Id` |
|------|--------|----------------------------|
| NATS publish and request (`host/nats.rs`) | written | dropped: a guest's copies of `PROPAGATED_HEADERS` are dropped from its publishes |
| Outbox rows the platform writes (`outbox/emit.rs`) | stored in the row's headers when it is written, inside the run; the relay publishes the stored headers later, outside it | n/a |
| Outbox rows a guest enqueues in its own transaction (`_cufflink.outbox_enqueue_own`) | stored when the guest passes `event::run_headers()` as the rows' `headers` (below) | the guest's choice, as today |
| Worker dispatch, jobs, extension calls | written; a long job stores it in its `trace_context` with the trace | n/a |
| Service calls, over HTTP and in process | written | dropped: `x-request-id` joins `RESERVED_HEADERS` (`host/service_call.rs:37`) |
| `http_fetch*` | written **only when the guest set none**, matched without regard to case | **kept** |

A fetch keeps the guest's own `X-Request-Id`. Third-party APIs give that
header meanings of their own (some treat it as an idempotency key), and a
guest that sets it means it. Inside the platform's own hops the platform's
id always wins, so a consumer's id is the one its publisher ran under.

**A guest's own outbox rows.** A guest that enqueues in its own transaction
calls `_cufflink.outbox_enqueue_own` from its SQL, and the platform never
sees those rows. Today they carry whatever `headers` the guest passed,
usually none, so their consumers start traces of their own and mint ids.
The function already takes each row's headers, so the fix is the guest's
own: it passes `event::run_headers()` (5.2), the headers the platform would
have written, as those rows' `headers`. The relay publishes a row's stored
headers as they are, holding back only a `Nats-*` or `Cufflink-*` name
(`cufflink_types::host::nats::is_reserved_header`), a header whose name or
value contains `Nats-Msg-Id` (`names_msg_id`), and a header that does not
parse (`outbox/publish.rs:62-80`), so the consumer reads what the run
stored. A guest keeps its enqueue in one
helper of its own, so that is one call site.

No tenant migration is needed, and none is made. Two alternatives were
weighed and rejected:
- A transaction setting (`set_config('cufflink.run_headers', …, true)`)
  read by a replaced `outbox_enqueue_own`. A tenant migration `V3` is
  fatal to a platform that does not embed it (`PlanError::Missing`,
  section 1): during every roll an older task, and after any rollback the
  older release, would refuse the outbox's bootstrap and its relay. The
  replacement would also strip the headers of the platform's own rows,
  which go through the same function under a role of their own, wherever a
  transaction carried no setting, and the setting would have to reach every
  path that opens a guest transaction.
- A trigger on `_cufflink.outbox`: the same tenant migration, with the same
  hazard.

A guest that passes headers of its own choosing gains nothing it lacks
today. The id is correlation, never authority (7.1).

**Reading is case-insensitive.** **Writing uses `X-Request-Id`**, the header
casing every hop shares. NATS header names are case-sensitive on the wire,
so the reader of a message header must not depend on casing.

## 8. Spans

- The root span of a run gets every attribute of its event (2.4).
- The request span gains `http.request.method` and `http.route`. It no
  longer declares `http.response.status_code`: `finish` sets it from
  `RunEnd::Http`, and on a request that leaves no record (outside `/svc/`,
  or `_meta/health`) `record_response` sets it with
  `http.request.method`. Either way the span carries it once. A cancelled
  request, whose client went away before the answer, carries none.
  - It keeps `http.method` and `url.path` in this release, so existing
    TraceQL and dashboards keep working.
  - The release notes deprecate `http.method` on spans. It is removed in the
    next minor release, and the canonical dashboards move to
    `http.request.method` in this one.
  - `url.path` stays: spans are not the log store, and Tempo's retention and
    access are the operator's.
- `db.v2.*` spans gain the attributes of 2.6.

## 9. Configuration

| Variable | Read by | Values | Default |
|----------|---------|--------|---------|
| `CUFFLINK_REQUEST_ID_INBOUND` | platform | `keep`, `mint` | `keep` |

Values are read without regard to case or surrounding spaces. Any other
value stops the binary at start, naming the variable and what it accepts,
as `LOKI_LABEL_MODEL` does. No other setting is added: the limits are
constants (5.4), and `RUST_LOG` already turns `cufflink::run` and
`cufflink::guest` off.

## 10. Compatibility

| Combination | Behaviour |
|-------------|-----------|
| A guest built with an SDK before this release | Its runs emit events with every platform field. Its `[wasm]` lines are unchanged apart from their target. It cannot add fields. |
| A module using `wide-events` deployed to a platform that does not advertise `wide_events` | The CLI refuses it before upload, and the platform refuses the deploy with 422, as for every feature (`docs/versions.md`). It never fails at instantiation. |
| A new SDK without the `wide-events` feature, on an old platform | Unchanged: it imports nothing new. |
| A new platform with an old worker | The worker links the host functions of its own release (section 1). It emits no job events and ignores `X-Request-Id`, and a module built with `wide-events` fails to instantiate on it, because the deploy check reads only the platform's features. So workers are upgraded with the platform, before any module that uses `wide-events` is deployed. The release notes state this order, as `docs/building-on-cufflink.md` already does for guests ("roll the platform first"). |
| A new worker with an old platform | Its jobs carry no `X-Request-Id`, so each job mints one; job events are emitted as on a new platform. |
| An old consumer of a message the new platform published | The `X-Request-Id` header is ignored. |
| A consumer or a recorded transcript that compares a message's headers exactly | It sees one more header, `X-Request-Id`, on every message the platform publishes, as it already sees `Nats-Msg-Id`. |
| A message published by an old platform, consumed by a new one | It has no header, so the consumer mints an id. |
| Outbox rows written before the upgrade | They carry no stored id and are relayed as before. Their consumers mint an id. |
| The tenant database | Unchanged: no tenant migration is added (7.3), so a rollback to an older release, or an older task beside a newer one during a roll, reads the same `_cufflink` schema history. |
| A manifest without `observability` | Byte-identical: the field is skipped when empty, and the manifest's hash is unchanged. |
| Queries or alerts on the removed `Executing…`, `completed:`, `Schedule … failed`, `Subscription handler error` or `A fire's job is enqueued` lines | They stop matching. The release notes name each line and its replacement query (`cufflink_event="run"` and `cufflink_outcome="failed"`). |
| `RUST_LOG` directives naming `cufflink_platform::wasm_runtime::host::log` | They no longer match guest lines. Name `cufflink::guest`. |
| An incoming `X-Request-Id` longer than 64 bytes or outside the charset | Replaced, where it was kept before. The response echoes the new id. |

## 11. Tests

### 11.1 Unit tests

- **`cufflink-types::event`**: one test per rule in 5.3 and 5.4.
  - The syntax.
  - Each reserved prefix and exact key.
  - The Loki-name rule: `cufflink_` names, each platform and resource
    attribute's Loki name, each field Loki stores of its own, and a second
    guest key with one Loki name.
  - A repeated key replaces its value and does not count again.
  - The count and byte limits.
  - String cutting at a character boundary.
  - NaN and infinity.
  - JSON numbers to `i64` and `f64`.
  - `null`, array and object values.
  - A non-object body.
- **`cufflink_telemetry::run`**:
  - `finish` maps every `RunEnd` and `Settled` to its outcome, level,
    `error.type` and body: every row of the HTTP and delivery tables in
    2.3, plus cancelled, failed, enqueued, reduced and not started.
  - The widest record of each kind stays within Loki's 128 entries (3).
  - Tallies sum.
  - An idle mark is ignored for each condition of 6.2.
  - `finish` emits once across clones, and a `RunEvent` dropped unfinished
    fails the debug assertion.
  - The exported `SdkLogRecord` holds typed attributes and no
    `cufflink.attributes` string.
  - The root span holds the same attributes.
- **The platform's delivery mapping** (PR 5):
  - `platform/src/runs.rs`: an answer, an unreadable answer, every
    execution error (an overload with `ran` true and false alike), and a
    platform error carrying one, read as `Ended`; a run refused for
    capacity is a run only once its delivery is not deferred; only a run
    that ran carries `dead_lettered`.
  - `nats_manager/subscriptions.rs`: every `HandlerOutcome` and
    `HandlerFailure` read as `Ended`, beside the `Outcome` each ack mode
    gives it.
  - `nats_manager/pump.rs`, `worker/src/long_jobs.rs`: each settlement
    rule, and the record each settlement leaves.
  - `worker/src/main.rs`: only a job that reached its handler is a run.
  - `router/sse_bridge.rs`: a reduction the platform stopped ends as any
    run it stops, and one whose request the budget has no room for is
    failed for capacity.
  - `deployer/schema.rs`: an `on_migrate` hook that failed names what
    stopped it, never the guest's words.
- **The HTTP guard** (PR 4): a dropped request future finishes `cancelled`
  (`middleware/run.rs`).
- **A panic** (PR 5): the one guard, `Running`, finishes a run a panic
  drops `failed` with `error.type=internal`, never `cancelled`, and a run
  a panic unwinds through while its caller catches the panic, as
  `on_migrate`'s, too (`platform/src/runs.rs`); an HTTP request a panic
  drops does the same (`middleware/run.rs`).
- **`request_id::accept`**:
  - It keeps a well-formed id, and of several the first well-formed one.
  - It mints for each malformed shape: empty, 65 bytes, a space, a
    non-ASCII byte, a header that is not UTF-8.
  - It mints for an absent header.
  - Under `mint`, it keeps a well-formed id with a genuine service-identity
    token, and mints for a forged, a foreign-key and an expired one, and for
    a request with none.
  - The response echoes the chosen id.
  - `CUFFLINK_REQUEST_ID_INBOUND` reads `keep` and `mint` in any casing and
    refuses any other value.
  - The id of a NATS message and of a stored map is read in any casing.
- **Scope**: `request.id` inherits field by field like the other five, is
  overridden and stamped, and `scope::current_request_id()` answers it
  with or without a tenant.
- **`inject_current_context`**, for both carriers:
  - It writes `X-Request-Id` from the scope.
  - `GuestId::Keep` keeps a guest's id, whatever its casing, and writes no
    second one.
  - `GuestId::Replace` replaces every copy, whatever its casing.
  - Each root takes its id by the rule of 7.2.
- **Manifest validator**:
  - It refuses each reserved OIDC claim.
  - It refuses a ninth claim.
  - It refuses a claim name outside the syntax.
  - A manifest with no `observability` serialises byte-identically.
- **`HOST_FEATURES`** compares with `docs/versions.md` (the existing test).
  `declare_features!` compares with `[features]` (the existing test).
- **SDK**:
  - `Value`'s `From` impls.
  - `run_headers()` parses the host's answer, and is empty off a run.
  - `extend` encodes one object.
  - `EventRecorder` applies the shared rules.
  - Each `TestHost::call` is its own run.

### 11.2 Integration tests

A test guest, `test-guests/guests/events.rs`, has these handlers:

| Handler | Does |
|---------|------|
| `ok` | sets `order.id` and `order.total`, logs a line with fields, answers 200 |
| `refused` | sets `error_code("order_closed")`, answers 422 |
| `failed` | sets `order.id`, then traps |
| `publish` | publishes to a subject `consume` subscribes to |
| `consume` | a subscription handler that sets `order.id` |
| `sweep` | a schedule that calls `idle()` and answers 200 |
| `sweep_failing` | a schedule that calls `idle()` and answers 500 |
| `flood` | sets 60 keys, a 300-byte value, `cufflink.x`, `user_id`, and `order_id` after `order.id` |
| `enqueue` | enqueues an outbox row in its own transaction with `event::run_headers()` as its headers |
| `consume_always` | a subscription with `ack = always` that answers 500 |
| `sweep_job` | a schedule run as a job that calls `idle()` and answers 200 |

The integration tests drive the platform with
`cufflink_testkit::otlp::Capture`, and assert each record's fields and the
root span's attributes. They live in one file per path, so PRs 4 and 5 do
not edit one file: `platform/tests/run_events_http.rs` holds tests 1–3, 10
and 11 (PR 4, with test 1's `cufflink.db.calls` from a CRUD request until
PR 6 adds a guest's own query), and `platform/tests/run_events_messages.rs`
the message and schedule tests of PR 5, whose worker halves are in
`worker/tests/worker.rs`. PR 6 merges the two platform files into
`platform/tests/run_events.rs`. Test 8's guest-enqueued row is in it too;
test 8's service call and fetch are in `platform/tests/request_id.rs`. The
first five tests are #140's acceptance
list:

1. **HTTP ok.**
   - One record, `cufflink.event=run`, at info, with:
     - `http.request.method=POST`, `http.route`, status 200,
       `cufflink.outcome=ok`;
     - `cufflink.duration_ms`, the scope and `request.id`;
     - the trace and span of the request span;
     - `user.id` and the manifest's `cufflink.claim.*`;
     - `cufflink.commit`, and `cufflink.db.calls` from one query;
     - the guest's typed `order.id` and `order.total`.
   - The same attributes are on the request span.
   - The guest's line carries its fields and `request.id`.
   - No `Executing` line is written.
   - Neither the event nor any span holds the email or name of the token.
2. **HTTP refused.** 422, `cufflink.outcome=refused`, info, and
   `cufflink.error.code=order_closed`. There is no `error.type`.
3. **HTTP failed.** 500, `cufflink.outcome=failed`, error level,
   `error.type=trap`, and the platform's message.
   - The guest's `order.id`, set before the trap, is present.
   - The span is `ERROR`.
4. **NATS consumer.**
   - `publish` runs under a client-sent `X-Request-Id: test-req-1`.
   - `consume`'s record carries:
     - `request.id=test-req-1`;
     - `messaging.destination.name`, `messaging.consumer.group.name` and
       `cufflink.delivery.attempt=1`;
     - `cufflink.outcome=ok` and `order.id`.
   - No `completed:` line is written.
   - PR 5 holds this test without the guest's `publish` and `order.id`:
     `a_consumed_message_leaves_one_run_record_under_its_publishers_request_id`
     publishes the message itself under an `X-Request-Id`, and
     `a_platform_handler_that_fails_logs_its_cause_beside_its_failed_record`
     covers a platform handler's `failed` record and its cause line. PR 6
     adds the guest's half.
5. **Scheduled no-op.** `sweep` fires twice and leaves no `cufflink::run`
   record. The schedule's span is exported, and
   `cufflink_schedule_runs_total{result="ok"}` counts 2. `sweep_job` fires
   twice and leaves no record either, on the platform or on the worker; its
   worker half runs in `worker/tests/worker.rs`, which already drives a
   worker under `cufflink_testkit::otlp::Capture`. `idle()` comes with
   PR 6, so this test is PR 6's. PR 5 tests the records a fire leaves
   without it: `an_inline_fire_leaves_a_record_and_a_fire_run_as_a_job_leaves_its_span`
   (`platform/tests/run_events_messages.rs`), and on the worker
   `cf3_each_worker_job_exports_its_scope` (a sync, an async and a
   long-running job's records),
   `a_scheduled_job_a_user_enqueued_names_both_in_its_run_record` and
   `a_dead_lettered_job_says_so_in_its_run_record`
   (`worker/tests/worker.rs`).
6. **Idle never hides a fault.** `sweep_failing` leaves a `failed` record at
   error despite `idle()`.
7. **Limits.** `flood`'s record holds:
   - 48 guest keys;
   - the cut value;
   - no `cufflink.x`, no `user_id` other than the platform's, and no
     `order_id`;
   - `cufflink.event.dropped` and the matching
     `cufflink_guest_event_fields_dropped_total` by reason.
8. **Request id through every hop.**
   - The id reaches a consumer of an outbox event the platform wrote, and a
     consumer of the row `enqueue` stored with `event::run_headers()`,
     together with the run's `traceparent`. The platform's own rows written
     under a service role keep the `traceparent` they carried before.
   - It reaches the callee of an in-process service call, whose own record
     carries it. The guest-set `X-Request-Id` on that call is replaced.
   - It reaches a fetch target as a header. A guest-set one is kept.
   - It reaches a worker job's record (`worker/tests/worker.rs`).
9. **Inbound trust.**
   - A 65-byte id is replaced, and the response echoes the replacement.
   - Under `CUFFLINK_REQUEST_ID_INBOUND=mint`, a well-formed id is replaced
     too, including under a forged service-identity token, and a well-formed
     id on a service call over HTTP with an authentic token is kept.
10. **Unresolved and probes.**
    - A request for an undeclared handler leaves one unscoped `refused`
      record with no `http.route`.
    - `/health`, `/ready`, `/metrics`, `GET /api/version`, the runner API
      and `_meta/health` leave none.
11. **Cancelled.** A client that drops the connection before a slow
    handler answers leaves `cufflink.outcome=cancelled` at info.
12. **Ack always.** `consume_always`'s delivery is acknowledged, and its
    record is `failed` at error with `cufflink.answered.status=500`
    (PR 5:
    `an_answer_that_failed_under_ack_always_is_acknowledged_and_recorded_failed`
    in `platform/tests/run_events_messages.rs`).
13. **Old guests.**
    - A module built without `wide-events` emits events with every platform
      field, and imports none of 5.1's functions.
    - Its `[wasm]` lines are unchanged except for their target.
    - A module with `wide-events` declares `wide_events` in its
      `cufflink.features` section, so a platform without the feature
      refuses it with 422 by the existing features check. No platform of
      this release lacks it, so the test asserts the declaration.

The existing `telemetry_scope.rs` tests keep passing. Their assertions on
the removed lines move to the new records.

## 12. Documentation, when implemented

- `docs/observability.md`:
  - a section "Run events", holding the tables of 2.1–2.3 and 2.7, the
    Loki names, and example LogQL. PR 4 wrote it with "HTTP requests",
    "Outcome and level", "Errors" and "Querying"; PR 5 added "Messages,
    schedules and jobs" (subscriptions, schedules, worker jobs, event
    streams and `on_migrate`), the classes `enqueue`, `reducer_failed` and
    `state_over_limit` and a panic's `internal` under "Errors", and the
    kept cause lines (done in PRs 4 and 5);
  - the scope table's `request.id`, the "Instance" and "Request" rows of
    the contract table, the section "The request id" and the setting
    `CUFFLINK_REQUEST_ID_INBOUND` (done in PRs 1 and 3; PR 5 made the
    `sse_event` row mint and named the `on_migrate` root);
  - the metrics reference gains the counter of 5.5 (done in PR 6);
  - "stdout" describes `cufflink.attributes` (done in PR 4).
- `docs/service-calls.md`: what becomes of a guest-set `X-Request-Id` on a
  call (done in PR 3).
- `docs/wasm-guide.md` (done in PR 6, the fetch in PR 3):
  - the `event` API and `log::*_with`;
  - the key rules and limits;
  - `idle()` and what it means;
  - the test host's `events`;
  - `event::run_headers()` for outbox rows a guest enqueues itself;
  - what becomes of a guest-set `X-Request-Id` on a fetch.
- `docs/versions.md`: `wide_events` and `wide-events` (done in PR 6).
- `docs/building-on-cufflink.md`: the manifest's `observability.claims` and
  the PII stance (done in PR 4).
- The canonical dashboards (`infra/monitoring/`) move their TraceQL to
  `http.request.method` and gain a "Runs" panel. It shows failed and refused
  runs by service, from `cufflink_event="run"` (done in PR 7: the panel is
  on Tenant services, and no query of the dashboards named `http.method`,
  so none had to move).
- Release notes (done in PR 7, in `docs/versions.md`):
  - the removed lines and their replacements;
  - the `RUST_LOG` target change;
  - the deprecation of `http.method` on spans;
  - the inbound request-id rule;
  - the upgrade order: workers with the platform, before any module that
    uses `wide-events`.

Each implementation PR updates the pages for what it ships. No PR leaves a
page describing behaviour that is not yet there.

## 13. PR plan

Each PR builds, passes `./test.sh` and clippy with no warnings, and ships
its own tests and docs.

| PR | Contents | Depends on | State |
|----|----------|------------|-------|
| 1. `telemetry: run events` | `cufflink_telemetry::run` (`RunEvent`, `RunEnd`, `Settled`, `Failure`, `ErrorClass`, `RunOutcome`, `Call`, `finish`), the `ScopeLayer`'s own export of `cufflink::run` and `cufflink::guest` records with typed attributes, root-span attributes, `request.id` in the scope, `service.instance.id` on the resource, `cufflink_telemetry::release()`. Unit and record tests | 2 | merged, #145 |
| 2. `types: event rules` | `cufflink-types::event`: key syntax, reserved names, Loki-name collision, limits, value parsing, `Fields`, and `event::attribute` (`RUN`, `RESOURCE`, `LOKI_OWN`), the names every attribute is written under. Unit tests | — | merged, #142 |
| 3. `platform: request id end to end` | `request_id::accept` and its service-call rule under `mint`, `CUFFLINK_REQUEST_ID_INBOUND`, the scope's id at each root, `X-Request-Id` in `inject_current_context` with `Carrier` and `GuestId`, the fetch exception, `PROPAGATED_HEADERS` and `x-request-id` in `RESERVED_HEADERS`, extraction in consumers, jobs and the worker. Integration tests 8 (without the guest-enqueued row, the worker and event parts) and 9 | 1 | merged, #147 |
| 4. `platform: HTTP run events` | `middleware::run` (`http`, `serve`, `emits`, `Caller`) replacing `http_metrics`, `RUN` and `telemetry::running` replacing `RESOLVED`, `resolve(Resolved { scope, leaf, route, commit })` at every resolve site, the in-process path folded in, the caller and `observability.claims` with the `service!` macro's and the deploy validator's checks, `ExecutionError::class`, `PlatformError::Execution` and the `Failure` extension, the tenant session's statement tallies, the removed `Executing WASM handler` line, `http.request.method` and `http.route` on the span, and `http.response.status_code` left to `finish` or `record_response` (8). Integration tests 1–3 (without the guest fields), 10 and 11, in `platform/tests/run_events_http.rs` | 1, 3 | merged, #148 |
| 5. `platform: message, schedule, job and reducer events` | the `RunEvent` of subscriptions (the answer read under both ack modes), schedules (inline, and a fire's job on the worker), worker jobs, failed or stopped reductions and `on_migrate`; `runs::Ended` and `Settlement`, the mapping of `HandlerOutcome` and `HandlerFailure` to them with no wildcard arm, tested with the outcome of both ack modes; the one classification of an execution error for every kind of run (`Ended::unanswered`, `Ended::errored`); one guard, `runs::Running`, that finishes every run a Rust panic drops `failed` with `error.type=internal`, held by HTTP's `Finishing` too; the removed `Executing…`, `completed:`, `Schedule … failed`, `Subscription handler error` and `A fire's job is enqueued` lines, and the error-level cause lines of a platform handler and a failed enqueue. Integration tests 4 and 12 (without the guest fields) in `platform/tests/run_events_messages.rs`, and the jobs' records in `worker/tests/worker.rs` | 1, 3 | merged, #149 |
| 6. `host + sdk: guest enrichment` | `cufflink_event_set`, `cufflink_event_idle`, `cufflink_log_fields`, `cufflink_run_headers`, `wide_events` and `wide-events`, the `event` module (with `run_headers` and the re-exported `check_key`) and `log::*_with`, all under the feature, the tallies from host functions, `db.v2` span attributes, the dropped-fields metric, the test host's `EventRecorder`, `test-guests/guests/events.rs`, and tower-http's `response failed` line suppressed under `/svc/` and kept outside it (3), with its test. Integration tests 1–8 completed, and 13 | 2, 4, 5 | merged, #157 |
| 7. `monitoring and release notes` | the canonical dashboards' TraceQL and "Runs" panel, the release notes of section 12 | 6 | this PR, #164 |

Each of PRs 1–6 updates the pages of section 12 for what it ships, as the
rule above it says; PR 7 holds only what describes the release as a whole.

PR 1 is stacked on PR 2: the collision rule of 5.3 reads the platform's
attribute names, and `cufflink-types`, which is published and reachable
from wasm, cannot depend on `cufflink-telemetry`, so the names live in
`cufflink_types::event::attribute` and telemetry depends on it. 3 follows 1.
4 and 5 run in parallel after 3. 6 joins them. One minor release carries
them all, because the SDK feature and the platform feature must ship
together. Publishing needs the owner's yes.

## 14. Not in this change

- **Sampling.** Every run's record is kept. A tail-sampling policy (keep
  failures and slow runs, sample the rest) belongs in the collector, and it
  can be added there without touching the platform. At the volumes of
  section 3 it is not needed.
- **Idle runs' spans** are still exported. Dropping a root after the fact
  needs tail sampling (above). Tempo's retention bounds them.
- **The web runner's and extension runner's children.** They keep
  `child_output`. A child is not a handler run, and its own logs are its
  author's.
- **Consuming the audit stream** the platform publishes. It is unchanged.

## 15. Edge cases

| Case | Behaviour |
|------|-----------|
| A guest sets fields, then traps or times out | They are on the `failed` record: the handle outlives the store (2.4) |
| A guest sets the same key 1000 times | One key; the value is the last one; the byte budget counts the current value only |
| A guest calls `event::set` from a hook inside a CRUD request | The request's event gets it |
| Two guests run in one request (a route that calls another service in process) | Two records, one per service, sharing `request.id` and the trace |
| A request answered 429 by the rate limiter | An unscoped `refused` record. Under a scanner this adds one record per request, which is exactly what tells an operator about the scan |
| A client sends `X-Request-Id: <script>` | Minted anew; the bad value is never logged |
| A message carries two `X-Request-Id` headers | The first well-formed one wins |
| A consumer's handler publishes, and the subscriber of that publish fails | The failed record carries the original request's id, so the whole chain is one query |
| A schedule fire with `overlap=skip` is superseded | No record; the metric counts it, as today |
| The OTLP exporter is down | The batch processor drops records as it does today; stdout still has every run |
| The platform shuts down in a request | The guard finishes it `cancelled`; the batch processor flushes on shutdown as today |
| A Rust panic in a run, HTTP and `on_migrate` included | `failed`, `error.type=internal`, never `cancelled`, through `Running`'s `Drop` (2.4). A panic after the handler's work ended, while its delivery is settled, records the handler's own end |
| A claim the manifest names is an object | Not recorded |
| A path segment is a secret (a link token) | It is never on the event, which holds the route template. The request span keeps `url.path` (8, Q3), so Tempo holds it for its retention, behind the operator's access to Tempo |
| A guest enqueues outbox rows without `event::run_headers()` | They are relayed as today; their consumers mint ids and start traces of their own |
| A guest writes a field whose value is an email | The platform cannot know; the key rules cannot either. `docs/wasm-guide.md` states the rule: ids, codes and amounts, never personal data. The service's own review enforces it |

## 16. Owner decisions

Decided on 6 December 2026: the owner took every recommended default.

| # | Question | Decision |
|---|----------|----------|
| Q1 | Should a client be able to choose its request id (`keep`), or should the platform always mint one by default? | `keep`, bounded by 7.1. An edge proxy sets the id, so the edge's access line and the run's event share it. `mint` is there for a platform that faces clients directly |
| Q2 | Should the guest key allowance be 48 keys and 4 KiB per run? | Yes. With the platform's widest run and the fields Loki adds of its own, a record holds at most 109 entries, under Loki's default of 128 (section 3) |
| Q3 | Should `http.method` and `url.path` stay on the request span for one minor release? | Keep both now. Remove `http.method` in the next minor release. Keep `url.path` |
| Q4 | Should unresolved requests under `/svc/` (scanner traffic, 429s) emit records, and should requests outside `/svc/` and `_meta/health` stay unrecorded? | Yes to both. Unresolved `/svc/` requests are the evidence of a scan, and they stay off every service's stream. Probes and control-plane polls are most of a quiet platform's requests, and they stay metrics |
| Q5 | Should the OIDC identity claims be refused outright in `observability.claims`, rather than allowed with a warning? | Refuse. A platform that is open source cannot let an author put emails into every install's logs by one line |
