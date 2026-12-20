# Observability

Every binary logs JSON on stdout and serves Prometheus metrics; with `OTEL_EXPORTER_OTLP_ENDPOINT` set it also exports traces and logs over OTLP. What it exports follows one contract, so that a tenant's service is a service of its own in Loki, Tempo, Prometheus and Grafana, whichever binary ran it. This page is that contract, the settings that turn it on, the monitoring configuration that implements it (`infra/monitoring/`), the probes, and the metrics reference.

## The contract

| What | As exported (OTLP) | After the collector | Loki | Tempo (TraceQL) | Span metrics (Prometheus) | Cufflink's own metrics |
|------|--------------------|---------------------|------|-----------------|---------------------------|------------------------|
| Tenant | `cufflink.tenant` | `service.namespace` | label `service_namespace` | `resource.service.namespace` | `service_namespace` | `tenant` |
| Service | `cufflink.service` | `service.name` | label `service_name` | `resource.service.name` | `service` | `service` |
| Deployed version | `cufflink.version` (`v<n>`) | `service.version` | metadata `service_version` | `resource.service.version` | `service_version` | `cufflink_service_info{version, commit}` |
| Handler | `cufflink.handler`, and the [span name](#span-and-route-names) | unchanged | metadata `cufflink_handler` | `span.cufflink.handler`, `name` | `span_name` | `handler`, `route` |
| Kind of execution | `cufflink.kind` | unchanged | metadata `cufflink_kind` | `span.cufflink.kind` | `cufflink_kind` | `kind` |
| Binary | resource `cufflink.component` | unchanged | label `cufflink_component` | `resource.cufflink.component` | — | the scrape's `job` |
| Instance | resource `service.instance.id` | unchanged | metadata `service_instance_id` | `resource.service.instance.id` | — | the scrape's `instance` |
| Environment | resource `deployment.environment.name`, from `OTEL_RESOURCE_ATTRIBUTES` | unchanged | label `deployment_environment_name` | resource | — | what the scrape configuration adds |
| Trace | trace id and span id on spans and on log records | unchanged | metadata `trace_id`, `span_id` | the trace | exemplar `traceID` | — |
| Request | `request.id` | unchanged | metadata `request_id` | `span.request.id` | — | — |

"After the collector", Loki, Tempo and the span metrics are what the [canonical monitoring assets](#the-canonical-monitoring-assets) make of the export. The first two columns and the last hold for any install.

What a binary does outside any tenant's service (startup, deploys, the management API, a request that resolves no service) stays under the binary's own `service.name`, `cufflink-<component>`, with no `service.namespace`. That is what tells the platform's telemetry from a tenant's.

## Whose telemetry it is

### The process

Every span and log record a binary exports carries its process's resource:

| Resource attribute | Value |
|--------------------|-------|
| `service.name` | `cufflink-platform`, `cufflink-worker`, `cufflink-web-runner` or `cufflink-ext-runner` |
| `cufflink.component` | `platform`, `worker`, `web-runner` or `ext-runner` |
| `cufflink.tenant` | the tenant of a runner that serves one (`WEB_TENANT`, `EXT_TENANT`); absent otherwise |
| `service.instance.id` | the host's name (`HOSTNAME`), so that a fault confined to one replica can be found; absent when `HOSTNAME` is unset or empty |

`OTEL_RESOURCE_ATTRIBUTES` adds to these (`deployment.environment.name=prod`, for one). It cannot replace the first three. A `service.instance.id` it names replaces the host's name.

Loki's own defaults make `service.instance.id` a stream label. The canonical [`loki-config.yaml`](#the-canonical-monitoring-assets) keeps it structured metadata (`ignore_defaults: true`), and a Loki of your own should do the same: a container's host name is new with every container, so as a label it would open a new stream with each one.

### The scope

A span can declare a **scope**: the tenant it works for and, within the tenant, the service, the deployed version, the handler and the kind of execution, and the request it serves. The scope is six span attributes:

| Attribute | Value |
|-----------|-------|
| `cufflink.tenant` | the tenant's slug |
| `cufflink.service` | the service's name |
| `cufflink.version` | the deployment's version, as `v<n>` |
| `cufflink.handler` | the handler's name |
| `cufflink.kind` | `route`, `crud`, `hook`, `subscription`, `schedule`, `job`, `worker_route`, `sse_reducer`, `on_migrate` or `child` |
| `request.id` | the id of the request the work serves, set where the work starts ([the request id](#the-request-id)) |

A scope may name less than all six: one that names a tenant alone carries `cufflink.tenant` only. `request.id` is inherited and stamped like the other five, but it is not a scope of its own: a span or record that carries it and no tenant is still the binary's own, so a request that resolves no service still carries its id.

- **Spans inherit.** Every span opened under a span with a scope is exported with that scope, field by field: a field the span declares itself wins, the rest come from its parent. A span reads its parent's scope once, when it is opened, so a scope recorded on a span later reaches only the spans opened after that.
- **Log records carry it.** A log record emitted under any of those spans is exported with the same attributes. An attribute of that name the event sets itself is kept. A query for one request's lines and spans is therefore `request_id="…"` in Loki and `span.request.id = "…"` in TraceQL.
- **Outside a scope nothing is added.** Startup, deploys and the management API export as before, under the binary's `service.name`.

### Where a scope opens

| What runs | Span | Scope | `cufflink.kind` |
|-----------|------|-------|-----------------|
| A request to a custom route (`_fn/{handler}` or its declared path) | `request` | the service, its version, the route's handler | `route` |
| A request to a table, GraphQL or a table's event stream | `request` | the service and its version | `crud` |
| A request to `_meta/*` | `request` | the service and its version | none |
| A poll or retry of a job (`/svc/{tenant}/_jobs/{id}`) | `request` | the tenant alone | none |
| A guest handler, wherever it runs | `wasm_handler` | the service, the version of the module, the handler | `route`, `hook`, `subscription`, `schedule`, `sse_reducer`, `on_migrate`, `job` or `worker_route` |
| A subscription message, a schedule fire | `subscription`, `schedule` | the service, its version, the handler | `subscription`, `schedule` |
| A message an event stream's reducer handles | `sse_event` | the service, the handler | `sse_reducer` |
| A job a worker runs for a route, an after-hook, a long-running job | `worker_job` | the service, the job's version, the handler | `worker_route`, `hook`, `job` |
| A backup or restore job | `backup_job` | the service | `job` |
| A pass of a tenant's outbox relay that has rows to relay | `outbox_relay` | the tenant alone | none |
| What a runner's child prints (a web app, a native service) | `child_output` | the service and its version | `child` |

The Span column is the span's name on stdout (`span.name`). Tempo and the span metrics show its exported name: a request's [route name](#span-and-route-names); `{tenant}/{service}/{handler}` for a subscription message, a schedule fire and a reduced event-stream message; and `worker/sync`, `worker/async` or `worker/long` for a worker's job, whose handler is in `cufflink.handler`. The other spans are exported under the name in the table.

Everything a handler does (its queries, fetches, publishes, service and extension calls) and every line it logs, the guest's `[wasm]` lines included, is under one of these spans and so carries its scope. A service call another service's guest makes is its callee's from the callee's `request` span on, in the caller's trace and under its request id: the call carries the caller's `traceparent` and `X-Request-Id`, over HTTP and in process alike, and a `traceparent`, `tracestate` or `X-Request-Id` a guest sets on a call itself is dropped.

**A scope is recorded only once it is resolved.** A request takes its scope where the registry answers for its tenant and service, and a worker's job where what the job claims of itself matches the deployment the platform recorded. A request that resolves no service and a job that is refused carry no scope: they stay the platform's and the worker's own.

### Span and route names

A resolved request is named `{tenant}/{service}/{leaf}`: the handler under `_fn`, the first segment of a declared route's path (`:id` when it is a parameter), the table (or `graphql`), `_meta/{leaf}`; a job poll is `{tenant}/_jobs`. The same name is the `route` label of `cufflink_http_request_duration_seconds`.

**Nothing under `/svc` is named from its path.** Until a handler resolves it, such a request is `METHOD unmatched`, and it stays so when:

- its tenant or service is not registered, or its `_fn` handler is not a declared route;
- it is answered before a handler runs: the rate limiter's 429, load shedding's 503, a body over the limit (413), a CORS preflight. The status is still on the series.

A request for a table the service does not serve is `{tenant}/{service}/:id`. So neither span names nor the `route` label grow with what a scanner sends: their values are bounded by the services deployed and what those declare.

A request span carries `http.request.method`, `http.response.status_code` and, once a handler resolves it, `http.route` (see [HTTP requests](#http-requests)). Its `http.method`, the method as sent, is kept for the queries that name it, and is deprecated.

### Traces on log records

A log record exported over OTLP carries the trace id and the span id of the span it was emitted in, so a log line links to its trace. Under a parent propagated from another process (a `traceparent` header, a NATS message's headers) that is the caller's trace id. A record emitted outside any span carries neither.

### One trace per message

A subscription message, a schedule fire and a worker job each run under a span that continues the publisher's trace when the message carries one, and starts a trace of its own when it does not. Messages a pump handles are therefore separate traces, not one trace that lasts as long as the pump. A message an event stream's reducer handles always starts a trace of its own and links to the publisher's: every open stream reduces the same message, so continuing the publisher's trace would add a span to it for each stream. The `sse_event` span covers the reducer alone, not the events' delivery to the client, and a reducer that fails or answers a state over its limit marks it as an error and leaves a [run record](#messages-schedules-and-jobs). An event stream open for hours is not one trace either. A backup job and a pass of the outbox relay are traces of their own too, and a relay that finds nothing due exports no span.

### The request id

One id follows a request from the first hop to the last consumer: every span and log record under it carries it as `request.id`, so a consumer's lines name the request that caused them.

**Inbound.** A request's id is its `X-Request-Id` when that is 1 to 64 bytes of `A-Z`, `a-z`, `0-9`, `.`, `_`, `:` and `-`; when several are sent, the first such one. Anything else, and a request without one, gets a new UUID. The chosen id replaces the request's own headers, so every reader sees one value, and the response echoes it. The id is correlation, not authority: nothing is granted or refused by it. An edge proxy in front of the platform that sets the header therefore makes its id the request's, and a value that is malformed, or too long to belong in a span, is never logged.

`CUFFLINK_REQUEST_ID_INBOUND=mint` makes the platform mint an id for every request, for a platform that faces clients with no edge setting one. A well-formed id is still kept on a request whose service-identity header carries a token signed with one of the platform's `CUFFLINK_SERVICE_IDENTITY_KEYS` and not expired, so a service call made over HTTP keeps its caller's id. A forged, foreign or expired token keeps nothing: the request gets a new id.

**Where each run's id comes from:**

| Span | Its id |
|------|--------|
| `request` | the request's, as above |
| `subscription` | the message's `X-Request-Id`, checked by the same rule; minted when it is absent or malformed |
| `schedule` | minted for each fire |
| `worker_job` | for a route's or an after-hook's job, the message's `X-Request-Id`, checked; for a long-running job, the id it was enqueued under; minted when either is absent or malformed |
| `sse_event` | the message's `X-Request-Id`, checked; minted when it is absent or malformed |
| `on_migrate` | the deploy request's |

**Outbound.** Every hop the platform makes under a request id writes `X-Request-Id` beside `traceparent` and `tracestate`, a hop of a request that resolves no service included, and every reader matches the name without regard to case:

| Hop | The id | An `X-Request-Id` the guest set |
|-----|--------|----------------------------------|
| A NATS publish or request | written | dropped |
| An outbox row the platform writes (data events, audit records, webhooks) | stored with the row when it is written, and published with it by the relay | — |
| An outbox row a guest enqueues in its own transaction | the headers the guest passed, as before | the guest's choice |
| A worker's job, a long-running job, an extension call | written | — |
| A service call, over HTTP and in process | written | dropped |
| A fetch | written when the guest set none | kept |

A fetch keeps the guest's own `X-Request-Id`, because third-party APIs give that header meanings of their own. On the platform's own hops the platform's id always wins, so a consumer's id is the one its publisher ran under. A message published by an older platform, or an outbox row written before the upgrade, carries no id, and its consumer takes the one the table above gives a message without one.

### Tasks that run as long as their binary

A task that runs for as long as its binary, or as long as a deployment, a child or an event stream it serves, is not a unit of work, so it starts no trace. It is spawned with `Shutdown::spawn_loop`, under a root `{"name":"task",…}` span whose target is `cufflink::untraced` (`cufflink_telemetry::UNTRACED`). No span of that target is exported. The span has no parent, so the loop never joins the trace of whatever started it, and it frames the loop's stdout lines. A line the loop logs outside any other span carries no trace id, and a span the loop opens starts a trace of its own. Work that ends, such as a hook, an outbox write, a delivery, a job or a deploy, is spawned with `Shutdown::spawn` and stays in its caller's trace.

What such a loop does is traced as the unit of work it is, under a span opened with `parent: None`, so the span is a root whatever encloses it. A pass that finds nothing to do exports no span, and a failure is logged in its span and marks it as an error:

- a reload a change notification brings is a `reload` span; the periodic reload is not traced;
- the consumer reconciler traces what it does or fails to do for a service (starting, restarting or recreating its consumers, a failure, a bound durable gone from the server, a subscription outside its tenant) as a `reconcile` span naming the tenant and the service. A service waiting out its retry delay logs nothing and exports nothing. A pass that fails before reaching a service logs its failure in a `reconcile` span naming neither;
- a deploy-ready message is a `deploy_ready` span, which continues the deploy's trace;
- a web runner's deploy and undeploy events are `deploy_event` and `undeploy_event` spans;
- an extension runner's pass is a `reconcile` span when it starts or stops a child, cannot read what should run, finds a deployment it cannot run, or first finds its key refused, whatever woke it;
- an event stream that closes because more messages arrived than it can buffer logs that in an `sse_close` span of its own, naming the reason.

So a trace ends when the work it records ends, and every trace id a line carries names spans that are exported.

These tasks used to run under spans with the target `cufflink_shutdown`. A `RUST_LOG` directive that names `cufflink_shutdown` no longer matches them; name `cufflink::untraced` instead.

### stdout

The JSON lines keep their shape: `timestamp`, `level`, `fields`, `target`, `span` and `spans`, and every event field. Two things differ from v0.29:

- the `span` and `spans` entries of a span that declares a scope include its `cufflink.*` fields;
- the lines of a subscription message, a schedule fire or a worker job no longer list the pump's `{"name":"task",…}` entry first in `spans`: the message's span is the first entry.

A [run event](#run-events) is one line of target `cufflink::run` whose fields hold `cufflink.attributes`, the record's attributes as one JSON object. A guest's lines are of target `cufflink::guest`: `[wasm] <message>` for `log::*`, and the message with its fields as `cufflink.attributes` for `log::*_with` ([fields a guest adds](#fields-a-guest-adds)).

tower-http's `response failed` line, at error with the status and the latency, is written for a 5xx answer only where no run record carries the failure: outside `/svc/` (the platform's API, the runner API, `/health`, `/ready` and `/metrics`) and for `_meta/health`. A 5xx of any other request under `/svc/` is its run's `failed` record alone.

stdout carries everything, whatever is exported. The OTLP log export leaves out the diagnostics of the export path itself (events of `opentelemetry*`, `h2`, `hyper`, `hyper_util`, `reqwest`, `rustls` and `tonic`), which would otherwise be exported by the code they describe.

### What the collector makes of it

A binary exports a tenant's spans and lines under its own resource, with the scope as attributes. The canonical collector (`infra/monitoring/otel-collector-config.yaml`) regroups them: a span or log record that carries `cufflink.service` leaves the binary's resource for one of its own, on which

- `service.namespace` is the tenant (`cufflink.tenant`),
- `service.name` is the service (`cufflink.service`),
- `service.version` is the version (`cufflink.version`), when there is one,

and the three `cufflink.*` attributes they came from are removed. `cufflink.handler`, `cufflink.kind` and the binary's `cufflink.component` stay as they are. A record scoped to a tenant alone (the outbox relay, a job poll) is not regrouped as a service: it stays under the binary's `service.name`, with `cufflink.tenant` beside it as a resource attribute (`resource.cufflink.tenant` in TraceQL, the metadata `cufflink_tenant` in Loki), so no service appears in a tenant's list that the tenant did not deploy.

A collector without this mapping forwards the scope as plain attributes, and every line and span stays under `cufflink-<component>`, as before v0.30.0.

### Labels

What each store keeps of a record that went through the canonical collector:

| Store | Indexed, or a label | Beside the record |
|-------|---------------------|-------------------|
| Loki | the stream labels `service_name`, `service_namespace`, `cufflink_component`, `deployment_environment_name`, and no others | structured metadata: `detected_level`, `service_version`, `cufflink_handler`, `cufflink_kind`, `trace_id`, `span_id` and every other attribute of the record. The line is the message alone |
| Tempo | `resource.service.namespace`, `resource.service.name`, `resource.service.version`, `resource.cufflink.component` | `span.cufflink.handler`, `span.cufflink.kind` and the span's own attributes |
| Prometheus, [span metrics](#span-metrics) | `service_namespace`, `service`, `service_version`, `span_name`, `span_kind`, `status_code`, `cufflink_kind`, and `source="tempo"` from Tempo's generator | an exemplar `traceID` on the latency buckets |
| Prometheus, [Cufflink's metrics](#metrics) | each metric's own labels (`tenant`, `service`, `handler`, `kind`, …), the scrape's `job` (`cufflink-platform`, `cufflink-worker`) and `instance`. The external label `cluster` is added only to what this Prometheus sends on (remote write, federation, alerts), not to what is queried in it | — |

A Loki stream is therefore one service of one tenant as one kind of binary ran it in one environment, not each process that ran it: the pod and the instance are not labels.

## Run events

A **run** is one unit of work a binary does for a service: a request, a message, a schedule fire, a job. A run that leaves a record ends in exactly one, emitted by the binary that did the work when the work ends, and the run's root span gets the same attributes. The record is the place to read what a run did: its scope, its outcome, its duration, its request id and trace, and what it was asked. Which runs leave one is set out by kind below.

The record is a log record of target `cufflink::run`, `cufflink_event="run"` in Loki. Its body is a short sentence for people (`POST /orders/:id 422 refused 12.4ms`); every fact in it is also a field, and nothing parses it. On stdout its fields are one JSON object, the event field `cufflink.attributes`; over OTLP they are typed attributes of the record and the string is not sent. `RUST_LOG` filters `cufflink::run` like any target: `cufflink::run=off` turns the records off and keeps the span attributes.

### What every record carries

| Attribute | Loki | Value |
|-----------|------|-------|
| `cufflink.event` | `cufflink_event` | `run` |
| the [scope](#the-scope) | `service_namespace`, `service_name`, `service_version`, `cufflink_handler`, `cufflink_kind` | as every scoped record carries it. A run that resolved no service carries none |
| `cufflink.outcome` | `cufflink_outcome` | `ok`, `refused`, `failed` or `cancelled` |
| `cufflink.duration_ms` | `cufflink_duration_ms` | from the run's start to its end, to the microsecond. A request ends when its answer is ready; a message, fire or job ends when its handler answers or fails, before its delivery is settled |
| `request.id` | `request_id` | [the request id](#the-request-id) |
| trace id, span id | `trace_id`, `span_id` | the root span's, so the record opens its trace |
| `cufflink.commit` | `cufflink_commit` | the commit the deployment named; absent when it named none |
| `cufflink.platform.version` | `cufflink_platform_version` | the binary's release |

What a run did, it tallies, on every kind of run:

| Attribute | Value |
|-----------|-------|
| `cufflink.db.calls`, `cufflink.db.duration_ms` | the guest's database calls, and the statements the platform ran for the run (a CRUD route's and its hooks'), and their time |
| `cufflink.http.calls`, `cufflink.http.duration_ms` | the guest's fetches, each of a `http_fetch_many` counted on its own |
| `cufflink.service_calls`, `cufflink.service_call.duration_ms` | the guest's service calls |
| `cufflink.nats.published` | the guest's NATS publishes and requests |
| `cufflink.wasm.wait_ms` | how long the guest waited for admission before it started |

A count or a time a run tallies is present only when it is not zero. Loki turns every `.` of an attribute's name into `_`, so a query names `cufflink.outcome` as `cufflink_outcome`.

### HTTP requests

Every request under `/svc` leaves a record, `_meta/health` excepted. The platform's own API, `/health`, `/ready` and `/metrics` leave none. A request no handler resolves (an unknown tenant, service or route, or one answered before its handler runs, such as a 429 or a 413) leaves a record with no scope and no `http.route`, so what a scanner sends is counted without naming anything. A service called in process leaves a record of its own, under its caller's request id.

| Attribute | Value |
|-----------|-------|
| `http.request.method` | the method; one outside the known methods is `_OTHER` |
| `http.route` | the declared route, its parameters as `:name` (`/orders/:id/confirm`); `/_fn/{handler}` under `_fn`; `/{table}`, `/{table}/:id`, `/{table}/batch`, `/{table}/stream`, `/graphql/schema` for CRUD; `/_meta/{leaf}`; `/_jobs/:id` |
| `http.response.status_code` | the status answered; absent when the client went away first |
| `user_agent.original` | the client's `User-Agent`, cut to 256 bytes |
| `cufflink.auth.method` | `jwt`, `api_key` or `service` |
| `cufflink.auth.api_key_id` | the key's id, never the key |
| `user.id` | the subject the request was authenticated as |
| `cufflink.auth.service_account` | `true` for a service account |
| `cufflink.caller.service`, `cufflink.caller.delegated` | the calling service of a service call, and `true` when it carries a user's identity |
| `cufflink.claim.<name>` | each claim the manifest names in `observability.claims`, when the token holds it as a string, a number or a boolean |

The request span carries the same attributes. A 4xx is `refused` and a 5xx `failed`. A 5xx the platform answered for a fault of its own names that fault's class in `error.type` (`trap`, `deadline_exceeded`, `database`, …), and any other names its status. A client that goes away before the answer leaves a `cancelled` record without a status.

A token's email, name and other identifying claims are never recorded: a manifest that names one in `observability.claims` is refused at deploy ([Building on Cufflink](building-on-cufflink.md#what-a-run-records-of-its-caller)).

### Outcome and level

| Outcome | Level | Means |
|---------|-------|-------|
| `ok` | info | the work was done |
| `refused` | info | the run declined the work: a 4xx, a message given up or put off by its handler, a payload the handler does not take |
| `failed` | error | the run could not do the work: a 5xx, a trap, a timeout, a database fault, a panic of the platform's |
| `cancelled` | info | the run was stopped before it ended: its client went away, or the binary shut down |

The level is the record's severity, so Loki's `detected_level` and `cufflink logs --level` follow it. A `failed` run's root span has the status `ERROR`.

### Errors

A `failed` or `cancelled` record names its class in `error.type`, one of a closed set, so it can be grouped:

| `error.type` | From |
|--------------|------|
| `500`, `502`, `503`, `504`, … | an HTTP status the guest or the platform answered |
| `trap`, `out_of_memory`, `deadline_exceeded`, `runtime` | the guest's execution: a trap, its memory limit, its deadline, or another fault of the run. `runtime` is also a platform handler's failure |
| `invalid_answer` | a guest answer the platform cannot read |
| `database`, `pool` | the database, or its connection pool |
| `internal` | any other fault of the platform's, a Rust panic in the run included |
| `interrupted`, `cancelled` | a shutdown, a client that went away |
| `enqueue` | a schedule fire whose job could not be enqueued |
| `reducer_failed`, `state_over_limit` | an event stream's reducer whose answer is not a reduction, or that answered a state over its limit |

`cufflink.error.message` is the platform's own text for the failure, cut to 512 bytes: the message the client received (`Internal database error`) or the execution's (`WASM execution timed out after 30s`). A message, a schedule fire, a job, a reduction and an `on_migrate` hook read the execution error that stopped them by one rule, in the words a client receives for it; a reduction run on a worker, whose error holds no execution error, is read by its error's class. It is never a driver's error and never a guest's body. The detailed `Database error: …` lines stay error-level lines of their own, in the run's span and under its request id, because their text can hold row values. So do the causes of a platform handler's failure (`A platform handler failed`) and of a fire not enqueued (`A schedule fire was not enqueued: …`), in their `error` field.

### Messages, schedules and jobs

**Subscriptions.** A message its handler ran, a guest's or the platform's own (`delete_cascade`, `update_field`, `webhook`), leaves one record, emitted once the delivery is settled. It carries:

| Attribute | Value |
|-----------|-------|
| `messaging.system` | `nats` |
| `messaging.destination.name` | the message's subject |
| `messaging.consumer.group.name` | the durable consumer |
| `messaging.message.id` | the `Nats-Msg-Id` header, when the publisher set one |
| `cufflink.delivery.attempt` | JetStream's delivered count |
| `cufflink.answered.status` | the status the guest answered, when it answered |
| `cufflink.delivery.dead_lettered` | `true` when the message was dead-lettered |

The outcome is read from what the handler did, never from how the delivery is acknowledged. A guest that answers 500 under `ack = always` is acknowledged, and its record is `failed` with `error.type=500`. A guest that gives the message up (`terminal`) or asks for it later (`retry_after`) is `refused`. An answer the platform cannot read is `failed` with `error.type=invalid_answer`, and one it could not hold to deliver is `failed` with `error.type=runtime`, whatever its status does to the delivery. A message the binary was stopping before its handler started leaves no record, and neither does one put off for capacity: its redelivery is its run. One given up for capacity once its deliveries run out is `failed` with `error.type=503`. A payload that is not JSON is `refused`.

**Schedules.** A fire that runs inline leaves one record with `cufflink.schedule.name`, `cufflink.schedule.fire_at` (RFC 3339) and `cufflink.schedule.catch_up`. A fire run as a job leaves none on the platform: its span carries `cufflink.job.id`, and the job's record on the worker is the fire's. A fire whose job cannot be enqueued is `failed` with `error.type=enqueue`. A superseded fire is not a run.

**Worker jobs.** A job the worker ran leaves one record, on the worker, when the job ends. It carries `cufflink.job.kind` (`sync`, `async` or `long`), the deployment's version and commit, and for a long-running job `cufflink.job.id` and, when it was enqueued by a user, their `user.id`. A long-running job a schedule enqueued carries `cufflink.schedule.name`. A long-running job that runs out of attempts carries `cufflink.delivery.dead_lettered` once its dead letter is filed. A long-running job put off for capacity without spending an attempt leaves no record; one past its deferrals, whose attempt is spent, is `failed` with `error.type=503`. A long-running job whose answer could not be delivered, or whose result is too large to read, fails, and so does its record. A long-running job whose answer is not a valid envelope completes with that answer as its result, so its record is `ok`, where a sync or async job's, like a subscription's, is `failed` with `error.type=invalid_answer`. A job whose deployment is unknown, or whose identity does not match its deployment, is not a run of the guest and leaves no record: it stays the `cufflink_worker_job_identity_mismatch_total` counter and its warning.

**Event streams.** A reduction leaves a record only when it leaves no state. One its execution stopped ends as any run that execution stops: `failed` with the execution's class (`trap`, `deadline_exceeded`, …), `cancelled` for a shutdown or a cancellation, and no record when the binary was stopping before it started. One whose request the memory budget has no room for is `failed` before the reducer runs, as a request is: `503` while the budget is spent, `out_of_memory` when the request alone passes its service's share, `internal` when it cannot be written otherwise. One whose answer is not a reduction is `failed` with `reducer_failed`, and one that answered a state over its limit with `state_over_limit`. A reduction that succeeds leaves its `sse_event` span alone.

**`on_migrate`.** The hook runs in an `on_migrate` span under the deploy and leaves one record when it ends. One its execution stopped ends as any run that execution stops, in a hook's words (`Hook execution timed out after 30s`). One refused for want of capacity is `failed` with `503`, a fault of the platform's with `internal`, and one the guest answered with anything but a 2xx, or with a 2xx whose body carries a string `error`, is `failed` with the status the deploy answers for it (`401`, `403`, `404`, `422`, and `400` for any other status, a 5xx included) and no message, since the words are the guest's.

### Fields a guest adds

A guest built with `cufflink-fn`'s `wide-events` feature, on a platform that advertises `wide_events`, adds fields of its own to its run's record and root span (`event::set`, `event::extend`), a domain code (`event::error_code`, `cufflink.error.code`, on any outcome), and fields to a line it logs (`log::info_with` and the other levels), under the rules of the [WASM guide](wasm-guide.md#wide-events). They are typed attributes like the platform's, under the guest's own keys (`order.id`, `order_id` in Loki).

| Attribute | Value |
|-----------|-------|
| `cufflink.error.code` | the code the guest set |
| `cufflink.event.dropped` | the guest's fields refused by the key rules and limits |
| `cufflink.event.truncated` | the guest's string values cut to 256 bytes |
| `cufflink.idle` | `true` when the guest called `event::idle()` on a run whose record is still written |

A schedule fire, inline or run as a job, whose guest called `event::idle()` and that ended `ok` leaves no record: its span is still exported, and an inline fire is still counted in `cufflink_schedule_runs_total`. An idle fire that fails leaves its `failed` record, with `cufflink.idle`. Every field a guest's call drops, from a run or a line, is counted in `cufflink_guest_event_fields_dropped_total`.

### Querying

```logql
{service_namespace="acme"} | cufflink_event="run" | cufflink_outcome="failed"
{service_name="orders"} | cufflink_event="run" | cufflink_duration_ms > 500
{service_namespace="acme"} | request_id="4bf92f35-77b3-4da6-a3ce-929d0e0e4736"
```

The first finds a tenant's failed runs, the second a service's slow ones, the third every record of one request, its run events and its lines alike.

## Settings

| Setting | Read by | Values | Default |
|---------|---------|--------|---------|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | platform, worker, web-runner, ext-runner | the collector's OTLP/HTTP address, e.g. `http://otel-collector:4318` | unset: nothing is exported |
| `OTEL_RESOURCE_ATTRIBUTES` | the same four | `key=value,…`; name the environment with `deployment.environment.name=<env>` | unset |
| `RUST_LOG` | the same four | a `tracing` filter | `info,cufflink_<component>=debug`; the platform's also keeps a guest's debug lines (`info,cufflink_platform=debug,cufflink::guest=debug`) |
| `CUFFLINK_REQUEST_ID_INBOUND` | platform | `keep`, `mint` ([the request id](#the-request-id)); read without regard to case or surrounding spaces, and any other value stops the platform at start | `keep` |
| `LOKI_URL` | platform | the Loki that [`cufflink logs`](#logs-cufflink-logs) reads | unset: the command is refused |
| `LOKI_LABEL_MODEL` | platform | `legacy`, `scoped` ([below](#loki_label_model)) | `legacy` |
| `CUFFLINK_CHILD_TELEMETRY` | web-runner, ext-runner | `legacy`, `scoped` ([children's telemetry](deployment.md#childrens-telemetry)) | `legacy` |
| `CUFFLINK_CHILD_OUTPUT_LEVEL` | web-runner, ext-runner | `debug`, `info` ([children's telemetry](deployment.md#childrens-telemetry)) | `debug` |

Without `OTEL_EXPORTER_OTLP_ENDPOINT` a binary logs JSON on stdout and exports nothing. With it, traces and logs go out over OTLP/HTTP beside stdout. Worker spans for request/reply jobs and after-hooks are parented on the dispatching request's trace, so one trace follows a request from the platform onto the worker; long jobs start their own trace. Metrics are **not** pushed over OTLP by any component: Prometheus scrapes them ([metrics](#metrics)).

The last three settings each default to what every release before v0.30.0 did. Their values are read without regard to case or surrounding spaces, and a value that is neither of the two stops the binary at start, naming the variable and what it accepts:

```
LOKI_LABEL_MODEL has an invalid value "otlp": 'otlp' is not one of legacy, scoped
```

- **`LOKI_LABEL_MODEL`** says how the Loki behind `LOKI_URL` was fed, and so how the platform asks it for a service's lines. It changes nothing a binary exports.
- **`CUFFLINK_CHILD_TELEMETRY=scoped`** makes a runner's child that has an OpenTelemetry SDK report as its service: the runner sets the child's `OTEL_SERVICE_NAME` to the service and puts `service.namespace`, `service.version` and `cufflink.component` into its `OTEL_RESOURCE_ATTRIBUTES`. Under `legacy` the child receives the runner's own values.
- **`CUFFLINK_CHILD_OUTPUT_LEVEL=info`** logs what children print at `info`. At `debug` the default filter leaves those lines out, of stdout and of the export alike. The lines are logged inside a `child_output` span of the child whatever the two settings say, so with `info` a native service's output lands under its service without the service doing anything.

With the canonical assets, set `LOKI_LABEL_MODEL=scoped` on the platform and `CUFFLINK_CHILD_TELEMETRY=scoped` and `CUFFLINK_CHILD_OUTPUT_LEVEL=info` on the runners, as `docker-compose.yml` does, after reading [who can write a tenant's lines](#who-can-write-a-tenants-lines).

## Logs: `cufflink logs`

`cufflink logs [--follow]` is served by the platform's `/api/services/{id}/logs` endpoint (`/logs/tail` when following), which queries Loki's `query_range` API. It requires `LOKI_URL` to be set on the **platform** (the compose stack sets `LOKI_URL: http://loki:3100`); without it the command fails with `LOKI_URL not configured`. Logs only reach Loki when the binaries export them over OTLP, so both `OTEL_EXPORTER_OTLP_ENDPOINT` and `LOKI_URL` are needed for the command to return anything. The caller needs deploy authority in the service's tenant; the tenant in the query is the caller's own, never an argument.

`--since <duration>`, `--from` and `--to` (RFC 3339) pick the range (the last hour when none is given), `--search <text>` and `--level <level>` filter, `-n`/`--limit` caps the lines (100, at most 5000) and `--output <file>` saves them. `--follow` alone streams new lines; with a range it is an ordinary query.

### `LOKI_LABEL_MODEL`

How the platform finds a service's lines depends on how the Loki behind `LOKI_URL` was fed. `LOKI_LABEL_MODEL` (platform) says which; any other value stops the platform at start.

| Value | The query | Needs |
|-------|-----------|-------|
| `legacy` (default) | `{service_name="cufflink-platform"}`, filtered on the JSON **body** of each line for the service, the tenant, the severity and the search text: the query of every earlier release, byte for byte | A collector that still writes JSON bodies with the deprecated `loki` exporter (`loki.format: json`). Only the platform's own lines are found: a handler a worker ran is not |
| `scoped` | `{service_namespace="<tenant>", service_name="<service>"}`, then `\| detected_level="<level>"` and `\|= "<search>"` | A collector that maps the [scope](#the-scope) to `service.namespace` and `service.name`, and a Loki that takes OTLP with `service.namespace` as an index label. Lines are found whichever binary logged them, a worker's included |

The two settings are a pair: `scoped` against a Loki that was fed the legacy way finds nothing, and so does `legacy` against one fed over OTLP. The canonical collector no longer writes the legacy shape, so a platform beside it sets `scoped`.

Under `scoped` a line is the message alone, so each entry of `GET /api/services/{id}/logs` and of `/logs/tail` gains two optional members beside `timestamp` and `line`, and the CLI shows them:

- `level`: Loki's `detected_level`;
- `fields`: those of `cufflink_handler`, `cufflink_kind` and `trace_id` that Loki holds as the line's structured metadata; left out when it holds none of them.

Under `legacy` an entry is `timestamp` and `line`, as before. Under `scoped` the answer of `GET /api/services/{id}/logs` also carries `"label_model": "scoped"` beside `logs`; a `legacy` answer is byte for byte what it was.

Under both models the entries of an answer are oldest first, whichever requests they belong to, and a followed stream sends each line once. The query is sent with `direction=forward` and the limit, so `-n 100` over a range that holds more lines returns the oldest 100 of the range, not the latest: narrow the range (`--since`, `--from`) to read the latest.

The CLI prints an entry as the time, the level in brackets and the message, then the fields as `name=value`. Under `legacy` it reads the level, the target and the fields `tenant`, `service`, `table` and `operation` from the JSON line itself; a line that is not JSON is printed as it is.

`cufflink logs --output <file>` keeps what the terminal line was made from, in one form for the whole file. Under `legacy` that is each line as it is, a JSON record that says everything of itself; under `scoped` it is each entry as the API gave it, one JSON object a line with `timestamp`, `line` and, where Loki holds them, `level` and `fields`. The CLI reads the form from the answer's `label_model`, not from the entries, so an entry Loki holds nothing of beside its line is saved as JSON like the others. A followed stream is not saved.

Under `scoped` the answer is every line logged inside the service's scope, whichever binary logged it: the guest's own lines, and also what the platform or a worker logged while running the service (a refused statement, a denied egress, a failed publish). Under `legacy` it was the lines that named the tenant and service as fields. A tenant's deployers therefore read more of the platform's side of their service than before.

### Who can write a tenant's lines

`cufflink logs` returns what Loki holds, and Loki holds what the collector was sent. Neither model checks who sent a line:

- under `scoped`, the command returns whatever Loki holds under the tenant's `service_namespace` and the service's `service_name`;
- under `legacy`, it returns every line of the stream `service_name="cufflink-platform"` whose text holds `"service":"<service>"` and `"tenant":"<tenant>"`. What a guest logs cannot forge that through the platform's own records, where its text is a JSON string and its quotes are escaped. A record sent to the collector as `cufflink-platform` with those two attributes is returned like the platform's own.

**So anything that can reach the collector can write lines that appear in another tenant's `cufflink logs`, and on its dashboards, under either model.** A collector only receives, so nothing is read through it; a Loki, Tempo or Prometheus that can be reached is read, and written to, directly: none of the three asks who is calling (Loki's `auth_enabled: false`, Tempo's own OTLP receivers, Prometheus's `--web.enable-remote-write-receiver`), and a line pushed to Loki goes past every collector, the pinning one included. Two kinds of tenant code can reach what the binaries' networks reach:

1. **A runner's children.** A web app or a native service is the tenant's own process. It reaches whatever its runner's network reaches, whatever its environment says, and it is given the runner's `OTEL_EXPORTER_OTLP_ENDPOINT` under both values of `CUFFLINK_CHILD_TELEMETRY`. The shipped `docker-compose.yml` puts the one collector on the runner network: it is a single developer's stack.
2. **Guests, through `http::*`.** The tenant policy `egress` defaults to `warn`, which records a request to a private or internal address and lets it through ([policies](policies.md)). `enforce` refuses only a target that resolves to a private or otherwise internal address (loopback, RFC 1918, link-local, CGNAT, ULA and the like): until a tenant's `egress` is `enforce`, with no `allow_hosts` entry that names them, its guests can post to the collector, and read from and write to Loki, Tempo and Prometheus, on such addresses wherever the platform or the worker that runs them can; and one that answers on a public address (a managed OTLP gateway, a load balancer, a VPC range outside RFC 1918) they reach under either mode, with no violation recorded.

Therefore, wherever more than one tenant's code runs:

- **Before setting `LOKI_LABEL_MODEL=scoped` with native services or web apps on a shared collector, give each tenant's runners a collector of their own that pins the tenant on everything it forwards, and keep the shared collector off the runner network. This is required, not advice**: its configuration is `infra/monitoring/otel-collector-tenant.yaml`, described under [a runner's collector](deployment.md#a-runners-collector).
- That collector sets its tenant as `cufflink.tenant` and `service.namespace` on every resource, removes both names everywhere below it, and forwards nothing as `cufflink-platform` or `cufflink-worker`. What a runner's child sends is therefore stored under the runner's tenant whatever it claims, the runner's own lines with it, and is in no line the `legacy` query reads either.
- Set `egress` to `enforce` for every tenant ([tenant isolation](tenant-isolation.md#egress-memory-binding-and-redis)), and keep the collector, Loki, Tempo and Prometheus out of every `allow_hosts`. A runner's collector does nothing about guests, which run inside the platform and the worker.
- Keep the collector and the three stores on private addresses, or behind authentication: the `egress` policy does nothing for a host with a public address. Keep the collector's ports off any network a client can reach. The compose stack publishes 4317 and 4318 on the host.

With that in place, and the collector and the stores on internal addresses only, nothing of another tenant's is in a tenant's `cufflink logs`.

## `cufflink_service_info`

`cufflink_service_info{tenant, service, version, commit, mode}` is 1 for each service a platform replica has registered, which is each active service. It joins a tenant's span metrics to what is deployed:

- `version` is `v<n>`, the value of `service_version` on the service's span metrics and logs; `commit` is the commit the deploy named, and empty when it named none;
- it is written from the registry at each scrape, so a service that is disabled or deleted, and the version a redeploy replaced, are gone from the next scrape. A rollback, and a deploy that is skipped because nothing changed but names a newer commit, change the line too;
- each replica prints its own registry: query `max by (tenant, service, version, commit) (cufflink_service_info)`. A version or commit that was not there five minutes before marks a deploy, which is how the service dashboard draws its annotations;
- the platform alone serves it. A worker has no registry.

## The canonical monitoring assets

`infra/monitoring/` holds the configuration the compose stack runs and a deployment vendors as it is: each file works with the others, and the CI job `observability` proves them together on the two collectors, Loki, Tempo and Prometheus that `docker-compose.yml` names, with a platform and a worker built from the same commit (`platform/tests/observability.rs`, `.github/scripts/observability-stack.sh`).

| File | What it sets |
|------|--------------|
| `otel-collector-config.yaml` | A span or log record that carries a service's [scope](#the-scope) leaves the binary's resource for one named as the tenant's service: `service.namespace` is the tenant, `service.name` the service, `service.version` the version ([above](#what-the-collector-makes-of-it)). A record scoped to a tenant alone stays the binary's, with `cufflink.tenant` beside it. Traces go to Tempo and logs to Loki, both over OTLP. There is no metrics pipeline |
| `otel-collector-tenant.yaml` | [A runner's collector](deployment.md#a-runners-collector), for where more than one tenant's code runs: everything it receives is forwarded to the collector above as the telemetry of the one tenant its `CUFFLINK_TENANT` names. The compose stack declares it under the profile `tenant-collector` and does not start it |
| `loki-config.yaml` | OTLP ingestion with the stream labels `service_name`, `service_namespace`, `cufflink_component` and `deployment_environment_name`; everything else a line carries (`detected_level`, `service_version`, `service_instance_id`, `cufflink_handler`, `cufflink_kind`, `request_id`, `trace_id`, `span_id`) is structured metadata. Volume, level detection and patterns are on, which Logs Drilldown needs; lines are kept 30 days |
| `tempo.yaml` | Span metrics and service graphs written to Prometheus with exemplars, and local blocks for TraceQL metrics, which Traces Drilldown needs; traces are kept 7 days |
| `prometheus.yml` | Scrapes of the platform (`platform:8080`) and the worker (`wasm-worker:8081`), under the external label `cluster: cufflink`: set the labels that name your own environment. Prometheus is started with `--web.enable-remote-write-receiver` and `--enable-feature=exemplar-storage`, for what Tempo writes. It loads `alerts.yml` |
| `alerts.yml` | The [alerts](#alerts) on guest memory, checked with `promtool check rules` in CI |
| `grafana-datasources.yaml` | The datasources under the fixed uids `prometheus`, `loki` and `tempo`, linked to each other: a log line to its trace, a trace to its lines and its metrics, an exemplar to its trace |
| `grafana-dashboards.yaml`, `dashboards/` | The dashboards below, one Grafana folder for each directory, not editable in Grafana |

Set `LOKI_LABEL_MODEL=scoped` on a platform whose Loki is fed this way ([above](#loki_label_model)), and name the environment with `OTEL_RESOURCE_ATTRIBUTES=deployment.environment.name=<env>` on every binary.

The versions the files are proven on are those `docker-compose.yml` names: `otel/opentelemetry-collector-contrib` 0.128.0, `grafana/loki` 3.3.2, `grafana/tempo` 2.7.0, `prom/prometheus` v2.48.0 and `grafana/grafana` 12.1.0.

### The compose stack

| Component | Purpose | Host port (compose) |
|-----------|---------|---------------------|
| OpenTelemetry Collector | Receives traces and logs via OTLP | 4317 (gRPC), 4318 (HTTP) |
| Grafana Tempo | Distributed tracing backend | not published (internal `tempo:3200`) |
| Grafana Loki | Log aggregation | not published (internal `loki:3100`) |
| Prometheus | Metrics collection | 9090 |
| Grafana | Visualization dashboards | 3001 (login `admin` / `admin`) |

Note that host port **3100 is the web-runner**, not Loki. Loki and Tempo are reachable only from inside the compose network, which is where the platform (`LOKI_URL`) and Grafana talk to them. The stack sets `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_RESOURCE_ATTRIBUTES: deployment.environment.name=dev` on the platform, the worker and both runners, `LOKI_LABEL_MODEL: scoped` on the platform, and `CUFFLINK_CHILD_TELEMETRY: scoped` and `CUFFLINK_CHILD_OUTPUT_LEVEL: info` on the runners.

### Vendoring

A deployment does not edit these files into its own: it copies `infra/monitoring/` as it is at the tag of the Cufflink release it runs, into a directory of its own repository that holds nothing else, and keeps its own configuration beside that directory.

- **Copy at the release tag, and check it in CI.** A script that fetches the directory at the tag (a `sync-cufflink-monitoring` script, say) should also have a check mode that fails when the vendored bytes differ from the tag's, so that a change is made in Cufflink and arrives with a release, never by an edit in place.
- **What is yours stays beside it.** The collector, Loki, Tempo and Prometheus files name the compose stack's hosts (`tempo:4317`, `loki:3100`, `prometheus:9090`, `platform:8080`, `wasm-worker:8081`, and `otel-collector:4318` in a runner's collector), local storage and one external label. Give your stores those names on the monitoring network, or generate your files from the vendored ones; put your scrape targets, external labels, storage and alert rules in files of your own.
- **Dashboards are loaded from the vendored directory** by a file provider like `grafana-dashboards.yaml` (`foldersFromFilesStructure`, so `Tenants/` and `Platform/` are the Grafana folders; `allowUiUpdates: false`). Your own dashboards go in another directory under another provider. They can rely on the datasource uids `prometheus`, `loki` and `tempo` and on the label names of [the contract](#the-contract).
- **The settings go with the files.** A platform whose Loki is fed by the vendored collector sets `LOKI_LABEL_MODEL=scoped`. Bring in the collector and Loki first, then Grafana, then the platform's setting: lines Loki took before the change keep their old labels for as long as it keeps them, so the dashboards and `cufflink logs` show what was logged since.

### Span metrics

Tempo derives these from the spans it receives, so a tenant's service has request metrics without counting anything itself:

| Metric | Labels |
|--------|--------|
| `traces_spanmetrics_calls_total`, `traces_spanmetrics_latency` (histogram) | `service_namespace` (the tenant), `service`, `service_version`, `span_name`, `span_kind`, `status_code`, `cufflink_kind` |
| `traces_service_graph_request_total` and its latency histograms | `client`, `server`, `service_namespace` |

The spans a service is entered by are those of kind `SPAN_KIND_SERVER` (a request) and `SPAN_KIND_CONSUMER` (a message, a schedule's fire, a worker's job); their `span_name` is the [route name](#span-and-route-names) for a request, `{tenant}/{service}/{handler}` for a message, a schedule's fire and a reduced event-stream message, and `worker/sync`, `worker/async` or `worker/long` for a worker's job (its handler is `cufflink_handler`, not a `span_name`). The latency histogram's buckets (`traces_spanmetrics_latency_bucket`) carry exemplars, each the `traceID` of a request; the Prometheus datasource links that label to Tempo. Spans that carry no service scope are counted under their binary (`service="cufflink-platform"`, no `service_namespace`).

### Dashboards

| Dashboard | uid | Folder | Shows |
|-----------|-----|--------|-------|
| Tenant services | `cufflink-tenant` | Tenants | One row for each service of the chosen tenant: version and commit, requests a second, error ratio, p95, error logs, dead-lettered subscription messages and consumer lag, with links to its logs, its traces and its own dashboard; under it the panel "Runs", the tenant's failed and refused [runs](#run-events) a second by service and outcome; below them a row for each service with its requests, logs and traces |
| Service | `cufflink-service` | Tenants | One service: requests, errors and latency by handler, executions by kind, what Cufflink reports of its subscriptions, consumers and schedules, the tenant's whole dead-letter queue and outbox, deploys as annotations, logs and traces |
| Cufflink platform | `cufflink-platform` | Platform | The binaries themselves: readiness, HTTP, WASM slots, database pools, registry, deploys, policy violations, messaging as the binaries count it, the worker, the runners, shutdown, and the logs outside any service |

These replace the two dashboards of earlier releases (`cufflink-overview`, `cufflink-tenant-services`), which are gone.

Every query of a Tenants dashboard names the tenant (`service_namespace="$tenant"`, or `tenant="$tenant"` on Cufflink's own metrics), so two tenants with a service of the same name never share a panel; a test of the files refuses a query that does not (`testkit/tests/monitoring_assets.rs`). Metrics labelled with a service and no tenant (`cufflink_custom_route_duration_seconds`, `cufflink_router_wasm_binary_missing_total`) are on the platform dashboard alone.

The tenant and service lists are the tenants and services that logged within the dashboard's time range: widen the range when one is not listed. Preview tenants (`preview-…`) are listed once "Preview tenants" is set to `include`.

Tempo's service graph draws a node for each service name and labels its series with the tenant (`service_namespace`), so two tenants' services of the same name are one node there until the graph is filtered by `service_namespace`: it is a view across tenants, for whoever operates the platform.

### Alerts

`alerts.yml` holds these rules. Routing them (Alertmanager, or your own) is yours to set.

| Alert | Fires when | For |
|-------|------------|-----|
| `CufflinkGuestMemoryHigh` | Guests hold more than 80 % of the guest memory budget | 5 m |
| `CufflinkGuestAdmissionRefused` | Any invocation was refused for capacity under `enforce` | at once |
| `CufflinkGuestAdmissionWouldRefuse` | Under `warn`, any invocation would have been refused: the signal to watch before enforcing | at once |
| `CufflinkGuestMemoryDenied` | A guest's growth or a host buffer was denied, or under `warn` would have been | at once |
| `CufflinkBackgroundStarved` | The oldest background waiter has waited more than 5 minutes | 5 m |
| `CufflinkGuestLedgerLeak` | The ledger holds charges other than stack residues while no guest runs: a charge that was never credited | 10 m |
| `CufflinkProcessMemoryPressure` | Unreclaimable memory is above 90 % of the container's limit | 5 m |
| `CufflinkProcessOomKill` | The kernel killed a process in the container for memory | at once |

Stack residues are left out of the leak rule, because non-guest blocking work keeps threads, and so their residues, alive with nothing in flight.

## Probes

| Endpoint | Binary | Meaning |
|----------|--------|---------|
| `GET /health` | platform (`:8080`), worker (`:8081`), web-runner (`:3100`), ext-runner (`:3200`) | Liveness: 200 while the listener is open |
| `GET /ready` | platform | 200 `state: ready` once migrations and the registry have loaded and the database answers; 503 `starting`/`migrated` before that, and `shutting_down` from the shutdown signal until exit |
| `GET /ready` | worker | 200 `state: ready` once the tenant catalog has loaded (which needs the platform's migrations; until then the worker takes no jobs), its three JetStream consumers are up and the platform database answers within 2 s; 503 `starting` or `shutting_down` otherwise. The body also reports `catalog` (`loading`/`loaded`), `db`, `nats`, `redis`, `consumers {up, expected}` and `version` |

Point readiness probes at `/ready` and liveness probes at `/health`; the web-runner's and the ext-runner's readiness is `/_cufflink/ready`. At a shutdown the worker keeps its probe listener open until the drain is over, so `/ready` reports `shutting_down` and `/health` stays 200 throughout. The platform answers `/ready` with 503 `shutting_down` for `SHUTDOWN_UNREADY_DELAY_SECS` (default 0, for installs without a preStop hook) and then stops accepting connections while in-flight requests finish.

### Shutdown

On SIGTERM or SIGINT each binary runs a fixed sequence of phases within `SHUTDOWN_GRACE_SECS` (45 s): the platform `http` → `tasks` → `nats` → `telemetry`; the worker `tasks` → `http` → `nats` → `telemetry`; the web-runner `http` → `children` → `tasks` → `nats` → `telemetry`; the ext-runner `http` → `reconcile` → `calls` → `children` → `tasks` → `nats` → `telemetry`. The `nats` and `telemetry` flushes are capped at 5 s each. Every phase's duration is recorded in `cufflink_shutdown_phase_seconds{phase}` and logged; the process exits 1 when the HTTP drain or the tracked tasks (for the ext-runner, also its calls or children) overran the grace.

## Per-service introspection

Every deployed service automatically exposes three unauthenticated endpoints under a reserved `_meta` namespace — no service-author code required.

| URL | Purpose |
|-----|---------|
| `GET /svc/{tenant}/{service}/_meta/health` | JSON: `name`, `version`, `commit_hash`, `status`, `tenant`, `table_count`, `deployed_at`, `now`. Use for monitoring probes and uptime checks. |
| `GET /svc/{tenant}/{service}/_meta/openapi.json` | Auto-generated OpenAPI 3.0 spec for the service's CRUD + custom routes. |
| `GET /svc/{tenant}/{service}/_meta/docs` | Swagger UI HTML — opens the sibling `openapi.json` in an interactive explorer. |

Example:

```bash
curl -s https://api.example.com/svc/acme/audit-service/_meta/health | jq .
# {
#   "name": "audit-service",
#   "tenant": "acme",
#   "version": 2,
#   "commit_hash": "cfe69d4",
#   "status": "active",
#   "table_count": 1,
#   "deployed_at": "2026-04-26T08:02:17.249447+00:00",
#   "now": "2026-04-26T09:15:33.012001+00:00"
# }
```

These routes return 404 for unknown `(tenant, service)` pairs and don't require auth, so deploy-verification scripts and external probes can hit them directly.

## Web uploads

A web deploy says how long each step of its upload took, and so does the
platform's log, so a slow upload over a slow network path to the platform
shows where its time went without a dashboard
([design](design-notes/web-bundle-parts.md#9-timings-of-an-upload)).

The CLI prints a line for every attempt at a part (`Uploading part 7 of 20
of bundle 3f9a1c2b4d5e: 8388608 bytes in 4.0 s (2.0 MB/s)`) or an assembly
(`Assembling bundle 3f9a1c2b4d5e: answered in 6.5 s`), the reason and wait
of each failed attempt (`no answer after 120.0 s; trying again (2 of 3)`),
a line when a bundle's one request gets no answer and it goes in parts
instead (`Uploading bundle 3f9a1c2b4d5e: no answer after 120.0 s; sending
it in parts`), and a summary: `Sent 156.0 MB in 310.3 s (0.5 MB/s):
unanswered 120.0 s, parts 183.6 s, assembly 6.7 s`, whose phases add up to
about the total. A part's time is its request's: its bytes on the network and
the platform's write of them.

The platform logs these lines, each with `service_id` and the 12-digit
short hash of the part (`part`) or bundle (`bundle`). A part also carries
`bundle` and `index`, its place in the bundle counted from 1, when its
uploader named them, as the CLI does from v0.40.1 on. Times are whole
milliseconds.

| Message | Level | Fields | What it tells |
|---------|-------|--------|---------------|
| `Web part stored` | info | `size`, `stored`, `receive_ms`, `store_ms`, `elapsed_ms` | `receive_ms` is the body's arrival, the network; `store_ms` its check, write and record in object storage; `elapsed_ms` the whole request. A `receive_ms` close to the CLI's time for the part puts the time on the network, a large `store_ms` on object storage |
| `Web part not received` | warn | `received`, `receive_ms`, `status` | The body was cut short, or was over 16 MiB (`413`): how many bytes arrived, and after how long |
| `Web part not stored` | warn | `size`, `receive_ms`, `store_ms` (once the write was reached), `elapsed_ms`, `error` | The part was refused, or its write failed |
| `Web part request dropped before its answer` | warn | `size`, `receive_ms`, `elapsed_ms` | The client went away, for instance at its timeout, while the platform checked or stored the part; one that leaves while its body is still arriving ends the body, logged as `Web part not received` |
| `Web bundle uploaded` | info | `service`, `sha256`, `size`, `stored`; for the single upload `receive_ms`, `store_ms` | The bundle was stored or found stored, whole or assembled. The single upload streams its body into object storage as it arrives: `receive_ms` waited for the body's bytes, the network; `store_ms` was held back by the store while it took them, and waited for its last parts and completion after the last byte. The two add up to about the upload, so a large `receive_ms` puts its time on the network, a large `store_ms` on object storage |
| `Web bundle not stored` | warn | `received`, `receive_ms`, `store_ms`, `error` | The single upload was refused (a body that is not its hash, empty, past the limit, or broken off) or its write failed, after `received` bytes; nothing is stored at the bundle's key. `received` and the times are absent for one refused before its body was read |
| `Web bundle request dropped before its answer` | warn | `elapsed_ms` | The client went away before the single upload was answered, while its body was still arriving or after: an upload not yet complete is abandoned and nothing is stored, and one that had completed stays stored but is not recorded as an upload of the service, so the client's next attempt is answered `present` |
| `Web bundle assembly answered` | info | `parts`, `size`, `outcome` (`uploaded`, `present`, `incomplete`), `missing` (for `incomplete`), `turn_ms`, `slot_ms`, `read_wait_ms`, `write_wait_ms`, `parts_in_flight`, `part_store_max_ms`, `part_store_ms`, `complete_ms`, `stream_ms`, `elapsed_ms` | `turn_ms` waited for an assembly of the same bundle, `slot_ms` for one of the replica's two assembly slots; `stream_ms` stored the bundle from its parts while their bytes were read for its hash. Of it, `read_wait_ms` waited for the parts' reads, `write_wait_ms` for the bundle's writes (while the store asked for no more bytes, and for its last parts after its last byte), and `complete_ms` for the store to complete the bundle (zero for a bundle written whole). On S3 and GCS the store copies the parts itself ([deployment](deployment.md)), its requests cut short as [stalled storage requests](#stalled-storage-requests) are: `write_wait_ms` is then the wait for the copies after the last byte was read. `parts_in_flight` is the most part stores (sent or copied) that ran at once, `part_store_max_ms` the longest one with its resends, and `part_store_ms` the time from the first one's start to the last one's end (all zero for a bundle written whole, or composed by GCS in one request). A large `write_wait_ms` or `part_store_max_ms` puts the time on the parts' writes, a large `complete_ms` on the completion |
| `Web bundle not assembled` | warn | `parts`, `size`, the times and `parts_in_flight`, `error`, `cause` | The assembly failed, with the times it reached (zero for those it did not). `error` is what the deploy was answered: the store's status and error code when the store refused it (`store answered 411 MissingContentLength`). `cause` is the whole error, the store's answer included, with its bucket, key and request id, which the answer leaves out |
| `Web bundle assembly request dropped before its answer; the assembly runs on` | warn | `elapsed_ms` | The CLI's assembly request ended first; the assembly finishes, and the CLI's next attempt is answered `present` |

A reverse proxy that buffers request bodies before passing them on makes
`receive_ms` near zero: the time on the network is then in the CLI's
number alone.

### Stalled storage requests

The platform, the worker and the web runner reach object storage through
`cufflink-storage`, which cuts short a request that makes no progress
([setup](setup.md)) and logs each time it does, with `backend` and
`location` (the object's key, and its bucket for a read):

| Message | Level | Fields | What it tells |
|---------|-------|--------|---------------|
| `A storage request made no progress in time; trying it again` | warn | `request` (`write`, `part`, `copy`, `compose`, `open`, `resume`, `complete`), `attempt`, `attempts`, `timeout_ms` | A whole write or a part of a multipart upload had not finished within `timeout_ms` (the stall timeout for each 8 MiB it holds), a part copied inside the store (`copy`, S3) had no answer within the copy timeout, when one is set, an intermediate compose (`compose`, GCS) or an open or a resumed read had none within the stall timeout, or a multipart upload's completion (or GCS's last compose) had none within the completion timeout; the request is sent again, and its last attempt waits up to the request timeout |
| `A storage read stalled; resuming it from its next byte` | warn | `offset`, `size`, `resume`, `attempts`, `cause` | A read received no byte for the stall timeout, or its body broke, timed out or ended early, at byte `offset` of `size`; the rest is asked for by the object's ETag. Any byte that arrives resets the count, so `resume` counts stalls in a row. A healthy download longer than the request timeout logs one at each cut |

## Metrics

The platform serves Prometheus metrics on `/metrics` (`:8080`) and each worker on `:8081/metrics` (`WORKER_HTTP_PORT`). The web runner serves its own on `/_cufflink/metrics` (`:3100`), new in R2, only with `Authorization: Bearer $WEB_STATUS_TOKEN` and not at all without the variable; a scrape of it needs the token. The extension runner does the same on its port (`RUNNER_PORT`, 3200) with `EXT_STATUS_TOKEN`. Prometheus (`infra/monitoring/prometheus.yml`) scrapes `platform:8080` and `wasm-worker:8081` every 15 seconds, and neither runner: add a scrape with its token for the runners' series. The NATS server's own metrics are not collected: its monitoring port serves JSON, which Prometheus reads only through an exporter.

Histogram buckets: `*_seconds` metrics use 5 ms, 10 ms, 25 ms, 50 ms, 100 ms, 250 ms, 500 ms, 1 s, 2.5 s, 5 s, 10 s, 30 s, 60 s, 120 s, 300 s, 900 s; `*_bytes` metrics use 1 KiB, 16 KiB, 256 KiB, 1 MiB, 4 MiB, 16 MiB, 64 MiB, 256 MiB, 1 GiB.

### Requests, CRUD and deploys (platform)

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `cufflink_http_request_duration_seconds` | histogram | `method` (the nine standard methods or `other`), `route`, `status_class` | Request latency; `route` is the request's [span name](#span-and-route-names), never a raw path |
| `cufflink_http_requests_in_flight` | gauge | — | Requests being served |
| `cufflink_crud_requests_total` | counter | `tenant`, `service`, `operation` (`list`, `get`, `create`, `update`, `delete`, `batch`), `table` | CRUD requests for a table a registered service serves; a request for another service or table is not counted |
| `cufflink_services_total` | gauge | — | Active services (refreshed on each scrape) |
| `cufflink_service_info` | gauge | `tenant`, `service`, `version` (`v<n>`), `commit` (empty when the deploy named none), `mode` | Always 1: one series for each service this replica has registered, which is each active service, naming the version and commit it runs ([above](#cufflink_service_info)) |
| `cufflink_deployments_total` | counter | `result` (`attempted`, `success`, `failed`, `rejected`, `skipped`), `mode` | Deployment outcomes |
| `cufflink_deployment_wasm_missing_total` | counter | — | Deploys of a handler-bearing service that arrived without a WASM binary |
| `cufflink_deploy_import_rejected_total` | counter | — | Deploys refused (422) because the module imports a host function this platform does not provide |
| `cufflink_web_announce_failures_total` | counter | — | `deploy.web` events the platform could not publish after a web app's release, skipped release, rollback or legacy upload; the runners serve the version once they next read it |
| `cufflink_web_uploads_total` | counter | `result` (`uploaded`, `present`, `refused`, `error`) | Web bundles uploaded by content, whole or assembled from their parts: stored, already stored at that size, refused (a malformed hash, bytes that are not that hash, a service of another mode), or not stored because the platform failed (object storage or its database); alert on `error`, not on `refused`. An assembly answered with the parts it still needs is not counted |
| `cufflink_web_legacy_deploys_total` | counter | — | Web deploys that named no bundle (`web_artifact`), as CLIs older than v0.38.0 send: the CLIs to upgrade |
| `cufflink_deploy_lock_dropped_total` | counter | — | Deploy locks released by closing their session (an error, a cancelled request or a failed unlock) rather than by an unlock |
| `cufflink_deploy_jobs` | gauge | `status` (`queued`, `running`, `succeeded`, `failed`) | Deploys that run beyond their request (`POST /api/services/deploy?async=true`), by state, as this replica last counted them |
| `cufflink_sql_migrations_applied_total` | counter | `tenant`, `service` | SQL migrations deploys applied, those of a deploy that failed after them included |
| `cufflink_sql_migration_duration_seconds` | histogram | — | How long the SQL migrations of a deploy took, for deploys that applied any |
| `cufflink_schema_guard_findings_total` | counter | `kind` (`satisfied`, `drift`, `dependent`) | What the schema guard of a deploy found: changes the database held already, places where it contradicts the manifest, and objects outside the manifest that depend on what the deploy would drop |
| `cufflink_router_wasm_binary_missing_total` | counter | `service` | Custom route invoked but no loadable WASM binary was found |
| `cufflink_route_posture_undeclared_total` | counter | `service` | Custom route executed without a declared posture (legacy, unenforced) |
| `cufflink_rate_limited_total` | counter | — | Requests rejected by the rate limiter (when `RATE_LIMIT_ENABLED` is true, or unset under the hardened HTTP profile) |
| `cufflink_webhooks_delivered_total` / `cufflink_webhooks_failed_total` | counter | `event` | Webhook deliveries and failures of the dispatcher, which delivers for the tenants that enforce no outbox (`cufflink_webhook_deliveries_total` counts the others') |
| `cufflink_jwks_stale_served_total` | counter | `realm` | Tokens validated against a cached JWKS because Keycloak could not be reached (`KEYCLOAK_JWKS_MAX_STALE_SECS`) |
| `cufflink_http_load_shed_total` | counter | — | Requests answered 503 `server busy` because `HTTP_MAX_CONCURRENT_REQUESTS` were already in flight |
| `cufflink_crud_db_errors_total` | counter | `kind`, `status` | Database errors on data routes by SQLSTATE kind and the status answered (409, 422, 400, 503 or 500) |
| `cufflink_crud_filter_mode_total` | counter | `mode` (`v1`, `v2`) | List requests by filter mode |
| `cufflink_scope_decisions_total` | counter | `table`, `op`, `scope` (`all`, `rows`, `denied`, `widen`, `invalid`) | Row-scope decisions on scoped tables and routes |
| `cufflink_column_decisions_total` | counter | `table`, `columns` (`all`, `withheld`) | Column decisions on tables with [column permissions](column-permissions.md): whether the caller reads and writes every column |
| `cufflink_custom_route_duration_seconds` | histogram | `service`, `route` (the declared path, or the handler through `_fn`), `status_class` | Custom-route latency |
| `cufflink_strict_route_matches_total` | counter | `result` (`matched`, `document`, `passthrough`, `no_route`, `method_not_allowed`) | Strict-routing decisions; `document` is a path under a [public document](openapi.md#public-documents)'s mount |
| `cufflink_request_body_rejected_total` | counter | `reason` (`too_large`, `multipart`) | Custom-route bodies refused: over the route's limit, or not the multipart form the route takes |
| `cufflink_guest_response_v2_total` | counter | `body` (`empty`, `json`, `bytes`, `s3`, `sse`) | Response-v2 envelopes rendered |
| `cufflink_guest_event_fields_dropped_total` | counter | `tenant`, `service`, `reason` (`syntax`, `reserved`, `collision`, `count`, `bytes`, `value`, `not_json`, `no_run`) | Fields a guest set on its run or a line that were dropped ([fields a guest adds](#fields-a-guest-adds)) |
| `cufflink_guest_header_dropped_total` | counter | `name` | Response headers a guest set that the platform owns, dropped. `name` is the header, or `proxy-` or `access-control-` for those prefixes, so a guest cannot mint labels |
| `cufflink_s3_stream_bytes_total` | counter | — | Bytes of stored objects streamed to clients by `s3_object` responses |
| `cufflink_sse_streams_active` | gauge | — | Event streams open, CRUD and bridged |
| `cufflink_sse_rejected_total` | counter | `reason` (`cap`, `subject`) | Streams refused: the principal's cap reached, or a subject naming another service's events its manifest does not subscribe to |
| `cufflink_sse_bridge_streams_active` | gauge | — | Bridged (`sse(...)`) streams open |
| `cufflink_sse_bridge_events_total` | counter | `result` (`forwarded`, `reduced`, `dropped`, `reducer_error`) | Messages a bridged stream handled |
| `cufflink_sse_bridge_closed_total` | counter | `reason` (`client`, `timeout`, `reducer`, `shutdown`, `overflow`, `subscription_ended`) | Why bridged streams ended |
| `cufflink_service_identity_rejected_total` | counter | `reason` (`missing`, `format`, `unknown_key`, `signature`, `expired`, `not_yet_valid`, `lifetime`, `tenant`, `service`, `method`, `path`, `depth`, `caller`, `budget`, `delegation_expired`, `replayed`, `replay_capacity`, `replay_unavailable`) | Service identities refused on internal routes, spent budgets and refused delegated users refused anywhere, and invalid identities ignored on other routes |
| `cufflink_api_key_rejected_total` | counter | `reason` | Tenant API keys refused (unknown or expired) |
| `cufflink_api_keys_revoked_total` | counter | `reason` | Tenant API keys revoked |
| `cufflink_partner_key_rejected_total` | counter | `reason` (`malformed`, `unknown`, `revoked`, `expired`, `tenant`, `scope`) | Partner keys refused |
| `cufflink_partner_keys_active` | gauge | — | Partner keys neither revoked nor expired (refreshed periodically) |
| `cufflink_platform_admin_calls_total` | counter | `route` | Calls made with platform-admin authority |
| `cufflink_perm_cache_invalidations_total` | counter | `scope` | Permission-cache entries invalidated after a role change |
| `cufflink_policy_violation_total` | counter | `key`, `tenant`, `outcome` (`warned`, `denied`), `reason` | Tenant policy violations |
| `cufflink_route_credentials_stripped_total` | counter | `tenant`, `service` | Custom-route requests whose caller credentials were withheld from a guest without `forward_auth` under an enforced `tenant_binding` |
| `cufflink_policy_reload_total` | counter | `result` | Tenant catalog and policy reloads (the worker too) |
| `cufflink_webhook_dispatch_denied_total` | counter | `reason` | Webhook deliveries refused, e.g. an event whose tenant does not match its subject |
| `cufflink_wasm_hash_mismatch_total` | counter | `service_id` | Modules refused because storage holds bytes other than the deployment's hash (the worker too) |

### WASM execution (platform and worker)

`kind` is `route`, `hook`, `subscription`, `on_migrate`, `job`, `worker_route` or `sse_reducer`.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `cufflink_wasm_handler_duration_seconds` | histogram | `kind`, `result` (`ok`, `error`, `timeout`, `trap`, `memory_limit`, `shutdown`, `cancelled`, `overloaded`, `too_large`) | Guest execution time and outcome |
| `cufflink_wasm_inflight` | gauge | `kind` | Guests executing |
| `cufflink_wasm_queue_wait_seconds` | histogram | `kind` | Wait for an execution slot (`WASM_MAX_CONCURRENT`) |
| `cufflink_wasm_admission_refused_total` | counter | `tenant`, `service`, `class` (`interactive`, `nested`, `committed`, `background`), `reason` (`memory`, `service_share`, `service_concurrency`, `route_concurrency`, `pressure`), `mode` (`warn`, `enforce`) | Invocations refused unrun for capacity, or under `warn` those that would have waited; logged at most once a minute per tenant, service and reason under target `cufflink::wasm::budget`. `pressure` is the gate on the container's unreclaimable memory. Under `warn` an invocation that would have waited is admitted at once, so later counts can include refusals that only that over-admission caused: read them as an upper bound. A guest resuming from a released wait without a slot it had is counted here too ([wait pools](scaling.md#wait-pools)) |
| `cufflink_wasm_admission_wait_seconds` | histogram | `class`, `result` (`admitted`, `refused`) | Arrival to admission; `cufflink_wasm_queue_wait_seconds` is kept one release as an alias |
| `cufflink_wasm_admission_waiters` | gauge | `class`, and `delivery` | Invocations waiting for memory, and finished guests waiting for room to deliver their answers |
| `cufflink_wasm_memory_budget_bytes` | gauge | — | The guest memory budget in force (0 when off) |
| `cufflink_wasm_memory_in_use_bytes` | gauge | `class`, `stack_residue` and `delivery` | What the budget's ledger holds, `delivery` being the rooms of answers being decoded, counted beside the trees they make room for, so the total can read above the budget and overrun: reservations, linear memory, tables, the host's buffers for a guest (request bodies, parsed JSON, host-call responses, the guest's response until it is sent), and the stacks of blocking threads that ran a guest; set at every change and at scrape |
| `cufflink_wasm_memory_service_bytes` | gauge | `tenant`, `service` | The same per service; set at scrape |
| `cufflink_wasm_memory_denied_total` | counter | `tenant`, `service`, `kind`, `reason`, `what` (`grow`, `table`, `host`), `mode` | Growth or a host buffer past the budget or a service's share, or a delivered answer past the delivery limit (`reason="delivery_limit"`); denied under `enforce`, counted under `warn` (an upper bound, as above) |
| `cufflink_wasm_host_cap_total` | counter | `path`, `cap` (`response`, `fanout`, `image_input`, `image_pixels`, `image_targets`) | Host calls past a host cap: refused under `enforce`, counted under `warn` |
| `cufflink_wasm_estimate_bytes` | histogram | `kind` | Memory reserved at admission |
| `cufflink_wasm_admission_oldest_wait_seconds` | gauge | `class` | Age of the oldest invocation waiting for memory; for `background`, starvation shows here |
| `cufflink_wasm_capacity_retries_total` | counter | `kind` | Subscriptions and worker after-hooks run again in place after a mid-run capacity denial |
| `cufflink_wasm_wait_release_total` | counter | `kind`, `result` (`parked`, `answered_first`, `held_pool_full`, `held_service_pool_full`, `held_transaction`, `held_not_parkable`, `held_disabled`) | Outbound calls marked to release their slots, and what each did: gave its slots back, answered within `WASM_WAIT_RELEASE_AFTER_MS`, or ran past it holding them for the reason named. A call that could not have parked and was answered within the threshold is not counted ([wait pools](scaling.md#wait-pools)) |
| `cufflink_wasm_parked` | gauge | `kind` | Guests waiting without their slots now |
| `cufflink_wasm_parked_seconds` | histogram | `kind` | Time a guest waited without its slots |
| `cufflink_wasm_resume_wait_seconds` | histogram | `kind`, `result` (`resumed`, `deadline`, `cancelled`, `shutdown`) | From a waiting guest's answer to its slots retaken, or to the end that stopped it. A resume that reaches its deadline is also logged at `warn` under target `cufflink::wasm::budget` |
| `cufflink_wasm_blocking_threads` | gauge | — | Live blocking threads of the runtime, counted from its thread start and stop hooks less its worker threads; set at scrape |
| `cufflink_wasm_job_deferrals_total` | counter | `result` (`deferred`, `counted`) | Jobs put off for capacity, and those whose deferrals ran out and counted as a failed attempt |
| `cufflink_pump_admission_wait_seconds` | histogram | `kind` | A consumer's wait for room in the budget before it fetches |
| `cufflink_process_memory_limit_bytes` | gauge | `source` (`max`, `high`, `v1`) | The cgroup limit the budget was derived from |
| `cufflink_process_memory_current_bytes` | gauge | — | cgroup v2 `memory.current`, as the pressure gate last read it |
| `cufflink_process_memory_unreclaimable_bytes` | gauge | — | What the pressure gate reads: `anon + shmem + kernel`, or `memory.current` less the file cache |
| `cufflink_process_memory_events_total` | counter | `event` (`high`, `max`, `oom`, `oom_kill`) | cgroup v2 `memory.events`, as last read |
| `cufflink_wasm_memory_peak_bytes` | histogram | `kind` | Peak linear memory per execution |
| `cufflink_wasm_response_bytes` | histogram | `kind` | Response size per execution |
| `cufflink_wasm_limit_events_total` | counter | `limit` (`memory`, `length`, `response`, `table`, `budget`), `mode` (`warn`, `enforce`) | Guest limits hit |
| `cufflink_wasm_module_cache_entries` | gauge | — | Compiled modules cached (platform only; set at scrape) |
| `cufflink_wasm_module_compile_seconds` | histogram | `source` (`deploy`, `s3`) | Module compilation time |
| `cufflink_wasm_module_load_seconds` | histogram | `source` (`cwasm`, `compile`) | Time to load a module a replica had not cached: from its precompiled artefact, or compiled from the `.wasm` |
| `cufflink_wasm_artifact_mismatch_total` | counter | — | Precompiled artefacts refused because their bytes do not match the recorded hash |
| `cufflink_db_v2_calls_total` | counter | `op`, `result` (`ok` or the error kind) | Guest `db-v2` calls |
| `cufflink_db_v2_call_duration_seconds` | histogram | `op` | Guest `db-v2` call time |
| `cufflink_db_tx_open` | gauge | — | Guest interactive transactions open |
| `cufflink_db_tx_duration_seconds` | histogram | `outcome` (`commit`, `rollback`, `abandoned`) | Guest transaction lifetime |
| `cufflink_db_tx_abandoned_total` | counter | `reason` (`trap`, `deadline`, `shutdown`, `leaked`, `unread`) | Transactions the guest left open, rolled back by the platform; `unread` is one whose result passed the host response cap or the budget mid-stream |
| `cufflink_cache_calls_total` | counter | `op` (`get`, `mget`, `set`, `set_nx`, `del`, `incr`, `expire`, or `invalid` for a call that is not one), `result` (`ok` or `unavailable`, `timeout`, `invalid_key`, `invalid_ttl`, `too_large`, `protocol`) | Guest namespaced-cache calls |
| `cufflink_cache_call_duration_seconds` | histogram | `op` (as above) | Guest cache call time |
| `cufflink_service_calls_total` | counter | `caller`, `target` (`-` before the target is known), `result` (`ok`, `http_4xx`, `http_5xx`, `timeout`, `depth`, `unknown_service`, `transport`, `denied`) | Guest service calls |
| `cufflink_service_call_duration_seconds` | histogram | — | Guest service-call time |
| `cufflink_ext_calls_total` | counter | `caller`, `extension` (`-` for a call refused as `invalid` or `not_declared`, so a guest cannot add label values), `result` (`ok`, `invalid`, `not_declared`, `not_found`, `denied`, `too_large`, `timeout`, `unavailable`, `failed`) | Guest `ext_call` calls, each counted once by how it ended |
| `cufflink_ext_call_duration_seconds` | histogram | `extension` (as above) | Guest `ext_call` time, refusals included |
| `cufflink_egress_denied_total` | counter | `reason` (`invalid_url`, `scheme`, `metadata`, `unresolvable`, `body_too_large`) | Outbound guest requests the egress guard refused |
| `cufflink_nats_reply_ignored_total` | counter | — | `Cufflink-Reply` headers naming no platform inbox, ignored |
| `cufflink_db_guest_statement_duration_seconds` | histogram | `op` (`query`, `execute`, `execute_all`, `read_only`) | Guest database statements |
| `cufflink_nats_publish_unscoped_total` | counter | — | Guest `nats::publish`/`request` allowed only because the manifest predates `publishes` enforcement |
| `cufflink_nats_publish_denied_total` | counter | `reason` (`policy`, `reserved`, `claimed`, `invalid`) | Guest `nats::publish`/`request` denied: by the manifest's `publishes` allowlist, as a platform or another tenant's `dw.` subject, as a subject another tenant claims, or as not a subject (a wildcard, an empty token, over 1024 bytes). A v2 publish on what is not a subject is counted in `cufflink_nats_guest_publish_total{result="invalid"}` instead |
| `cufflink_nats_guest_publish_total` | counter | `mode` (`jetstream`, `core`), `result` (`ack`, `duplicate`, `sent`, `denied`, `no_stream`, `timeout`, `unavailable`, `invalid`, `too_large`) | Guest `nats::publish_with`/`publish_json`/`publish_core` calls (feature `nats-publish-v2`), each counted once by how it ended. A `denied` one is also in `cufflink_nats_publish_denied_total` (which says why) and an `unavailable` one in `cufflink_nats_publish_failed_total{kind="guest_v2"}`: sum within a family, never across |
| `cufflink_host_http_v2_total` | counter | `result` (`ok`, `denied`, `timeout`, `too_large`, `error`) | Guest `http::fetch_bytes`/`multipart` calls (feature `http-v2`) |
| `cufflink_host_storage_acl_total` | counter | `acl` (`private`, `public-read`), `result` (as `cufflink_host_storage_v2_total`) | Guest uploads that name a canned ACL (feature `storage-acl`) |
| `cufflink_host_storage_v2_total` | counter | `op` (`upload`, `head`, `download`, `delete`, `presign_upload`, `presign_download`), `result` (`ok`, `not_found`, `denied`, `too_large`, `not_configured`, `timeout`, `backend`) | Guest `storage::upload`/`head` calls (feature `storage-v2`), and `download`, `download_many`, `delete`, `presign_upload` and `presign_download`, which tell the guest only that they failed (a `download_many` slot, its outermost text). Each object of a `download_many` counts as one `download`, and those it had not read when it ended count as `too_large` when it was refused for its size (the fan-out cap, the response cap or the run's memory budget), as `timeout` when a deadline cut it, and as `backend` when the platform could not write its result; a `download` of a missing object is `not_found`, and one past the response cap or the run's memory budget `too_large`. Not counted: a call whose arguments the platform could not read from the guest or hold, an object a guest streams as its response, and the image transforms. A `not_configured`, `timeout` or `backend` result also logs a `warn` under target `cufflink::storage`, with `op`, `kind` and the whole error chain as `error`; the guest is told only the outermost text. Alert on those three: `denied` and `too_large` are the guest's own refusals |

### Messaging, registry and lifecycle

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `cufflink_subscription_messages_total` | counter | `tenant`, `service`, `handler`, `result` (`ok`, `error`, `invalid`, `nak`, `retry`, `dead_letter`, `terminal`) | Subscription messages by outcome; `error` includes a handler the shutdown stopped (its message is acknowledged); `nak` counts messages handed back at shutdown or when the loop stops, each once. Under `ack: on_success`, `retry` is a message delivered again, `dead_letter` one given up on and kept, `terminal` one given up on without a dead letter |
| `cufflink_subscription_handler_duration_seconds` | histogram | `kind` (`subscription`, `schedule`, `job`, `hook`, `backup`, `webhook`) | How long a consumer's handler took with a message (platform and worker) |
| `cufflink_pump_inflight` | gauge | `kind` | Messages being handled by the consumers of that kind (platform and worker) |
| `cufflink_pump_heartbeats_total` | counter | `kind` | Times a message still being handled had its `ack_wait` restarted |
| `cufflink_dlq_messages_total` | counter | `tenant`, `kind` (`sub`, `sched`, `job`, `hook`, `webhook`, `outbox`) | Messages stored in the dead-letter queue (`CUFFLINK_DLQ`) |
| `cufflink_dlq_publish_failed_total` | counter | `kind` | Dead letters the queue could not take; the message is handed back and stays in its stream |
| `cufflink_platform_stream_unavailable_total` | counter | `stream` | Attempts to create a platform stream (`CUFFLINK_DLQ`, `CUFFLINK_TICKS`, …) that failed; it is retried with backoff (platform and worker) |
| `cufflink_outbox_rows_written_total` | counter | `tenant`, `kind` (`event`, `audit`, `webhook`) | Rows written to a tenant's outbox (`outbox: enforce`) |
| `cufflink_outbox_published_total` | counter | `tenant`, `route` (`jetstream`, `core`, `reject`, `unauthenticated`), `result` (`ok`, `error`, `rejected`, `unauthenticated`) | Outbox rows the relay published, by where they went |
| `cufflink_outbox_dead_lettered_total` | counter | `tenant`, `reason` (`rejected`, `unauthenticated`, `exhausted`) | Outbox rows given up to the dead-letter queue: a subject the tenant may not publish, a message the server cannot carry, an audit or webhook row the platform did not write, or `OUTBOX_MAX_ATTEMPTS` failures |
| `cufflink_outbox_rows_unauthenticated_total` | counter | `tenant`, `kind` (`audit`, `webhook`) | Audit and webhook rows of an outbox whose MAC did not hold: written by something other than the platform (a guest's SQL), or altered since. Any is worth an alert |
| `cufflink_outbox_dead_letter_truncated_total` | counter | `tenant` | Dead letters of outbox rows the queue could not take whole (a payload the server cannot carry), stored with a reference to the row in place of the payload |
| `cufflink_outbox_relay_leader` | gauge | `tenant` | 1 on the replica that relays the tenant's outbox, 0 on the others |
| `cufflink_audit_records_total` | counter | `tenant`, `action_class` (`write`, `read`, `custom`) | Audit records made: of a row written, of a read of a `sensitive` table (made only where the tenant's records are durable), of a custom route called |
| `cufflink_audit_reads_unrecorded_total` | counter | `tenant`, `reason` (`sampled`, `coalesced`) | Reads of `sensitive` tables with no record of their own: not of the reads sampled, or counted into the next record of their kind |
| `cufflink_audit_publish_failed_total` | counter | `sink` (`legacy`, `durable`, `outbox`) | Audit records that were dropped: of a batch on `dw.{tenant}.logs`, on the stream of durable records (`CUFFLINK_AUDIT_DURABLE_ALL`), or of a custom route that could not be written to the outbox |
| `cufflink_webhook_deliveries_total` | counter | `result` (`delivered`, `retry`, `failed`, `dropped`, `deferred`) | Attempts to deliver the webhooks of tenants that enforce an outbox: taken by the receiver, to be made again, given up (refused, or the eighth), not made (the webhook was deleted or switched off meanwhile), or waiting for its webhook or tenant to have room on the replica (no attempt) |
| `cufflink_outbox_depth` / `cufflink_outbox_oldest_age_seconds` | gauge | `tenant` | Rows a tenant's outbox holds and the age of the oldest, measured by the leader every 30 s (a replica with relays lists the streams as often) |
| `cufflink_consumer_loops` | gauge | — | Subscription consumer loops running on the replica (set at scrape) |
| `cufflink_consumer_ops_total` | counter | `op` (`keep`, `create`, `update`, `handover`, `delete`, `release`) | What deploys did to durables |
| `cufflink_consumer_reconcile_runs_total` | counter | `result` (`ok`, `error`) | Reconciliations of a replica's consumer loops with the registry |
| `cufflink_consumer_reconcile_failures` | gauge | `tenant`, `service` | 1 while a service's loops could not be reconciled |
| `cufflink_consumer_missing` | gauge | `tenant`, `service`, `durable` | 1 while a durable a bound subscription names is not on its stream (the reconciler never creates it) |
| `cufflink_consumer_pending` / `cufflink_consumer_ack_pending` | gauge | `tenant`, `service`, `handler`, `durable` | Messages a durable has yet to deliver, and delivered but not yet acknowledged (set by the reconciler); what was reported of a removed service is forgotten |
| `cufflink_consumer_stream_unreadable_total` | counter | `stream` | Reconciliations that could not read a consumed stream; the services that consume it fail their pass, and no other |
| `cufflink_stream_ops_total` | counter | `op` (`create`, `update`, `keep`) | What deploys did to the streams manifests declare |
| `cufflink_stream_replicas_below_target` | gauge | `stream` | 1 while a consumed stream has fewer replicas than the platform's target |
| `cufflink_schedule_fires_published_total` | counter | `tenant`, `service`, `schedule`, `catch_up` (`true`, `false`) | Schedule fires published, once across replicas; a catch-up also logs `schedule_catch_up` |
| `cufflink_schedule_runs_total` | counter | `tenant`, `service`, `schedule`, `result` (`ok`, `error`, `coalesced`, `enqueued`) | Fires handled: run, not run under `overlap: skip` (`coalesced`), or enqueued as a job |
| `cufflink_schedule_lag_seconds` | histogram | — | How late a fire started after it was due |
| `cufflink_nats_publish_failed_total` | counter | `kind` (`core`, `jetstream`, `guest_v2`), `reason` (`timeout`, `error`) | Bounded publishes that failed |
| `cufflink_registry_version` | gauge | — | Registry reload generation (also in `/ready`) |
| `cufflink_registry_reload_total` | counter | `result` (`ok`, `error`) | Registry reloads, and refreshes of one service after its deploy, rollback, module upload or enabling. A refresh is discarded and read again when anything in the replica's registry changed under it, another service's refresh included, and gives up after three such reads. So several deploys or status changes landing on one replica at once can count an `error` on a healthy platform: each has committed, and the notification it sends makes the replica reload. Alert on `error` that persists, or that comes with `cufflink_registry_load_errors_total` or database errors, not on single counts during deploys |
| `cufflink_registry_load_errors_total` | counter | — | Service rows skipped because their manifest no longer decodes |
| `cufflink_public_docs_build_errors_total` | counter | — | [Public document](openapi.md#public-documents) builds that failed. A document is built when its service's version is loaded, so a reload or refresh that is read again after a concurrent change can count one document more than once. A document that failed answers 404 while its service stays routed |
| `cufflink_ready` | gauge | `state` (`starting`, `migrated`, `ready`, `shutting_down`) | 1 for the platform's current readiness state, 0 for the others |
| `cufflink_migrations_pending` | gauge | — | Control-plane migrations not yet applied |
| `cufflink_db_pool_max` / `cufflink_db_pool_size` / `cufflink_db_pool_available` / `cufflink_db_pool_waiting` | gauge | `pool` (`platform`, `tenant:{slug}`, `login:{tenant}:{service}`) | Connection-pool state (set at scrape; platform and worker). A `login:` pool is the one a service logs in through as its own role (`db_roles: enforce`) |
| `cufflink_db_role_fallback_total` | counter | `tenant`, `service` | Statements the service's role was refused that ran again as the platform (`db_roles: warn`); each is also a `cufflink_policy_violation_total{key="db_roles",reason="role_refused"}` and, once a minute for a service, a `db_role_fallback` log event with Postgres's message |
| `cufflink_db_role_provision_failures_total` | counter | `tenant`, `service` | Deploys around which the service's role could not be made or brought in order |
| `cufflink_db_role_verify_unanswered_total` | counter | `tenant`, `service` | Verifications that could not try a login as the role (server unreached, no connection to give): the binding keeps what was known of it, and a `db_role_verify_unanswered` log event names what was not answered |
| `cufflink_db_role_lock_dropped_total` | counter | — | Provisioning locks of a tenant database whose holder was dropped mid-work; the session is closed, and the lock with it |
| `cufflink_db_role_retire_failures_total` | counter | — | Roles of a deleted service, or of a replaced binding, that could not be retired: a platform-made role left able to log in, or another role left holding what the platform granted it (logged with what to run by hand) |
| `cufflink_db_role_unmap_failures_total` | counter | — | Bindings written whose other roles' mappings to the service could not be removed afterwards; the binding stands, and `db-role verify` reports a mapping left behind (`mapping`) |
| `cufflink_db_role_declarations_total` | counter | `tenant`, `result` | Deploys that declared a database role, by outcome: `bound`, `refreshed`, `unchanged`, `refused_login` (the password did not log in) or `refused`; each refusal is also a `db_role_declare_refused` log event at `warn`, with the full detail, and a `db_role.declare_refused` audit row |
| `cufflink_secret_operations_total` | counter | `op` (`seal`, `open`, `reseal`), `result` (`ok`, `error`, `stale`) | Stored secrets sealed, opened and sealed again for another row; `stale` is an `open` that found the sealed value older than a plaintext an earlier release wrote, and read the plaintext |
| `cufflink_secret_plaintext_rows` | gauge | `table` | Under `encrypted` storage, at startup: rows that still hold a secret's plaintext beside its sealed value, until `reseal --operation encrypt` |
| `cufflink_shutdown_phase_seconds` | histogram | `phase` (`http`, `tasks`, `reconcile`, `calls`, `children`, `nats`, `telemetry`) | Duration of each shutdown phase (every binary; each phase is also logged, as the platform's listener has closed by the later ones) |

### Worker

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `cufflink_worker_jobs_total` | counter | `kind` (`sync`, `async`, `long`), `result` | Jobs finished: `sync` `ok`/`error`; `async` `ok`/`error`/`interrupted`, counted per delivery (a failed after-hook is delivered up to three times, then dead-lettered); `long` `ok`/`failed`/`crashed`/`interrupted`/`retry`/`lease_lost` (`interrupted` = handed back at shutdown, `retry` = failed with another attempt to follow) |
| `cufflink_worker_inflight` | gauge | `kind` | Jobs executing |
| `cufflink_worker_job_identity_mismatch_total` | counter | — | Jobs refused because the identity they claim is not their deployment's |
| `cufflink_worker_reply_refused_total` | counter | — | Request/reply jobs refused, and not run, because their reply subject is not a `_INBOX.` inbox |
| `cufflink_job_transitions_total` | counter | `to` (`running`, `completed`, `retry`, `failed`, `released`) | Long jobs' state changes, counted by the worker, its reclaimer included; a `retry` asked of the platform (`POST …/_jobs/{id}/retry`) is counted by the platform |
| `cufflink_job_fence_lost_total` | counter | `op` (`execute`, `complete`, `retry`, `fail`, `release`) | Writes of an attempt the fence refused because the job changed hands; logged as `job_fence_lost` |
| `cufflink_job_lease_lost_total` | counter | — | Jobs whose worker could not extend the lease and gave them up |
| `cufflink_job_reclaimed_total` | counter | `reason` (`unpublished`, `lease_expired`, `exhausted`) | Jobs the reclaimer published again, or failed when out of attempts |
| `cufflink_job_backlog` | gauge | `tenant` | Jobs pending or running per tenant (set by the reclaimer) |

### Web runner

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `cufflink_web_runner_child_exits_total` | counter | `reason` | App processes that exited, and why |
| `cufflink_web_runner_drains_total` | counter | `outcome` (`drained`, `grace_elapsed`, `shutdown`, `undeployed`) | Replaced processes stopped: once their requests ended; at the end of `WEB_DRAIN_GRACE_SECS` with requests still running; by the runner's shutdown; by an undeploy or a refused key |
| `cufflink_web_runner_drain_seconds` | histogram | — | From a process being replaced to its being stopped |
| `cufflink_web_runner_draining` | gauge | — | Replaced processes still finishing their requests |

### Extension runner

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `cufflink_runner_api_requests_total` | counter | `endpoint` (`native`, `binary`, `environment`, `web`, `bundle`, `web_environment`), `result` (`ok`, `unauthorized`, `not_found`, `invalid`, `error`) | Exported by the platform: answers of its runner API to extension runners and tenant-scoped web runners: a refused runner key, and anything asked outside the key's tenant (`not_found`), included |
| `cufflink_ext_runner_children` | gauge | `state` (`ready`, `starting`, `crash_looping`, `refused`) | Native services' deployments by state: running and relaying calls; being started or waiting out a restart's backoff; not started again until their next deploy, for failing right after they start or for serving other extensions than their manifest provides |
| `cufflink_ext_runner_restarts_total` | counter | `reason` (`exit`, `signal`, `killed`, `unready`, `crash_loop`) | Children that failed and are started again: exited by themselves or on a signal, killed after three failed health probes, or never answered ready; `crash_loop` counts the failure after which the service is left stopped |
| `cufflink_ext_runner_calls_total` | counter | `result` (`ok`, `failed`, `unavailable`, `timeout`, `too_large`, `invalid`, `late`, `no_reply`) | Calls relayed: answered with a value or with the extension's own error; `unavailable`, `timeout` or `too_large` when the child answered that reserved code, could not be reached, or replied more than NATS carries, or the runner stopped relaying while the call waited for a slot; refused as malformed; not answered because the caller's deadline passed or the call had no reply subject |
| `cufflink_ext_runner_call_duration_seconds` | histogram | — | From taking a call to answering it |

Metrics that carry `tenant` and `service` can be filtered to a tenant's service; a metric with `service` and no `tenant` cannot tell two tenants' services of one name apart. Label cardinality is bounded by the deployed services, handlers and subscriptions: nothing is labelled from a path segment that did not resolve to one of them ([span and route names](#span-and-route-names)).

## Known limits

- **A child's lines link to a trace of ten seconds of its output.** `child_output` is a span for one window of the line budget of one output stream of a child: it opens with the window's first line and is exported when the window ends, ten seconds later at most, or when the child exits. A line a child prints carries that span's trace id, so its trace link books nowhere for those seconds, and then to the up to 100 lines the stream logged in that window, with the count of those the budget left out. It is not a trace of the request the child was serving. The line itself, under its service, is there at once.
- **No traces from inside a native service.** `cufflink-native` exports nothing itself: a native service's output reaches Loki through its runner, and the caller's `ext.call` span, under the calling service's scope, is what a trace shows of it. A child with an OpenTelemetry SDK of its own (a web app, say) exports what that SDK sends.
- **Tempo's service graph merges services of one name.** Two tenants' services of the same name are one node until the graph is filtered by `service_namespace` ([dashboards](#dashboards)).
- **NATS server metrics are not collected** by the canonical stack: the server's monitoring port (8222) serves JSON, which Prometheus reads only through an exporter. What the binaries count of their messaging is in [the metrics below](#messaging-registry-and-lifecycle).
- **The collector has no metrics pipeline.** Nothing Cufflink runs exports metrics over OTLP, and the canonical collector takes none. Prometheus scrapes Cufflink's metrics, and Tempo writes the span metrics.
- **Exemplars are on `traces_spanmetrics_latency_bucket`**, under the label `traceID` (Tempo 2.7 names it), and not on `traces_spanmetrics_calls_total`.
- **Requests answered before they resolve are `METHOD unmatched`**, a real service's included: a 429, a 503 from load shedding, a 413 and a CORS preflight are not attributed to a tenant in span metrics or in the `route` label ([span and route names](#span-and-route-names)).
- **The runners' own metrics are not scraped** by `prometheus.yml`; they need their status tokens ([metrics](#metrics)). The panels of the platform dashboard that read them stay empty until a scrape is added.
- **Dashboards list what logged.** A tenant or service that logged nothing in the dashboard's range is not in its lists.
- **Lines from before the switch keep their labels.** After a Loki starts being fed over OTLP, `cufflink logs` under `scoped` and the dashboards show what was logged since.
- **Who reaches the collector can write as anyone** ([who can write a tenant's lines](#who-can-write-a-tenants-lines)).
