use super::module::{load_wasm_module, UploadTracker};
use super::pipeline::DeployContext;
use crate::deployer::manifest::{ServiceManifest, TableDefinition};
use crate::errors::{PlatformError, PlatformResult};
use crate::policy::config::SchemaGuardConfig;
use crate::policy::PolicyKey;
use crate::registry::RegisteredService;
use crate::repo::deployments::{Adoption, Snapshot};
use crate::repo::services::Service;
use crate::runs::{record_commit, Ended, Running, Settlement};
use crate::schema_manager::adopt::{self, AdoptionReport};
use crate::schema_manager::executor::{
    apply_schema, check_adoption, ensure_schema, execute_online, execute_phase,
    prepare_schema_changes, AdoptionCheck, Direction, Guard, PreparedSchemaChanges, SchemaRequest,
    Tables,
};
use crate::schema_manager::guard::GuardReport;
use crate::schema_manager::migrate_exec::MigrationRef;
use crate::schema_manager::sql_migrations::{self, MigrationsReport};
use crate::tenant_sessions::{Purpose, ServiceSessions};
use crate::AppState;
use axum::http::StatusCode;
use cufflink_telemetry::run::{ErrorClass, RunEvent};
use cufflink_telemetry::{scoped_span, Kind};
use cufflink_types::manifest::validate::folded;
use cufflink_types::{HistoryMode, SchemaDiff};
use futures_util::FutureExt;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use tracing::{info, Instrument};
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub(crate) struct Options {
    pub allow_destructive: bool,
    pub accept_drift: bool,
    pub purge: bool,
    pub plan_only: bool,
    pub progress: Progress,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Progress(Option<Arc<Recorded>>);

#[derive(Debug)]
struct Recorded {
    pool: deadpool_postgres::Pool,
    job: Uuid,
}

impl Progress {
    pub(crate) fn recorded(pool: deadpool_postgres::Pool, job: Uuid) -> Self {
        Self(Some(Arc::new(Recorded { pool, job })))
    }

    pub(crate) async fn phase(&self, phase: &str, detail: Value) {
        let Some(recorded) = &self.0 else {
            return;
        };
        let mut progress = json!({ "phase": phase });
        if let (Some(fields), Some(details)) = (progress.as_object_mut(), detail.as_object()) {
            fields.extend(details.clone());
        }
        if let Err(e) =
            crate::repo::deploy_jobs::progress(&recorded.pool, recorded.job, &progress).await
        {
            tracing::warn!(job = %recorded.job, phase, error = %e, "deploy progress not recorded");
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct SchemaReport {
    pub schema_changes: Vec<String>,
    #[serde(flatten)]
    pub guard: Option<GuardReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adoption: Option<AdoptionReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql_migrations: Option<MigrationsReport>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(flatten)]
    pub unserved: Unserved,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Unserved {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub private_tables: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub no_longer_served: Vec<String>,
}

impl Unserved {
    fn of(manifest: &ServiceManifest, running: Option<&ServiceManifest>) -> Self {
        let served: BTreeSet<String> = running
            .into_iter()
            .flat_map(|running| &running.tables)
            .map(|table| folded(&table.name))
            .collect();
        let private_tables: Vec<String> = manifest
            .private_tables
            .iter()
            .map(|table| table.name.clone())
            .collect();
        Self {
            no_longer_served: private_tables
                .iter()
                .filter(|table| served.contains(&folded(table)))
                .cloned()
                .collect(),
            private_tables,
        }
    }
}

pub(crate) fn declared(manifest: &ServiceManifest) -> Vec<TableDefinition> {
    manifest.declared_tables().cloned().collect()
}

fn tables_of(manifest: &ServiceManifest, left: &Snapshot) -> Tables {
    Tables::of(
        manifest.schema,
        &declared(manifest),
        &left.tables,
        &left.adopted,
    )
}

async fn running(state: &AppState, service_id: Uuid) -> PlatformResult<Option<ServiceManifest>> {
    Ok(
        crate::repo::deployments::current_manifest(&state.platform_db, service_id)
            .await?
            .and_then(|manifest| serde_json::from_value(manifest).ok()),
    )
}

impl SchemaReport {
    fn of(prepared: PreparedSchemaChanges, phases: Phases, unserved: Unserved) -> Self {
        let noted = phases
            .migrations
            .iter()
            .flat_map(MigrationsReport::warnings);
        Self {
            schema_changes: phases.executed,
            guard: prepared.guard,
            adoption: phases.adoption.or(prepared.adoption),
            warnings: prepared.warnings.into_iter().chain(noted).collect(),
            sql_migrations: phases.migrations,
            unserved,
        }
    }

    pub(crate) fn adoption(&self) -> PlatformResult<Adoption<'_>> {
        match &self.adoption {
            Some(adoption) if adoption.deferred => Err(PlatformError::Internal(
                "an adoption deferred to after the migrations was never checked".into(),
            )),
            Some(adoption) => Ok(Adoption::Read(&adoption.adopted)),
            None => Ok(Adoption::Nothing),
        }
    }
}

async fn guard(state: &AppState, tenant_id: Uuid, options: &Options) -> PlatformResult<Guard> {
    let policies = state.tenants.policies_or_load(tenant_id).await?;
    Ok(Guard {
        mode: policies.mode(PolicyKey::SchemaGuard),
        accept_drift: options.accept_drift,
        purge: options.purge,
        accept_extra_columns: policies.config::<SchemaGuardConfig>().accept_extra_columns,
    })
}

fn adoption_check<'a>(
    verified: Option<&MigrationsReport>,
    settled: &'a [TableDefinition],
) -> AdoptionCheck<'a> {
    match verified {
        Some(report) if report.mode == HistoryMode::Apply && !report.run.pending.is_empty() => {
            AdoptionCheck::AfterMigrations { settled }
        }
        _ => AdoptionCheck::Now,
    }
}

async fn prepare(
    ctx: &DeployContext<'_>,
    tenant_pool: &ServiceSessions,
    leaving: i32,
    left: &Snapshot,
    verified: Option<&MigrationsReport>,
) -> PlatformResult<PreparedSchemaChanges> {
    let (state, manifest) = (ctx.state, ctx.manifest);
    let tables = tables_of(manifest, left);
    let settled = adopt::settled(&tables.adopted, &left.tables, &left.adopted);
    prepare_schema_changes(
        tenant_pool,
        &SchemaRequest {
            service: &manifest.name,
            ownership: manifest.schema,
            tables: &tables.managed,
            adopted: &tables.adopted,
            old_tables: &tables.left,
            leaving,
            allow_destructive: ctx.schema.allow_destructive,
            direction: Direction::Forward,
            adoption: adoption_check(verified, &settled),
            guard: guard(state, ctx.identity.tenant_id, &ctx.schema).await?,
        },
    )
    .await
    .map(|prepared| tables.noted(prepared))
}

fn migrations_of<'a>(
    ctx: &'a DeployContext<'_>,
    left: &'a Snapshot,
    plan_only: bool,
) -> sql_migrations::Deploy<'a> {
    sql_migrations::Deploy {
        identity: &ctx.identity,
        manifest: ctx.manifest,
        left,
        plan_only,
    }
}

pub(crate) async fn plan(
    ctx: &DeployContext<'_>,
    leaving: i32,
    left: &Snapshot,
) -> PlatformResult<SchemaReport> {
    let state = ctx.state;
    let unserved = unserved(ctx).await?;
    let tenant_pool = state
        .tenant_sessions
        .service(&ctx.identity, Purpose::Ddl)
        .await?;
    let migrations = sql_migrations::run(state, &migrations_of(ctx, left, true)).await?;
    let prepared = prepare(ctx, &tenant_pool, leaving, left, migrations.as_ref()).await?;
    let executed = prepared
        .additive_sql
        .iter()
        .chain(&prepared.destructive_sql)
        .chain(&prepared.online_sql)
        .cloned()
        .collect();
    Ok(SchemaReport::of(
        prepared,
        Phases {
            executed,
            migrations,
            adoption: None,
        },
        unserved,
    ))
}

async fn unserved(ctx: &DeployContext<'_>) -> PlatformResult<Unserved> {
    if ctx.manifest.private_tables.is_empty() {
        return Ok(Unserved::default());
    }
    let running = running(ctx.state, ctx.identity.service_id).await?;
    Ok(Unserved::of(ctx.manifest, running.as_ref()))
}

pub(crate) async fn apply(
    ctx: &DeployContext<'_>,
    service: &Service,
    left: &Snapshot,
    new_version: i32,
    uploads: &UploadTracker,
) -> PlatformResult<SchemaReport> {
    let (state, manifest) = (ctx.state, ctx.manifest);
    let hook = match (manifest.on_migrate.as_deref(), ctx.module()) {
        (Some(_), None) => return Err(PlatformError::BadRequest(
            "Manifest declares 'on_migrate' but no wasm_base64 was bundled in the deploy request. Upgrade your CLI to a version that bundles WASM with deploy.".into(),
        )),
        (hook, _) => hook,
    };
    let leaving = service.current_version;
    if ctx.schema.plan_only {
        return plan(ctx, leaving, left).await;
    }
    let unserved = unserved(ctx).await?;
    let verified = Verified {
        left,
        report: sql_migrations::run(state, &migrations_of(ctx, left, true)).await?,
    };
    let tenant_pool = state
        .tenant_sessions
        .service(&ctx.identity, Purpose::Ddl)
        .await?;
    ensure_schema(&tenant_pool, manifest.schema).await?;
    let prepared = prepare(ctx, &tenant_pool, leaving, left, verified.report.as_ref()).await?;
    ctx.schema
        .progress
        .phase(
            "schema",
            json!({ "statements": prepared.additive_sql.len() + prepared.destructive_sql.len() }),
        )
        .await;
    let handlers = manifest.declared_wasm_handlers();
    let load = |(bytes, sha256)| {
        uploads.mark(service.id, new_version);
        load_wasm_module(state, service.id, new_version, bytes, sha256, &handlers)
    };
    let run = match (hook, ctx.module()) {
        (Some(hook_name), Some(module @ (_, sha256))) => {
            load(module).await?;
            let hook = Hook {
                name: hook_name,
                service: RegisteredService {
                    service_id: service.id,
                    tenant_id: ctx.identity.tenant_id,
                    tenant_slug: ctx.identity.tenant_slug.clone(),
                    name: manifest.name.clone(),
                    manifest: manifest.clone(),
                    version: new_version,
                    wasm_hash: Some(sha256.to_string()),
                    commit_hash: None,
                },
            };
            run_phases(ctx, &tenant_pool, &prepared, verified, Some(&hook)).await?
        }
        (_, module) => {
            let phases = run_phases(ctx, &tenant_pool, &prepared, verified, None).await?;
            if let Some(module) = module {
                load(module).await?;
            }
            phases
        }
    };
    let online = online(state, ctx.identity.tenant_id, &prepared).await?;
    if !online.is_empty() {
        ctx.schema
            .progress
            .phase("online", json!({ "statements": online.len() }))
            .await;
    }
    let phases = Phases {
        executed: run.executed.into_iter().chain(online).collect(),
        ..run
    };
    Ok(SchemaReport::of(prepared, phases, unserved))
}

async fn online(
    state: &AppState,
    tenant_id: Uuid,
    prepared: &PreparedSchemaChanges,
) -> PlatformResult<Vec<String>> {
    if prepared.online_sql.is_empty() {
        return Ok(Vec::new());
    }
    let client = state.tenant_sessions.direct(tenant_id).await?;
    execute_online(
        &client,
        &prepared.online_sql,
        state.config.deploy_statement_timeout,
    )
    .await
}

fn left_applied(running: Option<&ServiceManifest>, target: &ServiceManifest) -> Option<String> {
    let left = running
        .map(|running| sql_migrations::left_applied(running, target))
        .unwrap_or_default();
    (!left.is_empty()).then(|| {
        format!(
            "SQL migrations are never rolled back: {} stay applied",
            left.join(", ")
        )
    })
}

pub(crate) async fn apply_rollback(
    state: &Arc<AppState>,
    service: &Service,
    tenant_slug: &str,
    manifest: &ServiceManifest,
    left: &Snapshot,
    allow_destructive: bool,
) -> PlatformResult<SchemaReport> {
    let running = running(state, service.id).await?;
    let tenant_pool = state
        .tenant_sessions
        .service(&service.identity(tenant_slug), Purpose::Ddl)
        .await?;
    ensure_schema(&tenant_pool, manifest.schema).await?;
    let tables = tables_of(manifest, left);
    let options = Options {
        allow_destructive,
        ..Options::default()
    };
    let prepared = prepare_schema_changes(
        &tenant_pool,
        &SchemaRequest {
            service: &manifest.name,
            ownership: manifest.schema,
            tables: &tables.managed,
            adopted: &tables.adopted,
            old_tables: &tables.left,
            leaving: service.current_version,
            allow_destructive,
            direction: Direction::Rollback,
            adoption: AdoptionCheck::Now,
            guard: guard(state, service.tenant_id, &options).await?,
        },
    )
    .await
    .map(|prepared| tables.noted(prepared))?;
    let executed = apply_schema(
        &tenant_pool,
        &prepared,
        &manifest.name,
        state.config.deploy_statement_timeout,
    )
    .await?
    .into_iter()
    .chain(online(state, service.tenant_id, &prepared).await?)
    .collect();
    let report = SchemaReport::of(
        prepared,
        Phases {
            executed,
            migrations: None,
            adoption: None,
        },
        Unserved::of(manifest, running.as_ref()),
    );
    Ok(SchemaReport {
        warnings: report
            .warnings
            .into_iter()
            .chain(left_applied(running.as_ref(), manifest))
            .collect(),
        ..report
    })
}

struct Hook<'a> {
    name: &'a str,
    service: RegisteredService,
}

struct Verified<'a> {
    left: &'a Snapshot,
    report: Option<MigrationsReport>,
}

struct Phases {
    executed: Vec<String>,
    migrations: Option<MigrationsReport>,
    adoption: Option<AdoptionReport>,
}

async fn run_phases(
    ctx: &DeployContext<'_>,
    tenant_pool: &ServiceSessions,
    prepared: &PreparedSchemaChanges,
    verified: Verified<'_>,
    hook: Option<&Hook<'_>>,
) -> PlatformResult<Phases> {
    let (state, manifest) = (ctx.state, ctx.manifest);
    let statement_timeout = state.config.deploy_statement_timeout;
    if hook.is_none() && manifest.migrations.is_empty() {
        return Ok(Phases {
            executed: apply_schema(tenant_pool, prepared, &manifest.name, statement_timeout)
                .await?,
            migrations: None,
            adoption: None,
        });
    }
    let progress = &ctx.schema.progress;
    let additive = execute_phase(tenant_pool, &prepared.additive_sql, statement_timeout).await?;
    progress
        .phase("additive", json!({ "statements": additive.len() }))
        .await;
    let migrations = match verified.report {
        Some(report) if report.mode == HistoryMode::Apply => {
            sql_migrations::run(state, &migrations_of(ctx, verified.left, false)).await?
        }
        report => report,
    };
    if let Some(report) = &migrations {
        progress
            .phase(
                "sql_migrations",
                json!({ "applied": report.run.applied.len(), "pending": report.run.pending.len() }),
            )
            .await;
    }
    let adoption = match &prepared.adoption {
        Some(found) if found.deferred => {
            progress
                .phase("adoption", json!({ "tables": prepared.adopted.len() }))
                .await;
            Some(
                check_adoption(tenant_pool, &prepared.adopted)
                    .await
                    .map_err(|error| applied_before(error, migrations.as_ref()))?,
            )
        }
        _ => None,
    };
    if let Some(hook) = hook {
        progress.phase("on_migrate", json!({})).await;
        migrate(state, hook, on_migrate_body(&prepared.diff)?).await?;
    }
    let destructive =
        execute_phase(tenant_pool, &prepared.destructive_sql, statement_timeout).await?;
    progress
        .phase("destructive", json!({ "statements": destructive.len() }))
        .await;
    let executed: Vec<String> = additive.into_iter().chain(destructive).collect();
    info!(
        "Applied {} schema changes for {} in phases",
        executed.len(),
        manifest.name
    );
    Ok(Phases {
        executed,
        migrations,
        adoption,
    })
}

async fn migrate(state: &Arc<AppState>, hook: &Hook<'_>, body: Value) -> PlatformResult<()> {
    let span = scoped_span!(
        "on_migrate",
        hook.service
            .identity()
            .scope(Some(hook.service.version))
            .running(Kind::OnMigrate, hook.name)
    );
    let run = Running::new(RunEvent::new(span.clone()));
    record_commit(run.event(), hook.service.commit_hash.as_deref());
    let caught = AssertUnwindSafe(crate::router::crud::execute_hook_as(
        crate::wasm_runtime::InvocationKind::OnMigrate,
        crate::wasm_runtime::Class::Committed,
        state,
        &hook.service,
        hook.name,
        body,
        None,
        None,
    ))
    .catch_unwind()
    .instrument(span)
    .await;
    let ran = match caught {
        Ok(ran) => ran,
        Err(panic) => {
            run.panicked();
            std::panic::resume_unwind(panic)
        }
    };
    let ended = ran.as_ref().map_or_else(unmigrated, |_| Ended::handled());
    run.finish(ended.end(Settlement::Settled));
    ran.map(drop).map_err(|e| {
        PlatformError::SchemaMigration(format!("on_migrate hook '{}' failed: {}", hook.name, e))
    })
}

fn unmigrated(error: &PlatformError) -> Ended {
    match error {
        PlatformError::Execution { class, message } => Ended::failed(*class, Some(message.clone())),
        PlatformError::RetryLater { message, .. } => Ended::failed(
            ErrorClass::Status(StatusCode::SERVICE_UNAVAILABLE.as_u16()),
            Some(message.clone()),
        ),
        PlatformError::Internal(message) => {
            Ended::failed(ErrorClass::Internal, Some(message.clone()))
        }
        _ => Ended::failed(ErrorClass::Runtime, None),
    }
}

fn applied_before(error: PlatformError, report: Option<&MigrationsReport>) -> PlatformError {
    let applied: Vec<String> = report
        .into_iter()
        .flat_map(|report| &report.run.applied)
        .map(MigrationRef::file_stem)
        .collect();
    if applied.is_empty() {
        return error;
    }
    let noted = |message: String| {
        format!(
            "{message}; the migrations this deploy applied stay applied: {}",
            applied.join(", ")
        )
    };
    match error {
        PlatformError::Validation(message) => PlatformError::Validation(noted(message)),
        PlatformError::Unavailable(message) => PlatformError::Unavailable(noted(message)),
        PlatformError::RetryLater { message, after } => PlatformError::RetryLater {
            message: noted(message),
            after,
        },
        PlatformError::Internal(message) => PlatformError::Internal(noted(message)),
        error => {
            tracing::error!(%error, "the adoption check after the migrations failed");
            PlatformError::SchemaMigration(noted(
                "the adoption check after the migrations failed".into(),
            ))
        }
    }
}

fn on_migrate_body(diff: &SchemaDiff) -> PlatformResult<Value> {
    Ok(serde_json::to_value(diff)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_on_migrate_hook_that_failed_names_what_stopped_it_and_never_the_guests_words() {
        let failed = |class, message: &str| Ended::failed(class, Some(message.into()));
        for (error, ended) in [
            (
                PlatformError::Execution {
                    class: ErrorClass::Trap,
                    message: "Hook execution error: WASM trap: unreachable".into(),
                },
                failed(
                    ErrorClass::Trap,
                    "Hook execution error: WASM trap: unreachable",
                ),
            ),
            (
                crate::router::retry_later(std::time::Duration::from_secs(1), false),
                failed(
                    ErrorClass::Status(503),
                    "guest capacity exhausted; the request was not run",
                ),
            ),
            (
                PlatformError::Internal("no WASM module is loaded".into()),
                failed(ErrorClass::Internal, "no WASM module is loaded"),
            ),
            (
                PlatformError::Validation("Hook error: loan 42 is still out".into()),
                Ended::failed(ErrorClass::Runtime, None),
            ),
        ] {
            assert_eq!(unmigrated(&error), ended, "{error}");
        }
    }

    fn request_text(diff: &SchemaDiff) -> String {
        let service = RegisteredService {
            service_id: uuid::Uuid::nil(),
            tenant_id: uuid::Uuid::nil(),
            tenant_slug: "acme".into(),
            name: "ferry-service".into(),
            manifest: ServiceManifest {
                name: "ferry-service".into(),
                ..Default::default()
            },
            version: 1,
            wasm_hash: None,
            commit_hash: None,
        };
        crate::router::crud::hook_request_text(
            on_migrate_body(diff).expect("body"),
            "handle_on_migrate",
            &service,
            None,
            None,
            &mut crate::wasm_runtime::budget::Hold::none(),
        )
        .expect("text")
    }

    #[test]
    fn on_migrate_reads_the_text_it_always_read() {
        assert_eq!(
            request_text(&SchemaDiff::default()),
            r#"{"auth":null,"body":{"added_columns":[],"added_tables":[],"dropped_columns":[],"dropped_tables":[],"nullability_changes":[],"type_changes":[]},"handler":"handle_on_migrate","headers":{},"method":"HOOK","service":"ferry-service","tenant":"acme"}"#
        );
        assert_eq!(
            request_text(&SchemaDiff {
                added_tables: vec!["batches".into()],
                dropped_tables: vec!["legacy_batches".into()],
                added_columns: vec![("sailings".into(), "min".into())],
                dropped_columns: vec![("sailings".into(), "midpoint".into())],
                type_changes: vec![(
                    "sailings".into(),
                    "weight".into(),
                    "integer".into(),
                    "double".into()
                )],
                nullability_changes: vec![("sailings".into(), "notes".into(), true)],
            }),
            r#"{"auth":null,"body":{"added_columns":[["sailings","min"]],"added_tables":["batches"],"dropped_columns":[["sailings","midpoint"]],"dropped_tables":["legacy_batches"],"nullability_changes":[["sailings","notes",true]],"type_changes":[["sailings","weight","integer","double"]]},"handler":"handle_on_migrate","headers":{},"method":"HOOK","service":"ferry-service","tenant":"acme"}"#
        );
    }

    use crate::schema_manager::migrate_exec::Report;

    fn migrated(version: u32, name: &str) -> MigrationRef {
        MigrationRef {
            version,
            name: name.into(),
            checksum: 0,
            no_transaction: false,
        }
    }

    fn verified(
        mode: HistoryMode,
        pending: Vec<MigrationRef>,
        applied: Vec<MigrationRef>,
    ) -> MigrationsReport {
        MigrationsReport {
            mode,
            run: Report {
                pending,
                applied,
                ..Report::default()
            },
            ..MigrationsReport::default()
        }
    }

    #[test]
    fn adoption_waits_only_for_migrations_the_deploy_applies() {
        let pending = || vec![migrated(2, "loan_state")];
        let settled = [labels()];
        for (report, after) in [
            (None, false),
            (Some(verified(HistoryMode::Apply, vec![], vec![])), false),
            (
                Some(verified(HistoryMode::VerifyOnly, pending(), vec![])),
                false,
            ),
            (Some(verified(HistoryMode::Apply, pending(), vec![])), true),
        ] {
            match adoption_check(report.as_ref(), &settled) {
                AdoptionCheck::AfterMigrations { settled } => {
                    assert!(after, "{report:?}");
                    assert_eq!(settled[0].name, "labels");
                }
                AdoptionCheck::Now => assert!(!after, "{report:?}"),
            }
        }
    }

    #[test]
    fn a_refusal_after_the_migrations_names_those_it_applied() {
        let kept =
            "the migrations this deploy applied stay applied: V2__loan_state, V3__loan_notes";
        let refused = || {
            PlatformError::Validation(
                "the database does not hold what the manifest adopts: table loan_service.loan_notes is missing".into(),
            )
        };
        let applied = verified(
            HistoryMode::Apply,
            vec![],
            vec![migrated(2, "loan_state"), migrated(3, "loan_notes")],
        );
        assert_eq!(
            applied_before(refused(), Some(&applied)).to_string(),
            format!("{}; {kept}", refused())
        );
        for unapplied in [None, Some(&verified(HistoryMode::Apply, vec![], vec![]))] {
            assert_eq!(
                applied_before(refused(), unapplied).to_string(),
                refused().to_string(),
                "a check after a runner applied everything reads as it did"
            );
        }
        let failures = [
            PlatformError::Unavailable("the service's role is not bound".into()),
            PlatformError::Internal("introspection".into()),
            PlatformError::SerdeJson(serde_json::from_str::<Value>("{").expect_err("not json")),
        ];
        for failure in failures {
            let noted = applied_before(failure, Some(&applied));
            assert!(
                noted.to_string().ends_with(kept),
                "every failure of the check names what stays applied: {noted}"
            );
            assert!(
                axum::response::IntoResponse::into_response(noted)
                    .status()
                    .is_server_error(),
                "a failure to check stays a server error"
            );
        }
    }

    #[test]
    fn a_deferred_adoption_is_never_stored_unchecked() {
        let report = |deferred: bool| SchemaReport {
            adoption: Some(AdoptionReport {
                deferred,
                ..AdoptionReport::default()
            }),
            ..SchemaReport::default()
        };
        assert!(matches!(report(false).adoption(), Ok(Adoption::Read(_))));
        assert!(matches!(
            SchemaReport::default().adoption(),
            Ok(Adoption::Nothing)
        ));
        assert!(matches!(
            report(true).adoption(),
            Err(PlatformError::Internal(_))
        ));
    }

    use crate::repo::deployments::{parse_snapshot, stored};
    use crate::schema_manager::adopt::AdoptedSchema;
    use crate::schema_manager::diff::SchemaChange;
    use crate::schema_manager::executor::planned_changes;
    use crate::schema_manager::introspect::Archives;
    use cufflink_types::SchemaOwnership;

    fn notes(managed: bool) -> TableDefinition {
        serde_json::from_value(json!({
            "name": "Notes", "managed": managed,
            "columns": [
                {"name": "id", "column_type": "uuid", "primary_key": true},
                {"name": "body", "column_type": "text"}
            ]
        }))
        .expect("table")
    }

    fn labels() -> TableDefinition {
        serde_json::from_value(json!({
            "name": "labels",
            "columns": [{"name": "id", "column_type": "uuid", "primary_key": true}]
        }))
        .expect("table")
    }

    fn service(
        schema: SchemaOwnership,
        tables: Vec<TableDefinition>,
        private_tables: Vec<TableDefinition>,
    ) -> ServiceManifest {
        ServiceManifest {
            name: "loan-service".into(),
            schema,
            tables,
            private_tables,
            ..Default::default()
        }
    }

    fn kept(manifest: &ServiceManifest) -> Snapshot {
        let tables = declared(manifest);
        let adopted: AdoptedSchema = serde_json::from_value(Value::Object(
            tables
                .iter()
                .filter(|table| !manifest.schema.is_managed() || !table.managed)
                .map(|table| (folded(&table.name), json!({})))
                .collect(),
        ))
        .expect("adopted");
        parse_snapshot(
            &manifest.name,
            1,
            Some(stored(&tables, &adopted).expect("stored")),
        )
        .expect("snapshot")
    }

    fn planned(manifest: &ServiceManifest, left: &Snapshot, direction: Direction) -> Vec<String> {
        let tables = tables_of(manifest, left);
        planned_changes(
            &SchemaRequest {
                service: &manifest.name,
                ownership: manifest.schema,
                tables: &tables.managed,
                adopted: &tables.adopted,
                old_tables: &tables.left,
                leaving: 1,
                allow_destructive: false,
                direction,
                adoption: AdoptionCheck::Now,
                guard: Guard::OFF,
            },
            &Archives::default(),
            None,
        )
        .expect("nothing destructive")
        .changes
        .iter()
        .map(SchemaChange::describe)
        .collect()
    }

    fn adopted_both_ways() -> [(ServiceManifest, ServiceManifest); 2] {
        [
            (SchemaOwnership::Adopted, notes(true)),
            (SchemaOwnership::Managed, notes(false)),
        ]
        .map(|(schema, table)| {
            (
                service(schema, vec![labels(), table.clone()], vec![]),
                service(schema, vec![labels()], vec![table]),
            )
        })
    }

    const BOTH_WAYS: [Direction; 2] = [Direction::Forward, Direction::Rollback];

    #[test]
    fn moving_an_adopted_table_between_the_lists_plans_no_ddl() {
        for (served, private) in adopted_both_ways() {
            assert_eq!(
                tables_of(&private, &kept(&served)).adopted.len(),
                tables_of(&served, &kept(&private)).adopted.len(),
                "a private table gets the adoption check a served one does"
            );
            for (to, from) in [(&private, &served), (&served, &private)] {
                assert!(
                    planned(to, &kept(from), Direction::Forward).is_empty(),
                    "{:?}",
                    to.schema
                );
            }
        }
    }

    #[test]
    fn a_managed_table_made_private_and_unmanaged_plans_no_ddl() {
        let searched: TableDefinition = serde_json::from_value(json!({
            "name": "Notes",
            "columns": [
                {"name": "id", "column_type": "uuid", "primary_key": true},
                {"name": "body", "column_type": "text"}
            ],
            "search": {"columns": ["body"]},
            "indexes": [{"name": "notes_by_body", "columns": ["body"]}]
        }))
        .expect("table");
        let served = service(SchemaOwnership::Managed, vec![labels(), searched], vec![]);
        let private = service(SchemaOwnership::Managed, vec![labels()], vec![notes(false)]);
        let left = kept(&served);
        assert!(left.adopted.is_empty() && left.tables[1].managed);
        assert!(planned(&private, &left, Direction::Forward).is_empty());
        let tables = tables_of(&private, &left);
        assert_eq!(tables.left.len(), 1, "only the table still managed is left");
        assert_eq!(tables.adopted[0].name, "Notes");

        let lowered = TableDefinition {
            name: "notes".into(),
            ..notes(false)
        };
        let respelled = service(SchemaOwnership::Managed, vec![labels()], vec![lowered]);
        assert!(
            planned(&respelled, &left, Direction::Forward).is_empty(),
            "the name a private table folds to is the table it adopts"
        );
        assert_eq!(
            tables_of(&respelled, &left)
                .left
                .iter()
                .map(|table| table.name.as_str())
                .collect::<Vec<_>>(),
            ["labels"]
        );
    }

    #[test]
    fn removing_a_private_table_plans_no_ddl() {
        for (_, private) in adopted_both_ways() {
            let without = service(private.schema, vec![labels()], vec![]);
            for direction in BOTH_WAYS {
                assert!(
                    planned(&without, &kept(&private), direction).is_empty(),
                    "{:?} {direction:?}",
                    private.schema
                );
            }
        }
    }

    #[test]
    fn the_snapshot_records_private_tables() {
        let names = |tables: &[TableDefinition]| -> Vec<String> {
            tables.iter().map(|table| table.name.clone()).collect()
        };
        for (served, private) in adopted_both_ways() {
            assert_eq!(names(&declared(&private)), ["labels", "Notes"]);
            let snapshot = kept(&private);
            assert_eq!(names(&snapshot.tables), ["labels", "Notes"]);
            assert!(snapshot.adopted.table("notes").is_some());
            let json = stored(&declared(&private), &snapshot.adopted).expect("stored");
            assert_eq!(
                json,
                stored(&declared(&served), &snapshot.adopted).expect("stored"),
                "one list, whichever list the manifest declares the table in"
            );
            assert_eq!(json.get("private_tables"), None);
        }
    }

    #[test]
    fn a_rollback_across_a_private_table_plans_no_ddl() {
        for (_, private) in adopted_both_ways() {
            let without = service(private.schema, vec![labels()], vec![]);
            for (target, left) in [
                (&private, &private),
                (&private, &without),
                (&without, &private),
            ] {
                assert!(
                    planned(target, &kept(left), Direction::Rollback).is_empty(),
                    "{:?}",
                    private.schema
                );
            }
        }
    }

    #[test]
    fn a_reader_without_the_key_plans_no_ddl() {
        for (_, private) in adopted_both_ways() {
            let mut wire = serde_json::to_value(&private).expect("wire");
            wire.as_object_mut()
                .expect("manifest")
                .remove("private_tables");
            let older: ServiceManifest = serde_json::from_value(wire).expect("older reader");
            assert_eq!(declared(&older).len(), 1);
            for direction in BOTH_WAYS {
                assert!(
                    planned(&older, &kept(&private), direction).is_empty(),
                    "{:?} {direction:?}",
                    private.schema
                );
            }
        }
    }

    #[test]
    fn a_plan_names_the_private_tables_and_those_no_longer_served() {
        let (served, private) = &adopted_both_ways()[0];
        assert_eq!(Unserved::of(served, None), Unserved::default());
        assert_eq!(Unserved::of(served, Some(private)), Unserved::default());
        assert_eq!(
            Unserved::of(private, None),
            Unserved {
                private_tables: vec!["Notes".into()],
                no_longer_served: vec![],
            }
        );
        assert!(Unserved::of(private, Some(private))
            .no_longer_served
            .is_empty());
        let mut lowercase = served.clone();
        lowercase.tables[1].name = "notes".into();
        let moved = Unserved::of(private, Some(&lowercase));
        assert_eq!(moved.no_longer_served, ["Notes"]);

        let report = |unserved| {
            serde_json::to_value(SchemaReport {
                unserved,
                ..SchemaReport::default()
            })
            .expect("report")
        };
        assert_eq!(
            report(Unserved::default()),
            json!({"schema_changes": []}),
            "a plan without private tables is the plan it was"
        );
        assert_eq!(
            report(moved),
            json!({
                "schema_changes": [],
                "private_tables": ["Notes"],
                "no_longer_served": ["Notes"]
            })
        );
    }
}
