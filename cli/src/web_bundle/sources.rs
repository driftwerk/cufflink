use super::record::{BuildEnv, Checks, NodeModules, Record, Toolchain};
use super::{entry_time, write, Roots, Written, REQUIRED_PACKAGE};
use crate::commands::config_cmd::{self, Selection};
use crate::project_config::{ProjectConfig, COMMIT_HASH_VARIABLE};
use cufflink_types::ServiceMode;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::SystemTime;

const PUBLIC_PREFIX: &str = "NEXT_PUBLIC_";

/// A check a web build runs first, when the app's `package.json` defines
/// the script.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, clap::ValueEnum,
)]
#[serde(rename_all = "lowercase")]
pub enum WebScript {
    Typecheck,
    Lint,
    Test,
}

impl WebScript {
    const ALL: [Self; 3] = [Self::Typecheck, Self::Lint, Self::Test];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Typecheck => "typecheck",
            Self::Lint => "lint",
            Self::Test => "test",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Typecheck => "Type checking",
            Self::Lint => "Linting",
            Self::Test => "Running tests",
        }
    }

    fn skipping(self) -> &'static str {
        match self {
            Self::Typecheck => "type checking",
            Self::Lint => "linting",
            Self::Test => "tests",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SkippedScripts([bool; 3]);

impl SkippedScripts {
    pub(crate) const NONE: Self = Self([false; 3]);

    pub fn of(scripts: impl IntoIterator<Item = WebScript>) -> Self {
        Self(scripts.into_iter().fold(Self::NONE.0, |mut skipped, script| {
            skipped[script as usize] = true;
            skipped
        }))
    }

    fn contains(self, script: WebScript) -> bool {
        self.0[script as usize]
    }

    fn any(self) -> bool {
        self.0.contains(&true)
    }
}

pub(crate) fn outside_web(skipped: SkippedScripts) -> eyre::Result<()> {
    eyre::ensure!(
        !skipped.any(),
        "--skip-script skips a web app's checks, and this is not a web app. Run it without the \
         flag"
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WebCheck {
    Run(WebScript),
    Skip(WebScript),
}

fn web_checks(defined: impl Fn(&str) -> bool, skipped: SkippedScripts) -> Vec<WebCheck> {
    WebScript::ALL
        .into_iter()
        .filter(|script| defined(script.name()))
        .map(|script| match skipped.contains(script) {
            true => WebCheck::Skip(script),
            false => WebCheck::Run(script),
        })
        .collect()
}

/// A config the platform holds for the service. A secret's value is never
/// answered, so it is never one of a build's values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PlatformConfig {
    Value { key: String, value: String },
    Secret { key: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BuildValues {
    pub environment: Option<String>,
    pub values: BTreeMap<String, String>,
}

impl BuildValues {
    pub(crate) fn build_env(&self, inherited: BTreeSet<String>) -> BuildEnv {
        BuildEnv::of(self.environment.clone(), &self.values, inherited)
    }
}

fn unvalued(
    project: &ProjectConfig,
    environment: Option<&str>,
    platform: Option<&[PlatformConfig]>,
    name: &str,
) -> String {
    let service = project.service.name.as_deref().unwrap_or("the service");
    let secret = platform
        .into_iter()
        .flatten()
        .any(|config| matches!(config, PlatformConfig::Secret { key } if key == name));
    let local = match environment {
        Some(env) => format!("[environments.{env}] in Cufflink.toml has no value for it"),
        None => "Cufflink.toml names no environment (--env or [service].default_env) to give \
                 it a value"
            .to_string(),
    };
    match (platform, secret) {
        (Some(_), true) => format!(
            "[web].build_env lists {name}, and {local}; {service}'s configs on the platform hold \
             it as a secret, whose value never reaches a build: map it from the vault in \
             [environments.{}.secrets]",
            environment.unwrap_or("<env>")
        ),
        (Some(_), false) => {
            format!("[web].build_env lists {name}, and {local}, nor do {service}'s configs on the platform")
        }
        (None, _) => format!("[web].build_env lists {name}, and {local}"),
    }
}

/// The values a web build is given: the platform's configs when they are
/// read, under `Cufflink.toml`'s for the environment, narrowed to
/// `[web].build_env`. Narrowed before the vault is opened, so a build
/// whose values name no vault secret needs no vault key.
pub(crate) fn build_values(
    project: Option<&ProjectConfig>,
    env: Option<&str>,
    platform: Option<&[PlatformConfig]>,
) -> eyre::Result<BuildValues> {
    let environment = project.and_then(|project| project.env_name(env));
    let only = project.and_then(|project| project.web.build_env.as_ref());
    let selected = |name: &str| only.is_none_or(|only| only.contains(name));
    let local = match (project, environment.as_deref()) {
        (Some(project), Some(env)) => config_cmd::resolve_local_envs(
            project,
            env,
            only.map_or(Selection::All, Selection::Only),
        )?,
        _ => HashMap::new(),
    };
    let values: BTreeMap<String, String> = platform
        .into_iter()
        .flatten()
        .filter_map(|config| match config {
            PlatformConfig::Value { key, value } => Some((key.clone(), value.clone())),
            PlatformConfig::Secret { .. } => None,
        })
        .filter(|(key, _)| selected(key))
        .chain(local)
        .collect();
    if let Some((project, name)) = project.zip(
        only.into_iter()
            .flatten()
            .find(|name| !values.contains_key(*name)),
    ) {
        eyre::bail!(unvalued(project, environment.as_deref(), platform, name));
    }
    if values.contains_key(COMMIT_HASH_VARIABLE) {
        eyre::bail!(
            "{COMMIT_HASH_VARIABLE} is one of the build's values, and the CLI sets it itself, to \
             the commit the build is of: rename it, or leave it out with [web].build_env"
        );
    }
    Ok(BuildValues {
        environment,
        values,
    })
}

fn inherited(
    shell: impl IntoIterator<Item = (OsString, OsString)>,
    values: &BTreeMap<String, String>,
) -> BTreeSet<String> {
    shell
        .into_iter()
        .filter_map(|(name, _)| name.into_string().ok())
        .filter(|name| name.starts_with(PUBLIC_PREFIX) && !values.contains_key(name))
        .collect()
}

fn inherited_warning(name: &str) -> String {
    format!(
        "warning: {name} is set in this shell and is not one of the build's values; the bundle \
         records its name, not its value, and no deploy compares it"
    )
}

fn built_command(
    program: &str,
    dir: &Path,
    values: &BTreeMap<String, String>,
    commit: Option<&str>,
) -> Command {
    let mut command = Command::new(program);
    command.args(["run", "build"]).current_dir(dir).envs(values);
    match commit {
        Some(commit) => command.env(COMMIT_HASH_VARIABLE, commit),
        None => command.env_remove(COMMIT_HASH_VARIABLE),
    };
    command
}

/// A web app's sources: its directory, the service it is and its
/// `package.json`.
pub(crate) struct App {
    dir: PathBuf,
    service: String,
    package: serde_json::Value,
}

impl App {
    pub(crate) fn read(project: Option<&ProjectConfig>, dir: PathBuf) -> eyre::Result<Self> {
        let service = project
            .and_then(|project| project.service.name.clone())
            .ok_or_else(|| eyre::eyre!("Web mode requires [service].name in Cufflink.toml"))?;
        let package = std::fs::read_to_string(dir.join("package.json"))
            .map_err(|_| eyre::eyre!("package.json not found in {}", dir.display()))?;
        let package = serde_json::from_str(&package)
            .map_err(|e| eyre::eyre!("Failed to parse package.json: {e}"))?;
        Ok(Self {
            dir,
            service,
            package,
        })
    }

    pub(crate) fn service(&self) -> &str {
        &self.service
    }

    pub(crate) fn manifest(&self) -> serde_json::Value {
        serde_json::json!({
            "name": self.service,
            "mode": "web",
            "version": self.package["version"].as_str().unwrap_or("0.1.0"),
            "tables": [],
        })
    }

    fn package_name(&self) -> eyre::Result<&str> {
        self.package["name"]
            .as_str()
            .ok_or_else(|| eyre::eyre!("package.json missing 'name' field"))
    }

    fn defines(&self, script: &str) -> bool {
        self.package["scripts"]
            .as_object()
            .is_some_and(|scripts| scripts.contains_key(script))
    }

    fn checked(&self, program: &str, skipped: SkippedScripts) -> eyre::Result<Checks> {
        web_checks(|script| self.defines(script), skipped)
            .into_iter()
            .try_fold(Checks::default(), |mut checks, check| {
                match check {
                    WebCheck::Run(script) => {
                        println!("{}...", script.label());
                        let output = Command::new(program)
                            .args(["run", script.name()])
                            .current_dir(&self.dir)
                            .output()?;
                        if !output.status.success() {
                            eyre::bail!("{} failed:\n{}", script.label(), output_of(&output));
                        }
                        println!("  {} passed", script.label());
                        checks.ran.push(script);
                    }
                    WebCheck::Skip(script) => {
                        println!(
                            "Skipping {} (--skip-script {})",
                            script.skipping(),
                            script.name()
                        );
                        checks.skipped.push(script);
                    }
                }
                Ok(checks)
            })
    }
}

/// Why a web app is packed: into a bundle file, which is built only from a
/// pruned `node_modules`, or for the release a deploy from source makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    Bundle,
    Release,
}

impl Purpose {
    fn refused(self, path: &Path, why: impl std::fmt::Display) -> eyre::Report {
        match self {
            Self::Bundle => eyre::eyre!("Cannot build the bundle {}: {why}", path.display()),
            Self::Release => eyre::eyre!("Cannot pack the bundle: {why}"),
        }
    }
}

pub(crate) struct Sources<'a> {
    pub app: &'a App,
    pub project: Option<&'a ProjectConfig>,
    pub env: Option<&'a str>,
    pub commit: Option<&'a str>,
    pub skipped: SkippedScripts,
    pub platform: Option<&'a [PlatformConfig]>,
    pub purpose: Purpose,
}

/// Runs the checks, builds the app with its build-time values and writes
/// its bundle to `path`.
pub(crate) fn of_sources(sources: &Sources<'_>, path: &Path) -> eyre::Result<(Record, Written)> {
    let Sources {
        app,
        project,
        env,
        commit,
        skipped,
        platform,
        purpose,
    } = *sources;
    let mtime = entry_time(SystemTime::now())?;
    let values = build_values(project, env, platform)?;
    let inherited = inherited(std::env::vars_os(), &values.values);
    inherited
        .iter()
        .for_each(|name| eprintln!("{}", inherited_warning(name)));
    let program = package_manager(&app.dir);
    let checks = app.checked(&program, skipped)?;
    in_its_workspace(&app.dir)?;

    println!("Building Next.js app...");
    let output = built_command(&program, &app.dir, &values.values, commit).output()?;
    if !output.status.success() {
        eyre::bail!("Build failed:\n{}", output_of(&output));
    }
    println!("  Build complete");

    let resolved = resolved_node_modules(app, purpose).map_err(|why| purpose.refused(path, why))?;
    let record = Record {
        service: app.service.clone(),
        mode: ServiceMode::Web,
        manifest: app.manifest(),
        commit_hash: commit.map(str::to_owned),
        cli_version: env!("CARGO_PKG_VERSION").to_string(),
        mtime,
        node_modules: resolved.kind(),
        build_env: values.build_env(inherited),
        checks,
        toolchain: toolchain(&app.dir, program, &resolved.path()),
    };
    let written = write(&Roots::of_app(&app.dir, resolved.path()), &record, path)
        .map_err(|why| purpose.refused(path, why))?;
    Ok((record, written))
}

fn toolchain(dir: &Path, package_manager: String, node_modules: &Path) -> Toolchain {
    let node = Command::new("node")
        .arg("--version")
        .current_dir(dir)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|version| version.trim().to_string())
        .filter(|version| !version.is_empty());
    let next = std::fs::read(node_modules.join(REQUIRED_PACKAGE).join("package.json"))
        .ok()
        .and_then(|json| serde_json::from_slice::<serde_json::Value>(&json).ok())
        .and_then(|package| package["version"].as_str().map(str::to_owned));
    Toolchain {
        package_manager,
        node,
        next,
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
    }
}

fn in_its_workspace(dir: &Path) -> eyre::Result<()> {
    use crate::pnpm::{check_workspace_membership, WorkspaceCheck};

    if let WorkspaceCheck::NotIncluded {
        workspace_file,
        suggested_glob,
        ..
    } = check_workspace_membership(dir)
    {
        eyre::bail!(
            "This package is inside a pnpm workspace but is not listed in {}\n\n\
             pnpm install will not have installed dependencies for this package,\n\
             so the build will fail.\n\n\
             Add \"{}\" to the packages list in {} and run pnpm install",
            workspace_file.display(),
            suggested_glob,
            workspace_file.display(),
        );
    }
    Ok(())
}

fn package_manager(dir: &Path) -> String {
    dir.ancestors()
        .find_map(|dir| {
            [
                ("pnpm-lock.yaml", "pnpm"),
                ("yarn.lock", "yarn"),
                ("bun.lockb", "bun"),
                ("bun.lock", "bun"),
                ("package-lock.json", "npm"),
            ]
            .into_iter()
            .find(|(lock, _)| dir.join(lock).exists())
            .map(|(_, manager)| manager)
        })
        .unwrap_or("npm")
        .to_string()
}

fn output_of(output: &Output) -> String {
    [&output.stdout, &output.stderr]
        .into_iter()
        .map(|bytes| String::from_utf8_lossy(bytes).trim().to_owned())
        .filter(|stream| !stream.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

enum Resolved {
    Pruned(tempfile::TempDir),
    Nearest(PathBuf),
}

impl Resolved {
    fn path(&self) -> PathBuf {
        match self {
            Self::Pruned(deployed) => deployed.path().join("node_modules"),
            Self::Nearest(path) => path.clone(),
        }
    }

    fn kind(&self) -> NodeModules {
        match self {
            Self::Pruned(_) => NodeModules::Pruned,
            Self::Nearest(_) => NodeModules::Nearest,
        }
    }
}

fn resolved_node_modules(app: &App, purpose: Purpose) -> eyre::Result<Resolved> {
    let Some(root) = pnpm_workspace_root(&app.dir) else {
        return nearest_node_modules(&app.dir).map(Resolved::Nearest);
    };
    println!("  Detected pnpm monorepo, creating pruned node_modules...");
    let name = app.package_name()?;
    match (pruned_node_modules(root, name), purpose) {
        (Ok(deployed), _) => Ok(Resolved::Pruned(deployed)),
        (Err(why), Purpose::Bundle) => eyre::bail!(
            "`pnpm --filter {name} deploy --prod` failed, and a bundle is built only from a \
             pruned node_modules (the nearest one carries development dependencies and links \
             into this workspace): {why}"
        ),
        (Err(why), Purpose::Release) => {
            eprintln!(
                "  `pnpm --filter {name} deploy --prod` failed: {why}\n  \
                 Falling back to nearest node_modules..."
            );
            nearest_node_modules(&app.dir).map(Resolved::Nearest)
        }
    }
}

fn pruned_node_modules(root: &Path, name: &str) -> eyre::Result<tempfile::TempDir> {
    let deployed = tempfile::tempdir()?;
    let output = Command::new("pnpm")
        .args(["--filter", name, "deploy", "--prod"])
        .arg(deployed.path())
        .current_dir(root)
        .output()?;
    if !output.status.success() {
        eyre::bail!("{}", output_of(&output));
    }
    if !deployed
        .path()
        .join("node_modules")
        .join(REQUIRED_PACKAGE)
        .exists()
    {
        eyre::bail!("it produced no `{REQUIRED_PACKAGE}` package");
    }
    println!("  Pruned node_modules ready");
    Ok(deployed)
}

fn pnpm_workspace_root(dir: &Path) -> Option<&Path> {
    dir.ancestors()
        .find(|dir| dir.join("pnpm-lock.yaml").exists())
}

fn nearest_node_modules(start: &Path) -> eyre::Result<PathBuf> {
    start
        .ancestors()
        .map(|dir| dir.join("node_modules"))
        .find(|candidate| candidate.join(REQUIRED_PACKAGE).exists())
        .ok_or_else(|| {
            eyre::eyre!(
                "No node_modules containing `{REQUIRED_PACKAGE}` found in any ancestor of {}.\n\
                 Run a dependency install (e.g. `pnpm install`) before deploying.",
                start.display()
            )
        })
}
