use super::record::{BuildEnv, Checks, NodeModules, Record, Toolchain};
use super::{pack, Roots, Written, REQUIRED_PACKAGE};
use crate::bundle::write_whole;
use crate::commands::config_cmd::{self, Selection};
use crate::project_config::{ProjectConfig, COMMIT_HASH_VARIABLE};
use cufflink_types::ServiceMode;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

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
        Self(
            scripts
                .into_iter()
                .fold(Self::NONE.0, |mut skipped, script| {
                    skipped[script as usize] = true;
                    skipped
                }),
        )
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
    program: String,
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
        let program = package_manager(&dir);
        Ok(Self {
            dir,
            service,
            package,
            program,
        })
    }

    #[cfg(test)]
    pub(crate) fn run_by(self, program: &Path) -> Self {
        Self {
            program: program.display().to_string(),
            ..self
        }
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

    /// Refuses a bundle path under what the archive packs from the app's
    /// own directory, before anything is checked or built.
    pub(crate) fn packs_none_of(&self, path: &Path) -> eyre::Result<()> {
        Roots::of_app(&self.dir, self.dir.join("node_modules")).outside(path)
    }

    fn defines(&self, script: &str) -> bool {
        self.package["scripts"]
            .as_object()
            .is_some_and(|scripts| scripts.contains_key(script))
    }

    /// Runs the app's checks, or says which are skipped. Nothing here
    /// asks the platform anything.
    pub(crate) fn checked(&self, skipped: SkippedScripts) -> eyre::Result<Checks> {
        web_checks(|script| self.defines(script), skipped)
            .into_iter()
            .try_fold(Checks::default(), |mut checks, check| {
                match check {
                    WebCheck::Run(script) => {
                        println!("{}...", script.label());
                        let output = Command::new(&self.program)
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
    pub(crate) fn refused(self, path: &Path, why: impl std::fmt::Display) -> eyre::Report {
        match self {
            Self::Bundle => eyre::eyre!("Cannot build the bundle {}: {why}", path.display()),
            Self::Release => eyre::eyre!("Cannot pack the bundle: {why}"),
        }
    }
}

pub(crate) struct Sources<'a> {
    pub app: &'a App,
    pub commit: Option<&'a str>,
    pub values: BuildValues,
    pub checks: Checks,
    pub purpose: Purpose,
    pub mtime: u64,
}

/// Builds the app, whose checks have run, with its build-time values and
/// writes its bundle to `path`.
pub(crate) fn of_sources(sources: Sources<'_>, path: &Path) -> eyre::Result<(Record, Written)> {
    let Sources {
        app,
        commit,
        values,
        checks,
        purpose,
        mtime,
    } = sources;
    let inherited = inherited(std::env::vars_os(), &values.values);
    inherited
        .iter()
        .for_each(|name| eprintln!("{}", inherited_warning(name)));
    in_its_workspace(&app.dir)?;

    println!("Building Next.js app...");
    let output = built_command(&app.program, &app.dir, &values.values, commit).output()?;
    if !output.status.success() {
        eyre::bail!("Build failed:\n{}", output_of(&output));
    }
    println!("  Build complete");

    let resolved = resolved_node_modules(app, purpose, || Command::new("pnpm"))
        .map_err(|why| purpose.refused(path, why))?;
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
        toolchain: toolchain(&app.dir, app.program.clone(), &resolved.path()),
    };
    let roots = Roots::of_app(&app.dir, resolved.path());
    let written = roots
        .outside(path)
        .and_then(|()| roots.recording(&record))
        .and_then(|roots| write_whole(path, |file| pack(&roots, mtime, file)))
        .map_err(|why| purpose.refused(path, why))?;
    written
        .left_out
        .iter()
        .for_each(|left_out| eprintln!("  warning: {left_out}"));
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

fn resolved_node_modules(
    app: &App,
    purpose: Purpose,
    pnpm: impl FnOnce() -> Command,
) -> eyre::Result<Resolved> {
    let Some(root) = pnpm_workspace_root(&app.dir) else {
        return nearest_node_modules(&app.dir).map(Resolved::Nearest);
    };
    println!("  Detected pnpm monorepo, creating pruned node_modules...");
    let name = app.package_name()?;
    match (pruned_node_modules(pnpm, root, name), purpose) {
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

fn pruned_node_modules(
    pnpm: impl FnOnce() -> Command,
    root: &Path,
    name: &str,
) -> eyre::Result<tempfile::TempDir> {
    let deployed = tempfile::tempdir()?;
    let output = pnpm()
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;

    const SITE: &str = "[service]\nname = \"site\"\nmode = \"web\"\n\n\
        [environments.staging]\napi_url = \"https://api.example.com\"\ntenant = \"acme\"\n\n\
        [environments.staging.config]\nNEXT_PUBLIC_API_URL = \"https://api.example.com\"\n\
        NEXT_PUBLIC_SITE_NAME = \"Site\"\nMAIL_FROM = \"site@example.com\"\n\n\
        [environments.staging.secrets]\nNEXT_PUBLIC_MAPS_KEY = \"maps:key\"\n";

    fn project(web: &str) -> (tempfile::TempDir, ProjectConfig) {
        let dir = tempfile::tempdir().expect("dir");
        let project =
            ProjectConfig::parsed(&format!("{SITE}{web}"), dir.path()).expect("a project");
        (dir, project)
    }

    fn named(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        super::super::testing::values(pairs)
    }

    #[test]
    fn build_values_narrow_before_opening_the_vault() {
        let (_dir, narrowed) =
            project("\n[web]\nbuild_env = [\"NEXT_PUBLIC_API_URL\", \"NEXT_PUBLIC_SITE_NAME\"]\n");
        assert_eq!(
            build_values(Some(&narrowed), Some("staging"), None).expect("no vault opened"),
            BuildValues {
                environment: Some("staging".into()),
                values: named(&[
                    ("NEXT_PUBLIC_API_URL", "https://api.example.com"),
                    ("NEXT_PUBLIC_SITE_NAME", "Site"),
                ]),
            }
        );
        let (_dir, empty) = project("\n[web]\nbuild_env = []\n");
        assert_eq!(
            build_values(Some(&empty), Some("staging"), None)
                .expect("nothing")
                .values,
            BTreeMap::new()
        );
        let (_dir, every) = project("");
        assert!(
            build_values(Some(&every), Some("staging"), None)
                .expect_err("every value, the vault's included")
                .to_string()
                .starts_with("Secrets vault not found"),
            "without [web].build_env a build is given every value, as before"
        );
        assert_eq!(
            build_values(None, Some("staging"), None).expect("no project"),
            BuildValues {
                environment: None,
                values: BTreeMap::new()
            }
        );
    }

    #[test]
    fn platform_secrets_never_reach_a_build() {
        let platform = [
            PlatformConfig::Value {
                key: "NEXT_PUBLIC_API_URL".into(),
                value: "https://old.example.com".into(),
            },
            PlatformConfig::Value {
                key: "NEXT_PUBLIC_REGION".into(),
                value: "eu".into(),
            },
            PlatformConfig::Secret {
                key: "NEXT_PUBLIC_TOKEN".into(),
            },
        ];
        let (_dir, narrowed) =
            project("\n[web]\nbuild_env = [\"NEXT_PUBLIC_API_URL\", \"NEXT_PUBLIC_REGION\"]\n");
        assert_eq!(
            build_values(Some(&narrowed), Some("staging"), Some(&platform))
                .expect("values")
                .values,
            named(&[
                ("NEXT_PUBLIC_API_URL", "https://api.example.com"),
                ("NEXT_PUBLIC_REGION", "eu"),
            ]),
            "the platform's values under Cufflink.toml's"
        );
        let (_dir, secret) = project("\n[web]\nbuild_env = [\"NEXT_PUBLIC_TOKEN\"]\n");
        assert_eq!(
            build_values(Some(&secret), Some("staging"), Some(&platform))
                .expect_err("a secret")
                .to_string(),
            "[web].build_env lists NEXT_PUBLIC_TOKEN, and [environments.staging] in Cufflink.toml \
             has no value for it; site's configs on the platform hold it as a secret, whose value \
             never reaches a build: map it from the vault in [environments.staging.secrets]"
        );
    }

    #[test]
    fn a_build_env_name_with_no_value_is_refused_before_anything_is_built() {
        let (_dir, project) = project("\n[web]\nbuild_env = [\"NEXT_PUBLIC_FLAGS\"]\n");
        assert_eq!(
            build_values(Some(&project), Some("staging"), None)
                .expect_err("no value")
                .to_string(),
            "[web].build_env lists NEXT_PUBLIC_FLAGS, and [environments.staging] in Cufflink.toml \
             has no value for it"
        );
        assert_eq!(
            build_values(Some(&project), Some("staging"), Some(&[]))
                .expect_err("no value")
                .to_string(),
            "[web].build_env lists NEXT_PUBLIC_FLAGS, and [environments.staging] in Cufflink.toml \
             has no value for it, nor do site's configs on the platform"
        );
        assert_eq!(
            build_values(Some(&project), None, None)
                .expect_err("no environment")
                .to_string(),
            "[web].build_env lists NEXT_PUBLIC_FLAGS, and Cufflink.toml names no environment \
             (--env or [service].default_env) to give it a value"
        );
        let committed = [PlatformConfig::Value {
            key: COMMIT_HASH_VARIABLE.into(),
            value: "x".into(),
        }];
        let dir = tempfile::tempdir().expect("dir");
        let unnarrowed = ProjectConfig::parsed(
            &SITE.replace(
                "[environments.staging.secrets]\nNEXT_PUBLIC_MAPS_KEY = \"maps:key\"\n",
                "",
            ),
            dir.path(),
        )
        .expect("a project without vault secrets");
        assert!(
            build_values(Some(&unnarrowed), Some("staging"), Some(&committed))
                .expect_err("set by the CLI")
                .to_string()
                .starts_with("CUFFLINK_COMMIT_HASH is one of the build's values")
        );
    }

    #[test]
    fn inherited_public_names_are_warned_and_recorded_and_declared_ones_override_the_shell() {
        let shell = [
            ("NEXT_PUBLIC_DEBUG", "1"),
            ("NEXT_PUBLIC_API_URL", "https://shell.example.com"),
            ("PATH", "/bin"),
        ]
        .map(|(name, value)| (OsString::from(name), OsString::from(value)));
        let values = named(&[("NEXT_PUBLIC_API_URL", "https://api.example.com")]);
        let inherited = inherited(shell, &values);
        assert_eq!(inherited, BTreeSet::from(["NEXT_PUBLIC_DEBUG".to_string()]));
        assert_eq!(
            inherited_warning("NEXT_PUBLIC_DEBUG"),
            "warning: NEXT_PUBLIC_DEBUG is set in this shell and is not one of the build's \
             values; the bundle records its name, not its value, and no deploy compares it"
        );
        let command = built_command("pnpm", Path::new("/app"), &values, Some("4f2a9c1"));
        let set: Vec<_> = command.get_envs().collect();
        assert!(set.contains(&(
            std::ffi::OsStr::new("NEXT_PUBLIC_API_URL"),
            Some(std::ffi::OsStr::new("https://api.example.com"))
        )));
    }

    #[test]
    fn the_build_is_given_the_bundles_commit_and_none_when_the_bundle_names_no_commit() {
        let commit = |commit| {
            built_command("pnpm", Path::new("/app"), &BTreeMap::new(), commit)
                .get_envs()
                .find(|(name, _)| *name == COMMIT_HASH_VARIABLE)
                .map(|(_, value)| value.map(|value| value.to_os_string()))
        };
        assert_eq!(commit(Some("4f2a9c1")), Some(Some("4f2a9c1".into())));
        assert_eq!(
            commit(None),
            Some(None),
            "removed, not inherited from the shell"
        );
    }

    #[test]
    fn a_web_build_runs_every_defined_check_unless_it_is_skipped() {
        use WebCheck::{Run, Skip};
        use WebScript::{Lint, Test, Typecheck};
        let every = |_: &str| true;

        assert_eq!(
            web_checks(every, SkippedScripts::default()),
            [Run(Typecheck), Run(Lint), Run(Test)]
        );
        assert_eq!(
            web_checks(every, SkippedScripts::of([Test])),
            [Run(Typecheck), Run(Lint), Skip(Test)]
        );
        assert_eq!(
            web_checks(every, SkippedScripts::of([Test, Typecheck, Test])),
            [Skip(Typecheck), Run(Lint), Skip(Test)]
        );
        assert_eq!(
            web_checks(|script| script == "lint", SkippedScripts::of([Test])),
            [Run(Lint)]
        );
        assert_eq!(web_checks(|_| false, SkippedScripts::default()), []);
    }

    #[test]
    fn only_the_web_checks_can_be_skipped() {
        use clap::ValueEnum;
        assert_eq!(
            WebScript::value_variants()
                .iter()
                .filter_map(|script| script.to_possible_value())
                .map(|value| value.get_name().to_string())
                .collect::<Vec<_>>(),
            WebScript::ALL.map(WebScript::name)
        );
        assert!(WebScript::from_str("build", false).is_err());
        assert_eq!(WebScript::from_str("test", false), Ok(WebScript::Test));
    }

    #[test]
    fn skip_script_is_refused_outside_a_web_app() {
        assert_eq!(
            outside_web(SkippedScripts::of([WebScript::Lint]))
                .expect_err("refused")
                .to_string(),
            "--skip-script skips a web app's checks, and this is not a web app. Run it without \
             the flag"
        );
        assert!(outside_web(SkippedScripts::NONE).is_ok());
    }

    fn install_package(node_modules: &Path, name: &str) {
        std::fs::create_dir_all(node_modules.join(name)).expect("package");
    }

    #[test]
    fn the_nearest_node_modules_is_the_first_holding_next() {
        let root = tempfile::tempdir().expect("dir");
        let root_modules = root.path().join("node_modules");
        install_package(&root_modules, REQUIRED_PACKAGE);
        let app = root.path().join("apps").join("site");
        install_package(&app.join("node_modules"), "@scope-only");
        assert_eq!(nearest_node_modules(&app).expect("hoisted"), root_modules);

        install_package(&app.join("node_modules"), REQUIRED_PACKAGE);
        assert_eq!(
            nearest_node_modules(&app).expect("its own"),
            app.join("node_modules")
        );

        let bare = tempfile::tempdir().expect("dir");
        install_package(&bare.path().join("node_modules"), "other");
        assert!(nearest_node_modules(bare.path())
            .expect_err("no next")
            .to_string()
            .contains(REQUIRED_PACKAGE));
    }

    fn workspace_app() -> (tempfile::TempDir, App) {
        let workspace = tempfile::tempdir().expect("dir");
        std::fs::write(workspace.path().join("pnpm-lock.yaml"), "").expect("lock");
        install_package(&workspace.path().join("node_modules"), REQUIRED_PACKAGE);
        let dir = super::super::testing::app(&workspace.path().join("apps"));
        std::fs::remove_dir_all(dir.join("node_modules")).expect("removed");
        let (_project_dir, project) = project("");
        let app = App::read(Some(&project), dir).expect("an app");
        (workspace, app)
    }

    fn fake_pnpm(dir: &Path, script: &str) -> impl FnOnce() -> Command {
        let path = dir.join("pnpm.sh");
        std::fs::write(&path, script).expect("script");
        move || {
            let mut sh = Command::new("sh");
            sh.arg(path);
            sh
        }
    }

    const PRUNING_PNPM: &str = r#"[ "$1 $2 $3 $4" = "--filter site deploy --prod" ] || exit 3
mkdir -p "$5/node_modules/next" && echo pruned > "$5/node_modules/next/package.json"
"#;

    #[test]
    fn a_pruned_node_modules_lives_until_the_app_is_packed_and_goes_with_it() {
        let (workspace, app) = workspace_app();
        let resolved = resolved_node_modules(
            &app,
            Purpose::Bundle,
            fake_pnpm(workspace.path(), PRUNING_PNPM),
        )
        .expect("pruned");
        let pruned = resolved.path();
        assert_eq!(resolved.kind(), NodeModules::Pruned);

        let mut archive = Vec::new();
        super::super::pack(&Roots::of_app(&app.dir, resolved.path()), 1, &mut archive)
            .expect("packed");
        let content = tar::Archive::new(flate2::read::GzDecoder::new(archive.as_slice()))
            .entries()
            .expect("entries")
            .map(|entry| entry.expect("entry"))
            .find(|entry| {
                entry.path().expect("path").as_ref() == Path::new("node_modules/next/package.json")
            })
            .map(|mut entry| {
                let mut content = String::new();
                std::io::Read::read_to_string(&mut entry, &mut content).expect("content");
                content
            });
        assert_eq!(
            content.as_deref(),
            Some("pruned\n"),
            "the pruned node_modules, not the workspace's"
        );

        assert!(pruned.exists());
        drop(resolved);
        assert!(!pruned.exists(), "the pruned copy goes with its owner");
    }

    #[test]
    fn a_failed_pnpm_deploy_refuses_a_bundle_and_falls_back_for_a_release() {
        let (workspace, app) = workspace_app();
        let refused = resolved_node_modules(
            &app,
            Purpose::Bundle,
            fake_pnpm(workspace.path(), "echo broken >&2; exit 1\n"),
        )
        .err()
        .expect("refused")
        .to_string();
        assert!(
            refused.starts_with(
                "`pnpm --filter site deploy --prod` failed, and a bundle is built only from a \
                 pruned node_modules"
            ) && refused.ends_with(": broken"),
            "{refused}"
        );

        let resolved = resolved_node_modules(
            &app,
            Purpose::Release,
            fake_pnpm(workspace.path(), "exit 1\n"),
        )
        .expect("the nearest");
        assert_eq!(resolved.kind(), NodeModules::Nearest);
        assert_eq!(resolved.path(), workspace.path().join("node_modules"));
    }

    #[test]
    fn outside_a_pnpm_workspace_the_nearest_node_modules_is_used_without_pnpm() {
        let (workspace, app) = workspace_app();
        std::fs::remove_file(workspace.path().join("pnpm-lock.yaml")).expect("removed");
        let resolved = resolved_node_modules(&app, Purpose::Bundle, || {
            panic!("pnpm is not run outside a workspace")
        })
        .expect("the nearest");
        assert_eq!(resolved.kind(), NodeModules::Nearest);
        assert_eq!(resolved.path(), workspace.path().join("node_modules"));
    }

    #[test]
    fn the_package_manager_is_named_by_the_nearest_lock_file() {
        let root = tempfile::tempdir().expect("dir");
        let app = root.path().join("apps").join("site");
        std::fs::create_dir_all(&app).expect("dir");
        assert_eq!(package_manager(&app), "npm");
        std::fs::write(root.path().join("pnpm-lock.yaml"), "").expect("lock");
        assert_eq!(package_manager(&app), "pnpm");
        assert_eq!(pnpm_workspace_root(&app), Some(root.path()));
        std::fs::write(app.join("yarn.lock"), "").expect("lock");
        assert_eq!(package_manager(&app), "yarn");
    }

    #[test]
    fn a_commands_output_is_its_trimmed_streams_that_hold_anything() {
        let output = |stdout: &str, stderr: &str| Output {
            status: ExitStatus::from_raw(0),
            stdout: stdout.as_bytes().to_vec(),
            stderr: stderr.as_bytes().to_vec(),
        };
        assert_eq!(
            output_of(&output("  out line  \n", "err line")),
            "out line\nerr line"
        );
        assert_eq!(output_of(&output("", "only stderr\n")), "only stderr");
    }
}
