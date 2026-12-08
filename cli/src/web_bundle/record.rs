use super::sources::WebScript;
use cufflink_types::ServiceMode;
use flate2::bufread::GzDecoder;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read};

const FORMAT: u32 = 1;

pub(crate) const RECORD: &str = ".cufflink/bundle.json";

pub(crate) const RECORD_LIMIT: u64 = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Record {
    pub service: String,
    pub mode: ServiceMode,
    pub manifest: serde_json::Value,
    pub commit_hash: Option<String>,
    pub cli_version: String,
    pub mtime: u64,
    pub node_modules: NodeModules,
    pub build_env: BuildEnv,
    pub checks: Checks,
    pub toolchain: Toolchain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum NodeModules {
    Pruned,
    Nearest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BuildEnv {
    pub environment: Option<String>,
    pub names: BTreeSet<String>,
    pub digest: String,
    pub inherited: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Mismatch {
    pub only_target: Vec<String>,
    pub only_bundle: Vec<String>,
    pub both: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Checks {
    pub ran: Vec<WebScript>,
    pub skipped: Vec<WebScript>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Toolchain {
    pub package_manager: String,
    pub node: Option<String>,
    pub next: Option<String>,
    pub os: String,
    pub arch: String,
}

#[derive(Serialize)]
struct Numbered<'a> {
    web_bundle: u32,
    #[serde(flatten)]
    record: &'a Record,
}

#[derive(Deserialize)]
struct Number {
    web_bundle: u32,
}

fn listed(names: &[impl AsRef<str>]) -> String {
    names
        .iter()
        .map(AsRef::as_ref)
        .collect::<Vec<_>>()
        .join(", ")
}

impl BuildEnv {
    pub(crate) fn of(
        environment: Option<String>,
        values: &BTreeMap<String, String>,
        inherited: BTreeSet<String>,
    ) -> Self {
        let framed = values
            .iter()
            .flat_map(|(name, value)| [name.as_bytes(), value.as_bytes()])
            .flat_map(|part| [&(part.len() as u64).to_be_bytes()[..], part].concat())
            .collect::<Vec<u8>>();
        Self {
            environment,
            names: values.keys().cloned().collect(),
            digest: crate::digest::sha256_hex(&framed),
            inherited,
        }
    }

    pub(crate) fn mismatch(&self, target: &Self) -> Option<Mismatch> {
        (self.digest != target.digest).then(|| Mismatch {
            only_target: target.names.difference(&self.names).cloned().collect(),
            only_bundle: self.names.difference(&target.names).cloned().collect(),
            both: self.names.intersection(&target.names).cloned().collect(),
        })
    }

    pub(crate) fn line(&self) -> String {
        let environment = self.environment.as_deref().unwrap_or("no environment");
        let short = &self.digest[..12.min(self.digest.len())];
        match self.names.is_empty() {
            true => format!("{environment} (no values; digest {short})"),
            false => format!(
                "{environment} ({}; digest {short})",
                listed(&self.names.iter().collect::<Vec<_>>())
            ),
        }
    }
}

impl Mismatch {
    pub(crate) fn refusal(&self, target: Option<&str>) -> String {
        let (target, rebuilt) = match target {
            Some(env) => (env.to_string(), format!(" --env {env}")),
            None => ("this deploy".to_string(), String::new()),
        };
        let one_by_one = |names: &[String], says: &dyn Fn(&str) -> String| {
            names
                .iter()
                .map(|name| format!("  {}", says(name)))
                .collect::<Vec<_>>()
        };
        let named = one_by_one(&self.only_target, &|name| {
            format!("{name} is set for {target} and was not when the bundle was built")
        })
        .into_iter()
        .chain(one_by_one(&self.only_bundle, &|name| {
            format!("{name} was set when the bundle was built and is not for {target}")
        }));
        let differs = (self.only_target.is_empty() && self.only_bundle.is_empty()).then(|| {
            match self.both.as_slice() {
                [one] => format!("  {one} is set for both, and its value differs"),
                names => format!(
                    "  {} are set for both, and at least one of their values differs",
                    listed(names)
                ),
            }
        });
        std::iter::once(format!(
            "it was built with other build-time values than {target} would build it with:"
        ))
        .chain(named)
        .chain(differs)
        .chain(std::iter::once(format!(
            "Build it for {target} (`cufflink build --bundle …{rebuilt}`), or give {target} the \
             values it was built with; values only the running app needs belong out of \
             [web].build_env"
        )))
        .collect::<Vec<_>>()
        .join("\n")
    }
}

impl Checks {
    pub(crate) fn line(&self) -> String {
        let names = |scripts: &[WebScript]| listed(&scripts.iter().map(|s| s.name()).collect::<Vec<_>>());
        let ran = (!self.ran.is_empty()).then(|| format!("{} passed", names(&self.ran)));
        let skipped = (!self.skipped.is_empty()).then(|| {
            let flags = self
                .skipped
                .iter()
                .map(|script| format!("--skip-script {}", script.name()))
                .collect::<Vec<_>>();
            format!("{} skipped ({})", names(&self.skipped), listed(&flags))
        });
        match [ran, skipped].into_iter().flatten().collect::<Vec<_>>() {
            said if said.is_empty() => "none defined".to_string(),
            said => said.join("; "),
        }
    }
}

impl Record {
    pub(crate) fn encoded(&self) -> eyre::Result<Vec<u8>> {
        let json = serde_json::to_vec(&Numbered {
            web_bundle: FORMAT,
            record: self,
        })?;
        if json.len() as u64 > RECORD_LIMIT {
            eyre::bail!(
                "its record is {} bytes, larger than the {} a reader takes",
                json.len(),
                RECORD_LIMIT
            );
        }
        Ok(json)
    }

    fn decoded(json: &[u8]) -> eyre::Result<Self> {
        let Number { web_bundle } = serde_json::from_slice(json)
            .map_err(|e| eyre::eyre!("its record is not a web bundle's ({e})"))?;
        if web_bundle != FORMAT {
            eyre::bail!(
                "it is web bundle format {web_bundle}, and this CLI (v{}) reads format \
                 {FORMAT}: deploy it with the CLI that built it, or build it again with this one",
                env!("CARGO_PKG_VERSION")
            );
        }
        let record: Self = serde_json::from_slice(json)
            .map_err(|e| eyre::eyre!("it is not a format {FORMAT} web bundle ({e})"))?;
        record.consistent().map(|()| record)
    }

    fn consistent(&self) -> eyre::Result<()> {
        let manifest = (
            self.manifest["name"].as_str().unwrap_or("nothing"),
            self.manifest["mode"].as_str().unwrap_or("none"),
        );
        if self.mode != ServiceMode::Web {
            eyre::bail!(
                "its record is of mode {}, and a web bundle carries a web app",
                self.mode.as_str()
            );
        }
        if manifest != (self.service.as_str(), self.mode.as_str()) {
            eyre::bail!(
                "it says it is {} (mode: {}), and its manifest is of {} (mode: {})",
                self.service,
                self.mode.as_str(),
                manifest.0,
                manifest.1
            );
        }
        Ok(())
    }

    pub(crate) fn of_archive(archive: &[u8]) -> eyre::Result<Self> {
        let mut gzip = GzDecoder::new(archive);
        let record = {
            let mut tar = tar::Archive::new(&mut gzip);
            let mut entries = tar.entries().map_err(unwhole)?;
            let first = entries
                .next()
                .ok_or_else(|| eyre::eyre!("it holds no entry"))?
                .map_err(unwhole)?;
            let record = recorded(first)?;
            entries
                .try_for_each(|entry| entry.and_then(|mut entry| drained(&mut entry)))
                .map_err(unwhole)?;
            record
        };
        drained(&mut gzip).map_err(unwhole)?;
        if !gzip.into_inner().is_empty() {
            eyre::bail!("it has bytes after its end");
        }
        Ok(record)
    }
}

pub(crate) fn is_archive(file: &[u8]) -> bool {
    let mut head = Vec::with_capacity(512);
    GzDecoder::new(file)
        .take(512)
        .read_to_end(&mut head)
        .is_ok_and(|_| head.get(257..262) == Some(b"ustar"))
}

fn unwhole(error: io::Error) -> eyre::Report {
    eyre::eyre!("it is not a whole web bundle ({error})")
}

fn drained(reader: &mut impl Read) -> io::Result<()> {
    io::copy(reader, &mut io::sink()).map(drop)
}

fn recorded(mut entry: tar::Entry<'_, impl Read>) -> eyre::Result<Record> {
    if entry.path().map_err(unwhole)? != std::path::Path::new(RECORD) {
        eyre::bail!("its first entry is not {RECORD}");
    }
    if entry.size() > RECORD_LIMIT {
        eyre::bail!("its record is larger than 64 KiB");
    }
    let mut json = Vec::new();
    entry.read_to_end(&mut json).map_err(unwhole)?;
    Record::decoded(&json)
}
