use super::sources::WebScript;
use super::{not_a_next_build, BUILD_ID};
use cufflink_types::ServiceMode;
use flate2::bufread::GzDecoder;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read};
use std::path::Path;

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
        let names =
            |scripts: &[WebScript]| listed(&scripts.iter().map(|s| s.name()).collect::<Vec<_>>());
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
    /// The build-time values, the inherited names (said to come from
    /// `shell`) and the checks, one line each, as a build or deploy prints
    /// them.
    pub(crate) fn lines(&self, shell: &str) -> Vec<String> {
        let inherited = (!self.build_env.inherited.is_empty()).then(|| {
            format!(
                "  Inherited: {} (from {shell}; not compared)",
                listed(&self.build_env.inherited.iter().collect::<Vec<_>>())
            )
        });
        std::iter::once(format!("  Build env: {}", self.build_env.line()))
            .chain(inherited)
            .chain(std::iter::once(format!(
                "  Checks:    {}",
                self.checks.line()
            )))
            .collect()
    }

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
            let built = entries.try_fold(false, |built, entry| {
                let mut entry = entry.map_err(unwhole)?;
                let path = entry.path().map_err(unwhole)?.into_owned();
                if path == Path::new(RECORD) {
                    eyre::bail!("it holds {RECORD} twice");
                }
                drained(&mut entry).map_err(unwhole)?;
                Ok(built || path == Path::new(BUILD_ID))
            })?;
            if !built {
                return Err(not_a_next_build(BUILD_ID));
            }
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
    if entry.path().map_err(unwhole)? != Path::new(RECORD) {
        eyre::bail!("its first entry is not {RECORD}");
    }
    if entry.size() > RECORD_LIMIT {
        eyre::bail!("its record is larger than 64 KiB");
    }
    let mut json = Vec::new();
    entry.read_to_end(&mut json).map_err(unwhole)?;
    Record::decoded(&json)
}

#[cfg(test)]
mod tests {
    use super::super::testing::{self, record, values};
    use super::*;
    use flate2::{write::GzEncoder, Compression};
    use serde_json::json;

    fn archive(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        entries.iter().for_each(|(path, content)| {
            let mut header = tar::Header::new_gnu();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            tar.append_data(&mut header, path, *content).expect("entry");
        });
        tar.into_inner()
            .and_then(GzEncoder::finish)
            .expect("archive")
    }

    fn refusal(record: &serde_json::Value) -> String {
        let json = serde_json::to_vec(record).expect("json");
        Record::of_archive(&archive(&[(RECORD, &json), (".next/BUILD_ID", b"1")]))
            .expect_err("refused")
            .to_string()
    }

    fn numbered(record: &Record) -> serde_json::Value {
        serde_json::from_slice(&record.encoded().expect("encoded")).expect("json")
    }

    #[test]
    fn the_first_entry_is_the_record_and_it_reads_as_it_was_written() {
        let dir = tempfile::tempdir().expect("dir");
        let written = record(
            "site",
            "staging",
            &[("NEXT_PUBLIC_API_URL", "https://api.example.com")],
        );
        let (path, _) = testing::bundle(dir.path(), &written);
        let bytes = std::fs::read(&path).expect("bundle");

        assert!(is_archive(&bytes));
        assert_eq!(Record::of_archive(&bytes).expect("read"), written);
        let first = tar::Archive::new(GzDecoder::new(bytes.as_slice()))
            .entries()
            .expect("entries")
            .next()
            .expect("an entry")
            .expect("entry")
            .path()
            .expect("path")
            .into_owned();
        assert_eq!(first, std::path::Path::new(RECORD));
        let json = numbered(&written);
        assert_eq!(json["web_bundle"], 1);
        assert_eq!(
            json["build_env"]["names"],
            json!(["NEXT_PUBLIC_API_URL"]),
            "names, never values"
        );
        assert!(
            !String::from_utf8_lossy(&written.encoded().expect("json")).contains("api.example.com")
        );
    }

    #[test]
    fn a_record_of_another_format_or_mode_or_larger_than_64_kib_is_refused() {
        let site = numbered(&record("site", "staging", &[]));
        let with = |field: &str, value: serde_json::Value| {
            let mut changed = site.clone();
            changed[field] = value;
            changed
        };
        assert_eq!(
            refusal(&with("web_bundle", json!(2))),
            format!(
                "it is web bundle format 2, and this CLI (v{}) reads format 1: deploy it with the \
                 CLI that built it, or build it again with this one",
                env!("CARGO_PKG_VERSION")
            )
        );
        assert_eq!(
            refusal(&with("mode", json!("wasm"))),
            "its record is of mode wasm, and a web bundle carries a web app"
        );
        assert_eq!(
            refusal(&with("service", json!("other"))),
            "it says it is other (mode: web), and its manifest is of site (mode: web)"
        );
        assert!(
            refusal(&json!({"service": "site"})).starts_with("its record is not a web bundle's (")
        );
        assert!(
            refusal(&with("checks", json!("all"))).starts_with("it is not a format 1 web bundle (")
        );

        let large = vec![b' '; RECORD_LIMIT as usize + 1];
        assert_eq!(
            Record::of_archive(&archive(&[(RECORD, &large)]))
                .expect_err("too large")
                .to_string(),
            "its record is larger than 64 KiB"
        );
        assert_eq!(
            Record::of_archive(&archive(&[(".next/BUILD_ID", b"1")]))
                .expect_err("no record")
                .to_string(),
            format!("its first entry is not {RECORD}")
        );
        let names = (0..4000).map(|n| format!("NEXT_PUBLIC_{n:020}")).collect();
        let mut oversized = record("site", "staging", &[]);
        oversized.build_env.inherited = names;
        assert!(oversized
            .encoded()
            .expect_err("never written")
            .to_string()
            .starts_with("its record is "));
    }

    #[test]
    fn a_web_bundle_without_a_next_build_or_with_a_second_record_is_refused() {
        let json = record("site", "staging", &[]).encoded().expect("json");
        let read = |entries: &[(&str, &[u8])]| Record::of_archive(&archive(entries));
        assert_eq!(
            read(&[(RECORD, &json), (".next/server/page.js", b"page")])
                .expect_err("no build")
                .to_string(),
            ".next/BUILD_ID is missing, and the runner starts only a Next.js build"
        );
        assert_eq!(
            read(&[(RECORD, &json), (".next/BUILD_ID", b"1"), (RECORD, &json)])
                .expect_err("two records")
                .to_string(),
            format!("it holds {RECORD} twice")
        );
        assert!(read(&[
            (RECORD, &json),
            ("public/x", b"x"),
            (".next/BUILD_ID", b"1")
        ])
        .is_ok());
    }

    #[test]
    fn a_web_bundle_that_is_truncated_or_has_trailing_bytes_is_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let (path, _) = testing::bundle(dir.path(), &record("site", "staging", &[]));
        let whole = std::fs::read(path).expect("bundle");
        for cut in [whole.len() / 2, whole.len() - 4] {
            assert!(Record::of_archive(&whole[..cut])
                .expect_err("truncated")
                .to_string()
                .starts_with("it is not a whole web bundle ("));
        }
        assert_eq!(
            Record::of_archive(&[whole.as_slice(), b"more"].concat())
                .expect_err("trailing")
                .to_string(),
            "it has bytes after its end"
        );
    }

    #[test]
    fn a_build_env_digest_covers_names_and_values_and_records_no_value() {
        let digest =
            |pairs: &[(&str, &str)]| BuildEnv::of(None, &values(pairs), BTreeSet::new()).digest;
        let one = digest(&[("AB", "C")]);
        assert_eq!(one, digest(&[("AB", "C")]));
        assert_ne!(
            one,
            digest(&[("A", "BC")]),
            "bytes moved between name and value"
        );
        assert_ne!(one, digest(&[("AB", "D")]));
        assert_ne!(digest(&[("A", "1"), ("B", "2")]), digest(&[("A", "12")]));
        assert_eq!(
            digest(&[]),
            crate::digest::sha256_hex(b""),
            "no values, one digest"
        );
        let env = BuildEnv::of(
            Some("staging".into()),
            &values(&[("A", "secret-ish")]),
            BTreeSet::new(),
        );
        assert!(!serde_json::to_string(&env)
            .expect("json")
            .contains("secret-ish"));
    }

    #[test]
    fn a_mismatch_names_the_names_and_says_when_only_values_differ() {
        let env = |pairs: &[(&str, &str)]| {
            BuildEnv::of(Some("staging".into()), &values(pairs), BTreeSet::new())
        };
        let built = env(&[("NEXT_PUBLIC_API_URL", "a"), ("NEXT_PUBLIC_OLD", "x")]);
        assert_eq!(built.mismatch(&built.clone()), None);
        let target = BuildEnv {
            environment: Some("production".into()),
            inherited: BTreeSet::from(["NEXT_PUBLIC_DEBUG".to_string()]),
            ..built.clone()
        };
        assert_eq!(
            built.mismatch(&target),
            None,
            "the environment's name and the shell's names are never compared"
        );

        let flagged = env(&[("NEXT_PUBLIC_API_URL", "a"), ("NEXT_PUBLIC_FLAGS", "on")]);
        assert_eq!(
            built
                .mismatch(&flagged)
                .expect("differs")
                .refusal(Some("production")),
            "it was built with other build-time values than production would build it with:\n  \
             NEXT_PUBLIC_FLAGS is set for production and was not when the bundle was built\n  \
             NEXT_PUBLIC_OLD was set when the bundle was built and is not for production\n\
             Build it for production (`cufflink build --bundle … --env production`), or give \
             production the values it was built with; values only the running app needs belong \
             out of [web].build_env"
        );
        let one = env(&[("NEXT_PUBLIC_API_URL", "a")]);
        assert!(one
            .mismatch(&env(&[("NEXT_PUBLIC_API_URL", "b")]))
            .expect("differs")
            .refusal(None)
            .contains("\n  NEXT_PUBLIC_API_URL is set for both, and its value differs\n"));
        assert!(built
            .mismatch(&env(&[
                ("NEXT_PUBLIC_API_URL", "b"),
                ("NEXT_PUBLIC_OLD", "x")
            ]))
            .expect("differs")
            .refusal(None)
            .contains(
                "  NEXT_PUBLIC_API_URL, NEXT_PUBLIC_OLD are set for both, and at least one of \
                 their values differs"
            ));
    }

    #[test]
    fn a_record_says_its_values_and_checks_in_one_line_each() {
        let env = BuildEnv::of(
            Some("staging".into()),
            &values(&[("NEXT_PUBLIC_API_URL", "a"), ("NEXT_PUBLIC_SITE_NAME", "b")]),
            BTreeSet::new(),
        );
        assert_eq!(
            env.line(),
            format!(
                "staging (NEXT_PUBLIC_API_URL, NEXT_PUBLIC_SITE_NAME; digest {})",
                &env.digest[..12]
            )
        );
        assert!(BuildEnv::of(None, &BTreeMap::new(), BTreeSet::new())
            .line()
            .starts_with("no environment (no values; digest "));
        let checks = Checks {
            ran: vec![WebScript::Typecheck, WebScript::Lint],
            skipped: vec![WebScript::Test],
        };
        assert_eq!(
            checks.line(),
            "typecheck, lint passed; test skipped (--skip-script test)"
        );
        assert_eq!(Checks::default().line(), "none defined");

        let mut said = record("site", "staging", &[("NEXT_PUBLIC_API_URL", "a")]);
        said.checks = checks.clone();
        assert_eq!(
            said.lines("this shell"),
            [
                format!("  Build env: {}", said.build_env.line()),
                "  Checks:    typecheck, lint passed; test skipped (--skip-script test)"
                    .to_string(),
            ]
        );
        said.build_env.inherited =
            BTreeSet::from(["NEXT_PUBLIC_DEBUG".to_string(), "NEXT_PUBLIC_A".to_string()]);
        assert_eq!(
            said.lines("the build's shell")[1],
            "  Inherited: NEXT_PUBLIC_A, NEXT_PUBLIC_DEBUG (from the build's shell; not compared)"
        );
        assert_eq!(
            serde_json::to_value(&checks).expect("json"),
            json!({"ran": ["typecheck", "lint"], "skipped": ["test"]})
        );
    }
}
