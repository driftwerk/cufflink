use super::record::{BuildEnv, Checks, NodeModules, Record, Toolchain};
use super::{pack, Roots, Written};
use crate::bundle::write_whole;
use cufflink_types::ServiceMode;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub(crate) const MTIME: u64 = 1_762_646_400;

pub(crate) fn values(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

pub(crate) fn record(service: &str, environment: &str, pairs: &[(&str, &str)]) -> Record {
    Record {
        service: service.to_string(),
        mode: ServiceMode::Web,
        manifest: serde_json::json!({"name": service, "mode": "web", "version": "1.4.0",
                                     "tables": []}),
        commit_hash: Some("4f2a9c1".to_string()),
        cli_version: env!("CARGO_PKG_VERSION").to_string(),
        mtime: MTIME,
        node_modules: NodeModules::Pruned,
        build_env: BuildEnv::of(
            Some(environment.to_string()),
            &values(pairs),
            BTreeSet::new(),
        ),
        checks: Checks::default(),
        toolchain: Toolchain {
            package_manager: "pnpm".to_string(),
            node: Some("v22.11.0".to_string()),
            next: Some("15.0.3".to_string()),
            os: "linux".to_string(),
            arch: "x86_64".to_string(),
        },
    }
}

pub(crate) fn app(dir: &Path) -> PathBuf {
    let app = dir.join("site");
    [
        (".next/BUILD_ID", "build-1"),
        (".next/server/page.js", "page"),
        ("node_modules/next/package.json", r#"{"version":"15.0.3"}"#),
        ("package.json", r#"{"name":"site","version":"1.4.0"}"#),
    ]
    .into_iter()
    .for_each(|(path, content)| {
        let path = app.join(path);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        std::fs::write(path, content).expect("file");
    });
    app
}

pub(crate) fn bundle(dir: &Path, record: &Record) -> (PathBuf, Written) {
    let app = app(dir);
    let path = dir.join("site.bundle");
    let written = Roots::of_app(&app, app.join("node_modules"))
        .recording(record)
        .and_then(|roots| write_whole(&path, |file| pack(&roots, record.mtime, file)))
        .expect("written");
    (path, written)
}
