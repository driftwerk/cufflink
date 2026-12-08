use crate::bundle::{Bundle, File};
use crate::project_config::ProjectConfig;
use crate::web_bundle::{self, Record, SkippedScripts, Written};
use cufflink_types::ARTIFACT_BODY_LIMIT;
use std::path::Path;
use std::time::SystemTime;

fn made_ready(path: &Path) -> eyre::Result<()> {
    let unwritable = |why: String| eyre::eyre!("Cannot write the bundle {}: {why}", path.display());
    if path.is_dir() {
        return Err(unwritable("it is a directory".into()));
    }
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map_or(Ok(()), std::fs::create_dir_all)
        .map_err(|e| unwritable(format!("its directory cannot be made ({e})")))
}

fn report(path: &Path, bundle: &Bundle, file: &File) -> Vec<String> {
    let or_none = |value: &Option<String>| value.clone().unwrap_or_else(|| "none".into());
    vec![
        format!("Wrote {} ({} bytes)", path.display(), file.size),
        format!(
            "  Service: {} (mode: {})",
            bundle.service,
            bundle.mode.as_str()
        ),
        format!("  Commit:  {}", or_none(&bundle.commit_hash)),
        format!("  Module:  {}", or_none(&bundle.wasm_hash)),
        format!("  SHA-256: {}", file.sha256),
    ]
}

fn web_report(path: &Path, record: &Record, written: &Written) -> Vec<String> {
    let inherited = (!record.build_env.inherited.is_empty()).then(|| {
        format!(
            "  Inherited: {} (from this shell; not compared)",
            record
                .build_env
                .inherited
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        )
    });
    std::iter::once(format!(
        "Wrote {} ({} bytes, {}% of the {} the platform takes in one bundle)",
        path.display(),
        written.size,
        written.size * 100 / ARTIFACT_BODY_LIMIT as u64,
        ARTIFACT_BODY_LIMIT
    ))
    .chain([
        format!(
            "  Service:   {} (mode: {})",
            record.service,
            record.mode.as_str()
        ),
        format!(
            "  Commit:    {}",
            record.commit_hash.as_deref().unwrap_or("none")
        ),
        format!("  Build env: {}", record.build_env.line()),
    ])
    .chain(inherited)
    .chain([
        format!("  Checks:    {}", record.checks.line()),
        format!(
            "  Entries:   {} (extracts to {} bytes)",
            written.entries, written.extracted_bytes
        ),
        format!("  SHA-256:   {}", written.sha256),
    ])
    .collect()
}

const NO_COMMIT: &str = "warning: the bundle names no commit (this is not a git checkout, and \
                         no --commit-hash was given): a deploy of it reports none, and \
                         `cufflink rollback --commit` cannot find it";

pub fn bundle(
    path: &Path,
    commit_hash: Option<String>,
    skipped: SkippedScripts,
    env: Option<&str>,
) -> eyre::Result<()> {
    let project = ProjectConfig::find_and_load()?;
    let web = project
        .as_ref()
        .and_then(|project| project.service.mode.as_deref())
        == Some("web");
    if !web {
        web_bundle::outside_web(skipped)?;
    }
    made_ready(path)?;
    let commit_hash = commit_hash.or_else(super::deploy::detect_git_commit_hash);
    let (lines, commit) = match web {
        true => {
            let mtime = web_bundle::entry_time(
                std::env::var_os(web_bundle::SOURCE_DATE_EPOCH),
                SystemTime::now(),
            )?;
            let app = web_bundle::App::read(project.as_ref(), std::env::current_dir()?)?;
            let sources = web_bundle::Sources {
                app: &app,
                project: project.as_ref(),
                env,
                commit: commit_hash.as_deref(),
                skipped,
                platform: None,
                purpose: web_bundle::Purpose::Bundle,
                mtime,
            };
            let (record, written) = web_bundle::of_sources(&sources, path)?;
            (web_report(path, &record, &written), record.commit_hash)
        }
        false => {
            let bundle = super::deploy::bundle_of_sources(commit_hash)?;
            let file = bundle.write(path)?;
            (report(path, &bundle, &file), bundle.commit_hash)
        }
    };
    lines.iter().for_each(|line| println!("{line}"));
    if commit.is_none() {
        eprintln!("{NO_COMMIT}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cufflink_types::ServiceMode;

    fn bundle() -> Bundle {
        Bundle {
            service: "notes".into(),
            mode: ServiceMode::Wasm,
            manifest: serde_json::json!({"name": "notes"}),
            wasm_base64: Some("AGFzbQ==".into()),
            wasm_hash: Some("30602f71".into()),
            features: Vec::new(),
            commit_hash: Some("4f2a9c1".into()),
            cli_version: "0.21.0".into(),
        }
    }

    #[test]
    fn a_build_says_what_it_wrote_and_the_digest_that_names_it() {
        let file = File {
            size: 48213,
            sha256: "9e8d7c".into(),
        };
        assert_eq!(
            report(Path::new("out/notes.bundle"), &bundle(), &file),
            [
                "Wrote out/notes.bundle (48213 bytes)",
                "  Service: notes (mode: wasm)",
                "  Commit:  4f2a9c1",
                "  Module:  30602f71",
                "  SHA-256: 9e8d7c",
            ]
        );
        let bare = Bundle {
            mode: ServiceMode::Crud,
            wasm_base64: None,
            wasm_hash: None,
            commit_hash: None,
            ..bundle()
        };
        assert_eq!(
            report(Path::new("todos.bundle"), &bare, &file)[1..4],
            [
                "  Service: notes (mode: crud)",
                "  Commit:  none",
                "  Module:  none"
            ]
        );
    }

    #[test]
    fn where_a_bundle_goes_is_made_or_refused_before_anything_is_built() {
        let dir = tempfile::tempdir().expect("dir");
        let nested = dir.path().join("out").join("ci").join("notes.bundle");
        made_ready(&nested).expect("made");
        assert!(dir.path().join("out").join("ci").is_dir());
        assert!(!nested.exists(), "the directory, not the file");
        made_ready(Path::new("notes.bundle")).expect("the working directory is there");

        assert_eq!(
            made_ready(dir.path()).expect_err("a directory").to_string(),
            format!(
                "Cannot write the bundle {}: it is a directory",
                dir.path().display()
            )
        );
        let file = dir.path().join("file");
        std::fs::write(&file, b"x").expect("file");
        let under_a_file = file.join("notes.bundle");
        assert!(made_ready(&under_a_file)
            .expect_err("a file is no directory")
            .to_string()
            .starts_with(&format!(
                "Cannot write the bundle {}: its directory cannot be made (",
                under_a_file.display()
            )));
    }

    #[test]
    fn a_web_build_says_what_it_wrote_its_share_of_the_upload_limit_and_its_record() {
        let mut record = crate::web_bundle::testing::record(
            "site",
            "staging",
            &[("NEXT_PUBLIC_API_URL", "https://api.example.com")],
        );
        record.checks.ran = vec![crate::web_bundle::WebScript::Lint];
        let written = Written {
            size: ARTIFACT_BODY_LIMIT as u64 / 4,
            sha256: "9e8d7c".into(),
            entries: 18204,
            extracted_bytes: 712418560,
            left_out: Vec::new(),
        };
        let lines = web_report(Path::new("out/site.bundle"), &record, &written);
        assert_eq!(
            lines,
            [
                "Wrote out/site.bundle (65536000 bytes, 25% of the 262144000 the platform takes \
                 in one bundle)"
                    .to_string(),
                "  Service:   site (mode: web)".to_string(),
                "  Commit:    4f2a9c1".to_string(),
                format!("  Build env: {}", record.build_env.line()),
                "  Checks:    lint passed".to_string(),
                "  Entries:   18204 (extracts to 712418560 bytes)".to_string(),
                "  SHA-256:   9e8d7c".to_string(),
            ]
        );
        record.build_env.inherited = ["NEXT_PUBLIC_DEBUG".to_string()].into();
        assert_eq!(
            web_report(Path::new("out/site.bundle"), &record, &written)[4],
            "  Inherited: NEXT_PUBLIC_DEBUG (from this shell; not compared)"
        );
    }
}
