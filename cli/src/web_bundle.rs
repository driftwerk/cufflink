use crate::bundle::write_whole;
use cufflink_types::ARTIFACT_BODY_LIMIT;
use flate2::{write::GzEncoder, Compression, GzBuilder};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tar::{EntryType, Header};

mod record;
mod sources;
#[cfg(test)]
pub(crate) mod testing;

pub(crate) use record::{is_archive, Record};
pub(crate) use sources::{
    build_values, of_sources, outside_web, App, PlatformConfig, Purpose, Sources,
};
pub use sources::{SkippedScripts, WebScript};

pub(crate) const REQUIRED_PACKAGE: &str = "next";

const EXCLUDED: [&str; 2] = [".next/cache", "node_modules/.cache"];

const SOURCE_DATE_EPOCH: &str = "SOURCE_DATE_EPOCH";

pub(crate) struct Roots {
    pub next: PathBuf,
    pub node_modules: PathBuf,
    pub package_json: PathBuf,
    pub public: Option<PathBuf>,
    record: Option<Vec<u8>>,
}

impl Roots {
    pub(crate) fn of_app(app: &Path, node_modules: PathBuf) -> Self {
        Self {
            next: app.join(".next"),
            node_modules,
            package_json: app.join("package.json"),
            public: Some(app.join("public")).filter(|public| public.exists()),
            record: None,
        }
    }

    pub(crate) fn recording(self, record: &Record) -> eyre::Result<Self> {
        Ok(Self {
            record: Some(record.encoded()?),
            ..self
        })
    }

    fn named(&self) -> impl Iterator<Item = (&'static str, &Path)> {
        [
            (".next", Some(&self.next)),
            ("node_modules", Some(&self.node_modules)),
            ("package.json", Some(&self.package_json)),
            ("public", self.public.as_ref()),
        ]
        .into_iter()
        .filter_map(|(name, path)| path.map(|path| (name, path.as_path())))
    }

    fn next_build_present(&self) -> eyre::Result<()> {
        [
            (self.next.join("BUILD_ID"), ".next/BUILD_ID"),
            (
                self.node_modules.join(REQUIRED_PACKAGE),
                "node_modules/next",
            ),
        ]
        .into_iter()
        .find(|(path, _)| !path.exists())
        .map_or(Ok(()), |(_, name)| {
            eyre::bail!("{name} is missing, and the runner starts only a Next.js build")
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Written {
    pub size: u64,
    pub sha256: String,
    pub entries: u64,
    pub extracted_bytes: u64,
    pub left_out: Vec<String>,
}

/// The one modification time every entry carries. Not zero: `next start`
/// serves `public/` with weak ETags made of size and mtime, so a fixed time
/// would keep a changed file's stale validators.
pub(crate) fn entry_time(started: SystemTime) -> eyre::Result<u64> {
    entry_time_of(std::env::var_os(SOURCE_DATE_EPOCH), started)
}

fn entry_time_of(epoch: Option<OsString>, started: SystemTime) -> eyre::Result<u64> {
    match epoch {
        Some(epoch) => epoch
            .to_str()
            .filter(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|digits| digits.parse().ok())
            .ok_or_else(|| {
                eyre::eyre!(
                    "{SOURCE_DATE_EPOCH} is {epoch:?}, and it must be a non-negative whole number \
                     of seconds"
                )
            }),
        None => Ok(started.duration_since(UNIX_EPOCH)?.as_secs()),
    }
}

pub(crate) fn write(roots: &Roots, mtime: u64, path: &Path) -> eyre::Result<Written> {
    write_within(roots, mtime, ARTIFACT_BODY_LIMIT as u64, path)
}

fn write_within(roots: &Roots, mtime: u64, limit: u64, path: &Path) -> eyre::Result<Written> {
    roots.next_build_present()?;
    write_whole(path, |file| pack(roots, mtime, limit, file))
}

fn pack(roots: &Roots, mtime: u64, limit: u64, sink: impl Write) -> eyre::Result<Written> {
    let gzip = GzBuilder::new().mtime(0).write(
        Tally {
            sink,
            hasher: Sha256::new(),
            size: 0,
            limit,
        },
        Compression::default(),
    );
    let mut packer = Packer {
        tar: tar::Builder::new(gzip),
        mtime,
        entries: 0,
        extracted_bytes: 0,
        packed: HashMap::new(),
        left_out: Vec::new(),
    };
    roots
        .record
        .as_deref()
        .map_or(Ok(()), |record| packer.record(record))?;
    roots
        .named()
        .try_for_each(|(name, path)| packer.entry(Path::new(name), path, None))?;
    let Packer {
        tar,
        entries,
        extracted_bytes,
        left_out,
        ..
    } = packer;
    let tally = tar
        .into_inner()
        .and_then(GzEncoder::finish)
        .map_err(|e| failed(Path::new("the archive"), e))?;
    Ok(Written {
        size: tally.size,
        sha256: hex::encode(tally.hasher.finalize()),
        entries,
        extracted_bytes,
        left_out,
    })
}

struct Packer<W: Write> {
    tar: tar::Builder<GzEncoder<Tally<W>>>,
    mtime: u64,
    entries: u64,
    extracted_bytes: u64,
    packed: HashMap<(u64, u64), PathBuf>,
    left_out: Vec<String>,
}

struct Ancestor<'a> {
    path: PathBuf,
    parent: Option<&'a Ancestor<'a>>,
}

impl Ancestor<'_> {
    fn holds(&self, path: &Path) -> bool {
        std::iter::successors(Some(self), |ancestor| ancestor.parent)
            .any(|ancestor| ancestor.path == path)
    }
}

impl<W: Write> Packer<W> {
    fn entry(
        &mut self,
        name: &Path,
        source: &Path,
        ancestors: Option<&Ancestor<'_>>,
    ) -> eyre::Result<()> {
        let metadata = match fs::metadata(source) {
            Ok(metadata) => metadata,
            Err(e) if fs::symlink_metadata(source).is_ok_and(|link| link.is_symlink()) => {
                self.leave_out(name, format!("is a link that leads nowhere ({e})"));
                return Ok(());
            }
            Err(e) => return Err(failed(name, e)),
        };
        let kind = metadata.file_type();
        if kind.is_dir() {
            self.directory(name, source, ancestors)
        } else if kind.is_file() {
            self.file(name, source, &metadata)
        } else {
            eyre::bail!(
                "{} is a {}, which a bundle cannot hold",
                name.display(),
                special(&kind)
            )
        }
    }

    fn leave_out(&mut self, name: &Path, why: String) {
        self.left_out
            .push(format!("{} {why}, so it is left out", name.display()));
    }

    fn directory(
        &mut self,
        name: &Path,
        source: &Path,
        ancestors: Option<&Ancestor<'_>>,
    ) -> eyre::Result<()> {
        let path = fs::canonicalize(source).map_err(|e| failed(name, e))?;
        if ancestors.is_some_and(|ancestors| ancestors.holds(&path)) {
            self.leave_out(name, "links to an ancestor of itself".into());
            return Ok(());
        }
        self.append(name, EntryType::Directory, 0o755, 0, io::empty())?;
        let mut children = fs::read_dir(source)
            .and_then(|entries| {
                entries
                    .map(|entry| entry.map(|entry| entry.file_name()))
                    .collect::<io::Result<Vec<_>>>()
            })
            .map_err(|e| failed(name, e))?;
        children.sort_unstable();
        let here = Ancestor {
            path,
            parent: ancestors,
        };
        children
            .iter()
            .map(|child| (name.join(child), source.join(child)))
            .filter(|(name, _)| !EXCLUDED.iter().any(|excluded| name.ends_with(excluded)))
            .try_for_each(|(name, source)| self.entry(&name, &source, Some(&here)))
    }

    /// The record is the first entry, so a reader finds it in the archive's
    /// first bytes without reading the rest.
    fn record(&mut self, record: &[u8]) -> eyre::Result<()> {
        let size = record.len() as u64;
        self.append(
            Path::new(record::RECORD),
            EntryType::Regular,
            0o644,
            size,
            record,
        )?;
        self.extracted_bytes += size;
        Ok(())
    }

    fn file(&mut self, name: &Path, source: &Path, metadata: &fs::Metadata) -> eyre::Result<()> {
        let mode = if metadata.permissions().mode() & 0o111 == 0 {
            0o644
        } else {
            0o755
        };
        let inode = (metadata.dev(), metadata.ino());
        if let Some(first) = self.packed.get(&inode).cloned() {
            let mut header = self.header(EntryType::Link, mode, 0);
            let appended = self.tar.append_link(&mut header, name, first);
            return self.counted(name, appended);
        }
        let size = metadata.len();
        let file = fs::File::open(source).map_err(|e| failed(name, e))?;
        self.append(
            name,
            EntryType::Regular,
            mode,
            size,
            Exactly(file.take(size)),
        )?;
        self.extracted_bytes += size;
        self.packed.insert(inode, name.to_path_buf());
        Ok(())
    }

    fn append(
        &mut self,
        name: &Path,
        kind: EntryType,
        mode: u32,
        size: u64,
        data: impl Read,
    ) -> eyre::Result<()> {
        let mut header = self.header(kind, mode, size);
        let appended = self.tar.append_data(&mut header, name, data);
        self.counted(name, appended)
    }

    fn header(&self, kind: EntryType, mode: u32, size: u64) -> Header {
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_mode(mode);
        header.set_size(size);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(self.mtime);
        header
    }

    fn counted(&mut self, name: &Path, appended: io::Result<()>) -> eyre::Result<()> {
        appended.map_err(|e| failed(name, e))?;
        self.entries += 1;
        Ok(())
    }
}

fn special(kind: &fs::FileType) -> &'static str {
    if kind.is_socket() {
        "socket"
    } else if kind.is_fifo() {
        "FIFO"
    } else {
        "device"
    }
}

fn failed(name: &Path, error: io::Error) -> eyre::Report {
    match error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<AboveLimit>())
    {
        Some(above) => eyre::eyre!("{above}"),
        None => eyre::eyre!("{}: {error}", name.display()),
    }
}

#[derive(Debug)]
struct AboveLimit(u64);

impl std::fmt::Display for AboveLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "it is larger than the {} bytes the platform takes in one bundle",
            self.0
        )
    }
}

impl std::error::Error for AboveLimit {}

struct Tally<W> {
    sink: W,
    hasher: Sha256,
    size: u64,
    limit: u64,
}

impl<W: Write> Write for Tally<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.size + buf.len() as u64 > self.limit {
            return Err(io::Error::other(AboveLimit(self.limit)));
        }
        let written = self.sink.write(buf)?;
        self.hasher.update(&buf[..written]);
        self.size += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.sink.flush()
    }
}

struct Exactly<R>(io::Take<R>);

impl<R: Read> Read for Exactly<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.0.read(buf)? {
            0 if !buf.is_empty() && self.0.limit() > 0 => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "it shrank while it was packed",
            )),
            read => Ok(read),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest::sha256_hex;
    use flate2::read::GzDecoder;
    use std::os::unix::fs::symlink;
    use std::process::Command;
    use tempfile::TempDir;

    const MTIME: u64 = 1_762_646_400;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Entry {
        path: String,
        directory: bool,
        link: Option<String>,
        mode: u32,
        owner: (u64, u64, Vec<u8>, Vec<u8>),
        mtime: u64,
        content: Vec<u8>,
    }

    fn long_dir() -> String {
        format!(".next/static/{}", "a".repeat(60))
    }

    fn long_file() -> String {
        format!("{}/{}.js", long_dir(), "b".repeat(60))
    }

    fn put(root: &Path, path: &str, content: &[u8], mode: u32) {
        let path = root.join(path);
        fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        fs::write(&path, content).expect("file");
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).expect("mode");
    }

    fn app() -> (TempDir, Roots) {
        let dir = tempfile::tempdir().expect("dir");
        let app = dir.path().join("site");
        [
            (".next/BUILD_ID", &b"build-1"[..], 0o644),
            (".next/cache/webpack/x", b"cached", 0o644),
            (".next/server/page.js", b"page", 0o644),
            (long_file().as_str(), b"chunk", 0o644),
            ("node_modules/next/package.json", b"{}", 0o644),
            ("node_modules/next/dist/bin/next", b"#!/bin/sh\n", 0o755),
            ("node_modules/.cache/y", b"cached", 0o644),
            ("node_modules/pkg/cache/z", b"kept", 0o644),
            ("package.json", br#"{"name":"site"}"#, 0o644),
            ("public/favicon.ico", b"icon", 0o644),
            ("public/private.txt", b"private", 0o600),
        ]
        .into_iter()
        .for_each(|(path, content, mode)| put(&app, path, content, mode));
        [
            ("shared/linked/index.js", &b"linked"[..]),
            ("shared/web/index.js", b"web"),
            ("shared/web/.next/server.js", b"server"),
            ("shared/web/.next/cache/webpack/w", b"cached"),
            ("shared/web/node_modules/.cache/v", b"cached"),
        ]
        .into_iter()
        .for_each(|(path, content)| put(dir.path(), path, content, 0o644));
        symlink("../../shared/web", app.join("node_modules/web")).expect("link");
        fs::create_dir_all(app.join("node_modules/empty")).expect("dir");
        fs::create_dir_all(app.join("node_modules/.bin")).expect("dir");
        symlink("../next/dist/bin/next", app.join("node_modules/.bin/next")).expect("link");
        symlink("../../shared/linked", app.join("node_modules/linked")).expect("link");
        [
            (long_file(), "node_modules/pkg/same.js"),
            (".next/cache/webpack/x".to_owned(), "public/cached.txt"),
            (
                "node_modules/.cache/y".to_owned(),
                "node_modules/pkg/cached.js",
            ),
        ]
        .into_iter()
        .for_each(|(first, again)| fs::hard_link(app.join(first), app.join(again)).expect("link"));
        let roots = Roots::of_app(&app, app.join("node_modules"));
        (dir, roots)
    }

    fn entries(archive: &[u8]) -> Vec<Entry> {
        tar::Archive::new(GzDecoder::new(archive))
            .entries()
            .expect("entries")
            .map(|entry| {
                let mut entry = entry.expect("entry");
                let header = entry.header().clone();
                let mut content = Vec::new();
                entry.read_to_end(&mut content).expect("content");
                Entry {
                    path: entry
                        .path()
                        .expect("path")
                        .to_string_lossy()
                        .trim_end_matches('/')
                        .to_owned(),
                    directory: header.entry_type().is_dir(),
                    link: entry
                        .link_name()
                        .expect("link")
                        .map(|link| link.to_string_lossy().into_owned()),
                    mode: header.mode().expect("mode"),
                    owner: (
                        header.uid().expect("uid"),
                        header.gid().expect("gid"),
                        header.username_bytes().unwrap_or_default().to_vec(),
                        header.groupname_bytes().unwrap_or_default().to_vec(),
                    ),
                    mtime: header.mtime().expect("mtime"),
                    content,
                }
            })
            .collect()
    }

    fn written(roots: &Roots) -> (TempDir, PathBuf, Written) {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("site.tar.gz");
        let written = write(roots, MTIME, &path).expect("written");
        (dir, path, written)
    }

    fn packed(roots: &Roots) -> Vec<u8> {
        let (_dir, path, _) = written(roots);
        fs::read(path).expect("archive")
    }

    fn paths(entries: &[Entry]) -> Vec<&str> {
        entries.iter().map(|entry| entry.path.as_str()).collect()
    }

    fn left_in(dir: &Path) -> Vec<OsString> {
        let mut left: Vec<_> = fs::read_dir(dir)
            .expect("dir")
            .map(|entry| entry.expect("entry").file_name())
            .collect();
        left.sort();
        left
    }

    fn refusal(roots: &Roots) -> String {
        let dir = tempfile::tempdir().expect("dir");
        let refused = write(roots, MTIME, &dir.path().join("site.tar.gz"))
            .expect_err("refused")
            .to_string();
        assert!(left_in(dir.path()).is_empty(), "{refused} leaves no file");
        refused
    }

    fn host_tar(roots: &Roots) -> Vec<u8> {
        let stage = tempfile::tempdir().expect("stage");
        roots.named().for_each(|(name, path)| {
            symlink(path, stage.path().join(name)).expect("link");
        });
        let output = Command::new("tar")
            .args(["czfh", "-", "--exclude=.next/cache"])
            .args(roots.named().map(|(name, _)| name))
            .env("COPYFILE_DISABLE", "1")
            .current_dir(stage.path())
            .output()
            .expect("the host's tar");
        assert!(output.status.success(), "{output:?}");
        output.stdout
    }

    #[test]
    fn the_archive_holds_what_the_host_tar_packed_with_one_order_owner_and_time() {
        let (_dir, roots) = app();
        let ours = entries(&packed(&roots));
        let host = entries(&host_tar(&roots));

        let normalised = |entries: &[Entry]| {
            let content = |entry: &Entry| match &entry.link {
                Some(target) => entries
                    .iter()
                    .find(|first| first.path == *target)
                    .map(|first| first.content.clone())
                    .expect("a link to an earlier entry"),
                None => entry.content.clone(),
            };
            let mut kept: Vec<_> = entries
                .iter()
                .filter(|entry| {
                    !Path::new(&entry.path)
                        .ancestors()
                        .any(|path| path.ends_with("node_modules/.cache"))
                })
                .map(|entry| {
                    (
                        entry.path.clone(),
                        entry.directory,
                        entry.mode & 0o100 != 0,
                        content(entry),
                    )
                })
                .collect();
            kept.sort();
            kept
        };
        assert_eq!(
            normalised(&ours),
            normalised(&host),
            "the same directories, empty ones included, files, contents and executable bits, \
             links followed and long paths kept"
        );
        assert!(
            host.iter()
                .any(|entry| entry.path == "node_modules/.cache/y"),
            "the host's tar kept the bundler's cache, which the writer leaves out"
        );
        [&ours, &host].into_iter().for_each(|entries| {
            entries.iter().enumerate().for_each(|(at, entry)| {
                if let Some((parent, _)) = entry.path.rsplit_once('/') {
                    assert!(
                        entries[..at].iter().any(|before| before.path == parent),
                        "{} comes after its directory",
                        entry.path
                    );
                }
            })
        });

        let long_dir = long_dir();
        let long_file = long_file();
        assert!(long_file.len() > 100);
        assert_eq!(
            paths(&ours),
            [
                ".next",
                ".next/BUILD_ID",
                ".next/server",
                ".next/server/page.js",
                ".next/static",
                &long_dir,
                &long_file,
                "node_modules",
                "node_modules/.bin",
                "node_modules/.bin/next",
                "node_modules/empty",
                "node_modules/linked",
                "node_modules/linked/index.js",
                "node_modules/next",
                "node_modules/next/dist",
                "node_modules/next/dist/bin",
                "node_modules/next/dist/bin/next",
                "node_modules/next/package.json",
                "node_modules/pkg",
                "node_modules/pkg/cache",
                "node_modules/pkg/cache/z",
                "node_modules/pkg/cached.js",
                "node_modules/pkg/same.js",
                "node_modules/web",
                "node_modules/web/.next",
                "node_modules/web/.next/server.js",
                "node_modules/web/index.js",
                "node_modules/web/node_modules",
                "package.json",
                "public",
                "public/cached.txt",
                "public/favicon.ico",
                "public/private.txt",
            ]
        );
        ours.iter().for_each(|entry| {
            assert_eq!(
                entry.owner,
                (0, 0, Vec::new(), Vec::new()),
                "{}",
                entry.path
            );
            assert_eq!(entry.mtime, MTIME, "{}", entry.path);
            let executable = entry.directory || entry.path.ends_with("bin/next");
            assert_eq!(
                entry.mode,
                if executable { 0o755 } else { 0o644 },
                "{}",
                entry.path
            );
        });
    }

    fn package_file() -> String {
        format!("lib/{}.js", "c".repeat(100))
    }

    fn pnpm_app(stored: &[u8]) -> (TempDir, Roots) {
        let dir = tempfile::tempdir().expect("dir");
        let app = dir.path().join("site");
        let pkg = app.join("node_modules/.pnpm/pkg@1.0.0/node_modules/pkg");
        put(&app, ".next/BUILD_ID", b"build-1", 0o644);
        put(&app, "package.json", br#"{"name":"site"}"#, 0o644);
        put(&app, "node_modules/next/package.json", b"{}", 0o644);
        put(
            &app,
            "node_modules/.pnpm/dep@1.0.0/node_modules/dep/index.js",
            b"require('pkg');\n",
            0o644,
        );
        put(&pkg, &package_file(), b"module.exports = 1;\n", 0o644);
        put(dir.path(), "store/stored.bin", stored, 0o644);
        fs::hard_link(dir.path().join("store/stored.bin"), pkg.join("stored.bin")).expect("link");
        symlink(
            "../../pkg@1.0.0/node_modules/pkg",
            app.join("node_modules/.pnpm/dep@1.0.0/node_modules/pkg"),
        )
        .expect("link");
        symlink(
            ".pnpm/pkg@1.0.0/node_modules/pkg",
            app.join("node_modules/pkg"),
        )
        .expect("link");
        let roots = Roots::of_app(&app, app.join("node_modules"));
        (dir, roots)
    }

    #[test]
    fn every_link_points_at_an_earlier_file_and_never_at_a_left_out_path() {
        [app(), pnpm_app(b"stored")]
            .into_iter()
            .for_each(|(_dir, roots)| {
                let entries = entries(&packed(&roots));
                let links = entries.iter().enumerate().filter_map(|(at, entry)| {
                    entry.link.as_ref().map(|target| (at, &entry.path, target))
                });
                links.clone().for_each(|(at, path, target)| {
                    let first = entries[..at]
                        .iter()
                        .find(|first| first.path == *target)
                        .unwrap_or_else(|| panic!("{path} links to {target}, which comes later"));
                    assert!(first.link.is_none() && !first.directory, "{path}");
                    assert!(
                        !EXCLUDED.iter().any(|excluded| target.starts_with(excluded)),
                        "{path} links to {target}"
                    );
                });
                assert!(links.count() > 0);
            });

        let (_dir, roots) = app();
        let entries = entries(&packed(&roots));
        ["public/cached.txt", "node_modules/pkg/cached.js"]
            .into_iter()
            .for_each(|path| {
                let entry = entries.iter().find(|entry| entry.path == path).expect(path);
                assert_eq!(
                    (entry.link.as_deref(), entry.content.as_slice()),
                    (None, &b"cached"[..]),
                    "{path} shares its inode with a left-out cache, so it is stored whole"
                );
            });
    }

    #[test]
    fn a_file_reached_through_a_link_and_its_own_path_is_stored_once() {
        let (_dir, roots) = app();
        let archive = packed(&roots);
        let links: Vec<_> = entries(&archive)
            .into_iter()
            .filter_map(|entry| entry.link.map(|target| (entry.path, target, entry.content)))
            .collect();
        assert_eq!(
            links,
            [
                (
                    "node_modules/next/dist/bin/next".to_owned(),
                    "node_modules/.bin/next".to_owned(),
                    Vec::new()
                ),
                (
                    "node_modules/pkg/same.js".to_owned(),
                    long_file(),
                    Vec::new()
                ),
            ],
            "a link stores no bytes, and a target over 100 bytes is kept whole"
        );

        let unpacked = tempfile::tempdir().expect("dir");
        tar::Archive::new(GzDecoder::new(archive.as_slice()))
            .unpack(unpacked.path())
            .expect("unpacked");
        [
            ("node_modules/next/dist/bin/next", &b"#!/bin/sh\n"[..]),
            ("node_modules/.bin/next", b"#!/bin/sh\n"),
            ("node_modules/pkg/same.js", b"chunk"),
            (long_file().as_str(), b"chunk"),
        ]
        .into_iter()
        .for_each(|(path, content)| {
            assert_eq!(fs::read(unpacked.path().join(path)).expect(path), content);
        });
    }

    #[test]
    fn a_store_linked_package_reached_by_three_paths_is_packed_once() {
        let stored: Vec<u8> =
            std::iter::successors(Some(Sha256::digest(b"store").to_vec()), |digest| {
                Some(Sha256::digest(digest).to_vec())
            })
            .take(16384)
            .flatten()
            .collect();
        let (_dir, roots) = pnpm_app(&stored);
        let (_out, _, written) = written(&roots);

        let once = stored.len() as u64;
        assert!(
            (once..once + once / 4).contains(&written.size),
            "{} bytes packed for {once} bytes stored once",
            written.size
        );
        assert!((once..once + 1024).contains(&written.extracted_bytes));
    }

    #[test]
    fn the_runners_fixture_is_what_the_writer_packs() {
        let record = Record {
            cli_version: "0.34.0".into(),
            ..testing::record("site", "staging", &[])
        };
        let (_dir, roots) = pnpm_app(b"stored");
        let roots = roots.recording(&record).expect("recorded");
        assert_eq!(
            packed(&roots),
            include_bytes!("../../web-runner/tests/fixtures/web-bundle-links.tar.gz"),
            "web-runner/tests/fixtures/web-bundle-links.tar.gz is unpacked by the runner's tests"
        );
    }

    #[test]
    fn a_bundle_never_holds_a_build_or_bundler_cache_at_any_depth() {
        let (_dir, roots) = app();
        let ours = entries(&packed(&roots));
        let paths = paths(&ours);
        assert!(!paths.iter().any(|path| Path::new(path)
            .ancestors()
            .any(|path| EXCLUDED.iter().any(|excluded| path.ends_with(excluded)))));
        assert!(paths.contains(&"node_modules/pkg/cache/z"));
        assert!(paths.contains(&"node_modules/web/.next/server.js"));
        assert!(paths.contains(&"node_modules/web/node_modules"));
    }

    #[test]
    fn two_writes_of_one_tree_and_one_time_are_byte_identical() {
        let (_dir, roots) = app();
        let first = packed(&roots);
        assert_eq!(packed(&roots), first);
        assert_eq!(&first[4..8], [0u8; 4], "the gzip header carries no time");
        assert_eq!(first[3] & 0x08, 0, "nor a file name");
    }

    #[test]
    fn the_written_hash_size_and_counts_are_those_of_the_file() {
        let (_dir, roots) = app();
        let (_out, path, written) = written(&roots);
        let bytes = fs::read(&path).expect("archive");
        let entries = entries(&bytes);
        assert_eq!(
            written,
            Written {
                size: bytes.len() as u64,
                sha256: sha256_hex(&bytes),
                entries: entries.len() as u64,
                extracted_bytes: entries.iter().map(|entry| entry.content.len() as u64).sum(),
                left_out: Vec::new(),
            }
        );
    }

    #[test]
    fn a_link_is_followed_and_a_loop_or_dangling_link_is_left_out_and_named() {
        let (_dir, roots) = app();
        let ours = entries(&packed(&roots));
        let linked = ours
            .iter()
            .find(|entry| entry.path == "node_modules/linked/index.js")
            .expect("the linked directory's file");
        assert_eq!(linked.content, b"linked");

        symlink(".", roots.node_modules.join("loop")).expect("link");
        symlink("missing", roots.node_modules.join("gone")).expect("link");
        let (_out, path, written) = written(&roots);

        assert_eq!(written.left_out.len(), 2, "{:?}", written.left_out);
        assert!(written.left_out[0].starts_with("node_modules/gone is a link that leads nowhere ("));
        assert!(written.left_out[0].ends_with("), so it is left out"));
        assert_eq!(
            written.left_out[1],
            "node_modules/loop links to an ancestor of itself, so it is left out"
        );
        let paths = entries(&fs::read(path).expect("archive"))
            .into_iter()
            .map(|entry| entry.path)
            .collect::<Vec<_>>();
        assert_eq!(
            paths,
            entries(&packed(&app().1))
                .into_iter()
                .map(|entry| entry.path)
                .collect::<Vec<_>>(),
            "the rest of the tree is packed as before"
        );
    }

    #[test]
    fn a_socket_or_fifo_is_refused_with_its_path() {
        let (_dir, roots) = app();
        let socket = roots.node_modules.join("sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("socket");
        assert_eq!(
            refusal(&roots),
            "node_modules/sock is a socket, which a bundle cannot hold"
        );
        drop(listener);
        fs::remove_file(&socket).expect("removed");

        let status = Command::new("mkfifo")
            .arg(roots.public.as_ref().expect("public").join("pipe"))
            .status()
            .expect("mkfifo");
        assert!(status.success());
        assert_eq!(
            refusal(&roots),
            "public/pipe is a FIFO, which a bundle cannot hold"
        );
    }

    #[test]
    fn a_failed_write_leaves_no_file_and_keeps_the_one_there() {
        let (_dir, roots) = app();
        let out = tempfile::tempdir().expect("dir");
        let path = out.path().join("site.tar.gz");
        fs::write(&path, b"the earlier bundle").expect("file");
        let _listener = std::os::unix::net::UnixListener::bind(roots.node_modules.join("sock"))
            .expect("socket");

        assert_eq!(
            write(&roots, MTIME, &path)
                .expect_err("a socket")
                .to_string(),
            "node_modules/sock is a socket, which a bundle cannot hold"
        );

        assert_eq!(
            left_in(out.path()),
            ["site.tar.gz"],
            "no partial file is left"
        );
        assert_eq!(fs::read(&path).expect("file"), b"the earlier bundle");
    }

    #[test]
    fn a_tree_without_a_next_build_is_refused_before_anything_is_written() {
        let (_dir, roots) = app();
        fs::remove_dir_all(roots.node_modules.join("next")).expect("removed");
        assert_eq!(
            refusal(&roots),
            "node_modules/next is missing, and the runner starts only a Next.js build"
        );
        fs::remove_file(roots.next.join("BUILD_ID")).expect("removed");
        assert_eq!(
            refusal(&roots),
            ".next/BUILD_ID is missing, and the runner starts only a Next.js build"
        );
    }

    #[test]
    fn an_archive_above_the_upload_limit_is_refused_and_leaves_no_file() {
        assert_eq!(
            ARTIFACT_BODY_LIMIT,
            250 * 1024 * 1024,
            "the platform's upload limit, as the docs give it"
        );
        let (_dir, roots) = app();
        let noise: Vec<u8> = std::iter::successors(Some(sha256_hex(b"seed")), |hex| {
            Some(sha256_hex(hex.as_bytes()))
        })
        .take(4096)
        .flat_map(String::into_bytes)
        .collect();
        put(
            &roots.public.clone().expect("public"),
            "noise.bin",
            &noise,
            0o644,
        );
        let size = written(&roots).2.size;

        let out = tempfile::tempdir().expect("dir");
        let path = out.path().join("site.tar.gz");
        let refused = write_within(&roots, MTIME, size - 1, &path).expect_err("too large");

        assert_eq!(
            refused.to_string(),
            format!(
                "it is larger than the {} bytes the platform takes in one bundle",
                size - 1
            )
        );
        assert!(left_in(out.path()).is_empty());
        write_within(&roots, MTIME, size, &path).expect("exactly at the limit");
    }

    #[test]
    fn source_date_epoch_sets_every_entrys_time_and_a_malformed_one_is_refused() {
        let started = UNIX_EPOCH + std::time::Duration::from_secs(MTIME + 30);
        assert_eq!(entry_time_of(None, started).expect("now"), MTIME + 30);
        assert_eq!(
            entry_time_of(Some("1762646400".into()), started).expect("set"),
            MTIME
        );
        assert_eq!(entry_time_of(Some("0".into()), started).expect("set"), 0);
        [
            "",
            "-1",
            "+5",
            "1.5",
            " 7",
            "soon",
            "99999999999999999999999",
        ]
        .into_iter()
        .for_each(|malformed| {
            assert_eq!(
                entry_time_of(Some(malformed.into()), started)
                    .expect_err(malformed)
                    .to_string(),
                format!(
                    "SOURCE_DATE_EPOCH is {malformed:?}, and it must be a non-negative whole \
                         number of seconds"
                )
            );
        });
    }

    #[test]
    fn a_file_that_shrinks_while_it_is_packed_is_refused() {
        let mut read = Vec::new();
        let shrunk = Exactly(io::Cursor::new(b"abc").take(5)).read_to_end(&mut read);
        assert_eq!(
            shrunk.expect_err("shorter than its header").kind(),
            io::ErrorKind::UnexpectedEof
        );
        let mut read = Vec::new();
        Exactly(io::Cursor::new(b"abcdef").take(5))
            .read_to_end(&mut read)
            .expect("as long as its header, or longer");
        assert_eq!(read, b"abcde");
    }
}
