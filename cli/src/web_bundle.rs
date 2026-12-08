use cufflink_types::ARTIFACT_BODY_LIMIT;
use flate2::{write::GzEncoder, Compression, GzBuilder};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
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

pub(crate) const SOURCE_DATE_EPOCH: &str = "SOURCE_DATE_EPOCH";

/// `next start` writes its incremental cache under `.next`, and a write
/// through one hard link changes every path to it, so files there are
/// linked only when their paths resolve, through symbolic links, to one
/// real path, never for sharing their content.
const WRITTEN_AT_RUN_TIME: &str = ".next";

pub(crate) struct Roots {
    next: PathBuf,
    node_modules: PathBuf,
    package_json: PathBuf,
    public: Option<PathBuf>,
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

    /// Refuses a bundle path the archive would pack: the bundle would be
    /// packed into itself, or an older one at that path into the new one.
    pub(crate) fn outside(&self, path: &Path) -> eyre::Result<()> {
        let absolute = std::path::absolute(path)?;
        let written = absolute
            .parent()
            .map(resolved)
            .zip(absolute.file_name())
            .map_or_else(|| absolute.clone(), |(dir, name)| dir.join(name));
        self.named()
            .find(|(_, root)| written.starts_with(resolved(root)))
            .map_or(Ok(()), |(name, _)| {
                Err(eyre::eyre!(
                    "it would be written into {name}, which the bundle packs: write it elsewhere"
                ))
            })
    }

    fn next_build_present(&self) -> eyre::Result<()> {
        [
            (self.next.join("BUILD_ID"), BUILD_ID),
            (
                self.node_modules.join(REQUIRED_PACKAGE),
                "node_modules/next",
            ),
        ]
        .into_iter()
        .find(|(path, _)| !path.exists())
        .map_or(Ok(()), |(_, name)| Err(not_a_next_build(name)))
    }
}

fn resolved(path: &Path) -> PathBuf {
    path.ancestors()
        .find_map(|ancestor| {
            fs::canonicalize(ancestor)
                .ok()
                .zip(path.strip_prefix(ancestor).ok())
        })
        .map_or_else(|| path.to_path_buf(), |(real, rest)| real.join(rest))
}

const BUILD_ID: &str = ".next/BUILD_ID";

fn not_a_next_build(missing: &str) -> eyre::Report {
    eyre::eyre!("{missing} is missing, and the runner starts only a Next.js build")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Written {
    pub(crate) size: u64,
    pub(crate) sha256: String,
    pub(crate) entries: u64,
    pub(crate) extracted_bytes: u64,
    pub(crate) left_out: Vec<String>,
}

/// The one modification time every entry carries. Not zero: `next start`
/// serves `public/` with weak ETags made of size and mtime, so a fixed time
/// would keep a changed file's stale validators.
pub(crate) fn entry_time(epoch: Option<OsString>, started: SystemTime) -> eyre::Result<u64> {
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

pub(crate) fn pack(roots: &Roots, mtime: u64, sink: impl Write) -> eyre::Result<Written> {
    pack_within(roots, mtime, ARTIFACT_BODY_LIMIT as u64, sink)
}

fn pack_within(roots: &Roots, mtime: u64, limit: u64, sink: impl Write) -> eyre::Result<Written> {
    roots.next_build_present()?;
    let mut packer = Packer::new(sink, mtime, limit);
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
    digests: HashMap<PathBuf, [u8; 32]>,
    packed: HashMap<Packed, PathBuf>,
    left_out: Vec<String>,
}

#[derive(PartialEq, Eq, Hash)]
enum Packed {
    File(PathBuf),
    Content([u8; 32], u32),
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
    fn new(sink: W, mtime: u64, limit: u64) -> Self {
        let gzip = GzBuilder::new().mtime(0).write(
            Tally {
                sink,
                hasher: Sha256::new(),
                size: 0,
                limit,
            },
            Compression::default(),
        );
        Packer {
            tar: tar::Builder::new(gzip),
            mtime,
            entries: 0,
            extracted_bytes: 0,
            digests: HashMap::new(),
            packed: HashMap::new(),
            left_out: Vec::new(),
        }
    }

    fn entry(
        &mut self,
        name: &Path,
        source: &Path,
        ancestors: Option<&Ancestor<'_>>,
    ) -> eyre::Result<()> {
        let found = fs::symlink_metadata(source).map_err(|e| failed(name, e))?;
        let linked = found.is_symlink();
        let metadata = match linked.then(|| fs::metadata(source)) {
            None => found,
            Some(Ok(metadata)) => metadata,
            Some(Err(e)) if leads_nowhere(&e) => {
                self.leave_out(name, format!("is a link that leads nowhere ({e})"));
                return Ok(());
            }
            Some(Err(e)) => return Err(failed(name, e)),
        };
        let real = match ancestors.zip(source.file_name()) {
            Some((parent, child)) if !linked => parent.path.join(child),
            _ => fs::canonicalize(source).map_err(|e| failed(name, e))?,
        };
        let kind = metadata.file_type();
        if kind.is_dir() {
            self.directory(name, source, real, ancestors)
        } else if kind.is_file() {
            self.file(name, source, real, &metadata)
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
        path: PathBuf,
        ancestors: Option<&Ancestor<'_>>,
    ) -> eyre::Result<()> {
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

    fn file(
        &mut self,
        name: &Path,
        source: &Path,
        real: PathBuf,
        metadata: &fs::Metadata,
    ) -> eyre::Result<()> {
        let mode = if metadata.permissions().mode() & 0o111 == 0 {
            0o644
        } else {
            0o755
        };
        let shared = !name.starts_with(WRITTEN_AT_RUN_TIME) && metadata.len() > 0;
        let packed = if shared {
            Packed::Content(self.digest(name, source, real)?, mode)
        } else {
            Packed::File(real)
        };
        if let Some(first) = self.packed.get(&packed).cloned() {
            let mut header = self.header(EntryType::Link, mode, 0);
            let appended = self.tar.append_link(&mut header, name, first);
            return self.counted(name, appended);
        }
        let size = metadata.len();
        let read = Exactly(
            fs::File::open(source)
                .map_err(|e| failed(name, e))?
                .take(size),
        );
        match &packed {
            Packed::Content(digest, _) => {
                let mut read = Hashed {
                    read,
                    hasher: Sha256::new(),
                };
                self.append(name, EntryType::Regular, mode, size, &mut read)?;
                if <[u8; 32]>::from(read.hasher.finalize()) != *digest {
                    eyre::bail!("{} changed while it was packed", name.display());
                }
            }
            Packed::File(_) => self.append(name, EntryType::Regular, mode, size, read)?,
        }
        self.extracted_bytes += size;
        self.packed.insert(packed, name.to_path_buf());
        Ok(())
    }

    fn digest(&mut self, name: &Path, source: &Path, real: PathBuf) -> eyre::Result<[u8; 32]> {
        if let Some(digest) = self.digests.get(&real) {
            return Ok(*digest);
        }
        let mut hasher = Sha256::new();
        fs::File::open(source)
            .and_then(|mut file| io::copy(&mut file, &mut hasher))
            .map_err(|e| failed(name, e))?;
        let digest = hasher.finalize().into();
        self.digests.insert(real, digest);
        Ok(digest)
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

fn leads_nowhere(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(libc::ELOOP)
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

struct Hashed<R> {
    read: R,
    hasher: Sha256,
}

impl<R: Read> Read for Hashed<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.read.read(buf)?;
        self.hasher.update(&buf[..read]);
        Ok(read)
    }
}

struct Exactly<R>(io::Take<R>);

impl<R: Read> Read for Exactly<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.0.read(buf)? {
            0 if buf.is_empty() => Ok(0),
            0 if self.0.limit() > 0 => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "it shrank while it was packed",
            )),
            0 => match self.0.get_mut().read(&mut [0])? {
                0 => Ok(0),
                _ => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "it grew while it was packed",
                )),
            },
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

    fn written(roots: &Roots) -> (Vec<u8>, Written) {
        let mut archive = Vec::new();
        let written = pack(roots, MTIME, &mut archive).expect("packed");
        (archive, written)
    }

    fn link(entries: &[Entry], path: &str) -> Option<String> {
        entries
            .iter()
            .find(|entry| entry.path == path)
            .expect(path)
            .link
            .clone()
    }

    fn packed(roots: &Roots) -> Vec<u8> {
        written(roots).0
    }

    fn paths(entries: &[Entry]) -> Vec<&str> {
        entries.iter().map(|entry| entry.path.as_str()).collect()
    }

    fn refusal(roots: &Roots) -> String {
        pack(roots, MTIME, &mut Vec::new())
            .expect_err("refused")
            .to_string()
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
                        !Path::new(target)
                            .ancestors()
                            .any(|path| EXCLUDED.iter().any(|excluded| path.ends_with(excluded))),
                        "{path} links to {target}"
                    );
                });
                assert!(links.count() > 0);
            });

        let (_dir, roots) = app();
        let entries = entries(&packed(&roots));
        let entry = |path: &str| entries.iter().find(|entry| entry.path == path).expect(path);
        assert_eq!(
            (
                entry("node_modules/pkg/cached.js").link.as_deref(),
                entry("node_modules/pkg/cached.js").content.as_slice()
            ),
            (None, &b"cached"[..]),
            "a file that shares its inode with a left-out cache is stored whole"
        );
        assert_eq!(
            entry("public/cached.txt").link.as_deref(),
            Some("node_modules/pkg/cached.js")
        );
    }

    #[test]
    fn a_file_is_stored_once_for_its_content_and_mode_outside_the_build() {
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
                    "public/cached.txt".to_owned(),
                    "node_modules/pkg/cached.js".to_owned(),
                    Vec::new()
                ),
            ],
            "a link stores no bytes; node_modules/pkg/same.js shares its content with a file of \
             .next, which is never a link's target"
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
    fn a_package_reached_through_pnpm_links_from_three_paths_is_packed_once() {
        let stored: Vec<u8> =
            std::iter::successors(Some(Sha256::digest(b"store").to_vec()), |digest| {
                Some(Sha256::digest(digest).to_vec())
            })
            .take(16384)
            .flatten()
            .collect();
        let (_dir, roots) = pnpm_app(&stored);
        let (_, written) = written(&roots);

        let once = stored.len() as u64;
        assert!(
            (once..once + once / 4).contains(&written.size),
            "{} bytes packed for {once} bytes stored once",
            written.size
        );
        assert!((once..once + 1024).contains(&written.extracted_bytes));
    }

    #[test]
    fn the_runners_fixture_holds_the_tar_stream_the_writer_packs() {
        let record = Record {
            cli_version: "0.34.0".into(),
            ..testing::record("site", "staging", &[])
        };
        let tar_stream = |archive: &[u8]| {
            let mut stream = Vec::new();
            GzDecoder::new(archive)
                .read_to_end(&mut stream)
                .expect("gzip");
            stream
        };
        let (_dir, roots) = pnpm_app(b"stored");
        let roots = roots.recording(&record).expect("recorded");
        assert_eq!(
            tar_stream(&packed(&roots)),
            tar_stream(include_bytes!(
                "../../web-runner/tests/fixtures/web-bundle-links.tar.gz"
            )),
            "web-runner/tests/fixtures/web-bundle-links.tar.gz is unpacked by the runner's tests"
        );
    }

    #[test]
    fn a_file_packs_the_same_whether_it_is_a_hard_link_a_copy_or_a_symbolic_link() {
        let packed_with = |share: fn(&Path, &Path) -> io::Result<()>| {
            let (dir, roots) = pnpm_app(b"stored");
            let dep = roots.node_modules.join(".pnpm/dep@1.0.0/node_modules/dep");
            share(
                &dir.path().join("store/stored.bin"),
                &dep.join("stored.bin"),
            )
            .expect("shared");
            packed(&roots)
        };
        let linked = packed_with(|from, to| fs::hard_link(from, to));
        assert_eq!(
            linked,
            packed_with(|from, to| fs::copy(from, to).map(drop)),
            "a store's hard links between two packages change no byte"
        );
        assert_eq!(linked, packed_with(|from, to| symlink(from, to)));
        let entries = entries(&linked);
        let stored: Vec<_> = entries
            .iter()
            .filter(|entry| entry.path.ends_with("/stored.bin"))
            .map(|entry| (entry.path.as_str(), entry.link.as_deref()))
            .collect();
        let first = "node_modules/.pnpm/dep@1.0.0/node_modules/dep/stored.bin";
        assert_eq!(
            stored,
            [
                (first, None),
                (
                    "node_modules/.pnpm/dep@1.0.0/node_modules/pkg/stored.bin",
                    Some(first)
                ),
                (
                    "node_modules/.pnpm/pkg@1.0.0/node_modules/pkg/stored.bin",
                    Some(first)
                ),
                ("node_modules/pkg/stored.bin", Some(first)),
            ],
            "identical content at four real paths is one file and three links to it"
        );
    }

    #[test]
    fn content_is_shared_only_between_files_of_one_mode_and_never_in_the_build() {
        let (_dir, roots) = app();
        put(&roots.node_modules, "tool/run", b"#!/bin/sh\n", 0o644);
        put(&roots.next, "server/twin.js", b"page", 0o644);
        let entries = entries(&packed(&roots));
        assert_eq!(
            link(&entries, "node_modules/tool/run"),
            None,
            "another mode is another file"
        );
        assert_eq!(
            link(&entries, ".next/server/twin.js"),
            None,
            "the build's files are never shared"
        );
    }

    #[test]
    fn empty_files_are_shared_only_between_paths_to_one_real_path() {
        let (_dir, roots) = app();
        put(&roots.node_modules, "one/empty", b"", 0o644);
        put(&roots.node_modules, "two/empty", b"", 0o644);
        symlink(
            roots.node_modules.join("one/empty"),
            roots.node_modules.join("one/linked"),
        )
        .expect("symlink");
        let entries = entries(&packed(&roots));
        assert_eq!(link(&entries, "node_modules/one/empty"), None);
        assert_eq!(
            link(&entries, "node_modules/two/empty"),
            None,
            "two empty files stay two files"
        );
        assert_eq!(
            link(&entries, "node_modules/one/linked").as_deref(),
            Some("node_modules/one/empty")
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_name_that_is_not_utf8_is_packed_byte_for_byte() {
        use std::os::unix::ffi::OsStrExt;
        let (_dir, roots) = app();
        let name = std::ffi::OsStr::from_bytes(b"caf\xe9.txt");
        fs::write(roots.public.as_ref().expect("public").join(name), b"menu").expect("file");

        let archive = packed(&roots);
        let found = tar::Archive::new(GzDecoder::new(archive.as_slice()))
            .entries()
            .expect("entries")
            .map(|entry| entry.expect("entry"))
            .find(|entry| entry.path_bytes().as_ref() == b"public/caf\xe9.txt")
            .map(|mut entry| {
                let mut content = Vec::new();
                entry.read_to_end(&mut content).expect("content");
                content
            });
        assert_eq!(found.as_deref(), Some(&b"menu"[..]));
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
        let (bytes, written) = written(&roots);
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
        let (archive, written) = written(&roots);

        assert_eq!(written.left_out.len(), 2, "{:?}", written.left_out);
        assert!(written.left_out[0].starts_with("node_modules/gone is a link that leads nowhere ("));
        assert!(written.left_out[0].ends_with("), so it is left out"));
        assert_eq!(
            written.left_out[1],
            "node_modules/loop links to an ancestor of itself, so it is left out"
        );
        let paths = entries(&archive)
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
    fn a_tree_without_a_next_build_is_refused_before_anything_is_written() {
        let (_dir, roots) = app();
        let refused_unwritten = |roots: &Roots| {
            let mut archive = Vec::new();
            let refused = pack(roots, MTIME, &mut archive).expect_err("refused");
            assert!(archive.is_empty(), "nothing is written before the check");
            refused.to_string()
        };
        fs::remove_dir_all(roots.node_modules.join("next")).expect("removed");
        assert_eq!(
            refused_unwritten(&roots),
            "node_modules/next is missing, and the runner starts only a Next.js build"
        );
        fs::remove_file(roots.next.join("BUILD_ID")).expect("removed");
        assert_eq!(
            refused_unwritten(&roots),
            ".next/BUILD_ID is missing, and the runner starts only a Next.js build"
        );
    }

    #[test]
    fn a_bundle_path_the_archive_would_pack_is_refused() {
        let (dir, roots) = app();
        let app = dir.path().join("site");
        let refused = |path: &Path| roots.outside(path).expect_err("refused").to_string();
        for (path, root) in [
            (app.join("public/site.bundle"), "public"),
            (app.join(".next/out/site.bundle"), ".next"),
            (app.join("node_modules/site.bundle"), "node_modules"),
            (app.join("package.json"), "package.json"),
            (app.join("public/../public/site.bundle"), "public"),
            (app.join("public/new/site.bundle"), "public"),
        ] {
            assert_eq!(
                refused(&path),
                format!(
                    "it would be written into {root}, which the bundle packs: write it elsewhere"
                )
            );
        }
        let linked = dir.path().join("linked-public");
        symlink(app.join("public"), &linked).expect("link");
        assert!(refused(&linked.join("site.bundle")).contains("into public"));

        assert!(roots.outside(&app.join("out/site.bundle")).is_ok());
        assert!(roots.outside(&app.join("site.bundle")).is_ok());
        assert!(roots.outside(&app.join("publicity.bundle")).is_ok());
    }

    #[test]
    fn an_archive_above_the_upload_limit_is_refused() {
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
        let size = written(&roots).1.size;

        let refused = pack_within(&roots, MTIME, size - 1, &mut Vec::new()).expect_err("too large");

        assert_eq!(
            refused.to_string(),
            format!(
                "it is larger than the {} bytes the platform takes in one bundle",
                size - 1
            )
        );
        pack_within(&roots, MTIME, size, &mut Vec::new()).expect("exactly at the limit");
    }

    #[test]
    fn source_date_epoch_sets_every_entrys_time_and_a_malformed_one_is_refused() {
        let started = UNIX_EPOCH + std::time::Duration::from_secs(MTIME + 30);
        assert_eq!(entry_time(None, started).expect("now"), MTIME + 30);
        assert_eq!(
            entry_time(Some("1762646400".into()), started).expect("set"),
            MTIME
        );
        assert_eq!(entry_time(Some("0".into()), started).expect("set"), 0);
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
                entry_time(Some(malformed.into()), started)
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
    fn a_file_that_changes_after_its_content_is_read_is_refused() {
        let dir = TempDir::new().expect("tempdir");
        let file = dir.path().join("shared.js");
        fs::write(&file, b"after").expect("write");
        let mut packer = Packer::new(Vec::new(), MTIME, u64::MAX);
        packer.digests.insert(
            fs::canonicalize(&file).expect("real path"),
            Sha256::digest(b"first").into(),
        );
        let err = packer
            .entry(Path::new("node_modules/shared.js"), &file, None)
            .expect_err("bytes that are not the content it was keyed on");
        assert_eq!(
            err.to_string(),
            "node_modules/shared.js changed while it was packed"
        );
    }

    #[test]
    fn a_file_that_grows_after_it_is_found_is_refused_in_the_build_too() {
        let dir = TempDir::new().expect("tempdir");
        let file = dir.path().join("x");
        fs::write(&file, b"ab").expect("write");
        let found = fs::metadata(&file).expect("metadata");
        fs::OpenOptions::new()
            .append(true)
            .open(&file)
            .and_then(|mut opened| opened.write_all(b"c"))
            .expect("append");
        let err = Packer::new(Vec::new(), MTIME, u64::MAX)
            .file(Path::new(".next/x"), &file, file.clone(), &found)
            .expect_err("longer than its header");
        assert_eq!(err.to_string(), ".next/x: it grew while it was packed");
    }

    #[test]
    fn a_link_that_cannot_be_read_is_refused_not_left_out() {
        let (dir, roots) = app();
        let locked = dir.path().join("locked");
        put(&locked, "secret.js", b"kept", 0o644);
        symlink(
            locked.join("secret.js"),
            roots.node_modules.join("pkg/secret.js"),
        )
        .expect("symlink");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).expect("lock");
        let readable = fs::metadata(locked.join("secret.js")).is_ok();
        let packed = pack(&roots, MTIME, io::sink());
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).expect("unlock");
        if readable {
            let _ = writeln!(
                io::stderr(),
                "skipped a_link_that_cannot_be_read_is_refused_not_left_out: this user reads a \
                 directory of mode 000 (root, or CAP_DAC_OVERRIDE), so no read is denied"
            );
            return;
        }
        let err = packed.expect_err("a link that cannot be read");
        assert!(
            err.to_string()
                .starts_with("node_modules/pkg/secret.js: Permission denied"),
            "{err}"
        );
    }

    #[test]
    fn a_file_that_shrinks_or_grows_while_it_is_packed_is_refused() {
        let read = |bytes: &[u8]| {
            let mut read = Vec::new();
            Exactly(io::Cursor::new(bytes).take(5))
                .read_to_end(&mut read)
                .map(|_| read)
        };
        assert_eq!(
            read(b"abc").expect_err("shorter than its header").kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            read(b"abcdef")
                .expect_err("longer than its header")
                .to_string(),
            "it grew while it was packed"
        );
        assert_eq!(read(b"abcde").expect("as long as its header"), b"abcde");
    }
}
