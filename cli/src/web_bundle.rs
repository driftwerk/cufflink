use crate::bundle::write_whole;
use flate2::{write::GzEncoder, Compression, GzBuilder};
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tar::{EntryType, Header};

mod record;
mod sources;

pub(crate) use record::{is_archive, Record};
pub(crate) use sources::{
    build_values, of_sources, outside_web, App, PlatformConfig, Purpose, Sources,
};
pub use sources::{SkippedScripts, WebScript};

pub(crate) const REQUIRED_PACKAGE: &str = "next";

pub(crate) const UPLOAD_LIMIT: u64 = 250 * 1024 * 1024;

const EXCLUDED: [&str; 2] = [".next/cache", "node_modules/.cache"];

const SOURCE_DATE_EPOCH: &str = "SOURCE_DATE_EPOCH";

pub(crate) struct Roots {
    pub next: PathBuf,
    pub node_modules: PathBuf,
    pub package_json: PathBuf,
    pub public: Option<PathBuf>,
}

impl Roots {
    pub(crate) fn of_app(app: &Path, node_modules: PathBuf) -> Self {
        Self {
            next: app.join(".next"),
            node_modules,
            package_json: app.join("package.json"),
            public: Some(app.join("public")).filter(|public| public.exists()),
        }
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

pub(crate) fn write(roots: &Roots, record: &Record, path: &Path) -> eyre::Result<Written> {
    write_within(roots, record, UPLOAD_LIMIT, path)
}

fn write_within(
    roots: &Roots,
    record: &Record,
    limit: u64,
    path: &Path,
) -> eyre::Result<Written> {
    roots.next_build_present()?;
    let encoded = record.encoded()?;
    write_whole(path, |file| pack(roots, &encoded, record.mtime, limit, file))
}

/// The record is the first entry, so a reader finds it in the archive's
/// first bytes without reading the rest.
fn pack(
    roots: &Roots,
    record: &[u8],
    mtime: u64,
    limit: u64,
    sink: impl Write,
) -> eyre::Result<Written> {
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
    };
    let record_size = record.len() as u64;
    packer.append(
        Path::new(record::RECORD),
        EntryType::Regular,
        0o644,
        record_size,
        record,
    )?;
    packer.extracted_bytes += record_size;
    roots
        .named()
        .try_for_each(|(name, path)| packer.entry(Path::new(name), path, None))?;
    let Packer {
        tar,
        entries,
        extracted_bytes,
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
    })
}

struct Packer<W: Write> {
    tar: tar::Builder<GzEncoder<Tally<W>>>,
    mtime: u64,
    entries: u64,
    extracted_bytes: u64,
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
        let metadata = fs::metadata(source).map_err(|e| {
            match fs::symlink_metadata(source).map(|link| link.file_type().is_symlink()) {
                Ok(true) => eyre::eyre!("{} is a link that leads nowhere ({e})", name.display()),
                _ => failed(name, e),
            }
        })?;
        let kind = metadata.file_type();
        if kind.is_dir() {
            self.directory(name, source, ancestors)
        } else if kind.is_file() {
            self.file(name, source, &metadata)
        } else {
            eyre::bail!(
                "{} is a {}, and a bundle holds only directories and regular files",
                name.display(),
                special(&kind)
            )
        }
    }

    fn directory(
        &mut self,
        name: &Path,
        source: &Path,
        ancestors: Option<&Ancestor<'_>>,
    ) -> eyre::Result<()> {
        let path = fs::canonicalize(source).map_err(|e| failed(name, e))?;
        if ancestors.is_some_and(|ancestors| ancestors.holds(&path)) {
            eyre::bail!("{} links to an ancestor of itself", name.display());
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
            .filter(|(name, _)| !EXCLUDED.iter().any(|excluded| name == Path::new(excluded)))
            .try_for_each(|(name, source)| self.entry(&name, &source, Some(&here)))
    }

    fn file(&mut self, name: &Path, source: &Path, metadata: &fs::Metadata) -> eyre::Result<()> {
        let size = metadata.len();
        let mode = if metadata.permissions().mode() & 0o111 == 0 {
            0o644
        } else {
            0o755
        };
        let file = fs::File::open(source).map_err(|e| failed(name, e))?;
        self.append(
            name,
            EntryType::Regular,
            mode,
            size,
            Exactly(file.take(size)),
        )?;
        self.extracted_bytes += size;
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
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_mode(mode);
        header.set_size(size);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(self.mtime);
        self.tar
            .append_data(&mut header, name, data)
            .map_err(|e| failed(name, e))?;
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
