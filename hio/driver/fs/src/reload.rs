//! Asynchronous metadata-fingerprinted file hot-reloading with bounded reads,
//! last-known-good (LKG) retention, and failed-content warning deduplication.

use alloc::{rc::Rc, vec::Vec};
use core::{array::from_fn, future::Future, result::Result as CoreResult};
#[cfg(feature = "std")]
use std::io::Error as StdIoError;

use hio_trait::{ErrorKind, FileStat, FsDriver, IoError, PathView};
use thiserror::Error as ThisError;

use crate::{File, buf_io::retry_buf, op::PathArg};

/// Single read chunk when streaming a reloaded file into memory.
const READ_CHUNK: usize = 64 * 1024;
/// Upper preallocation cap before chunked growth up to `max_bytes`.
const MAX_BOUNDED_ALLOC: usize = 8 * 1024 * 1024;

const ALT_OFFSET: u64 = 0x9e37_79b9_7f4a_7c15;

/// Metadata fingerprint `(mtime_ns, ino, size)` used to avoid unnecessary reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct FileFingerprint {
  /// Modification time in nanoseconds since the Unix epoch.
  pub mtime_ns: i64,
  /// Stable inode or volume object identifier.
  pub ino: u64,
  /// Logical size in bytes.
  pub size: u64,
}

impl FileFingerprint {
  /// Builds a fingerprint from [`FileStat`].
  #[must_use]
  #[inline]
  pub const fn from_stat(stat: &FileStat) -> Self {
    Self {
      mtime_ns: stat.mtime_ns,
      ino: stat.ino,
      size: stat.size,
    }
  }
}

/// 128-bit content digest across one or more reloaded byte slices, used to
/// suppress repeated warnings when invalid content stays unchanged on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct ContentDigest {
  /// Total byte count across all slices.
  pub total_len: usize,
  /// Primary 64-bit hash lane.
  pub h1: u64,
  /// Secondary 64-bit hash lane with length mixing.
  pub h2: u64,
}

impl ContentDigest {
  /// Computes a deterministic digest over `parts`.
  #[must_use]
  pub fn from_slices(parts: &[&[u8]]) -> Self {
    let mut h1 = ihash::FNV1A64_OFFSET;
    let mut h2 = ALT_OFFSET;
    let mut total_len = 0_usize;
    for part in parts {
      total_len = total_len.saturating_add(part.len());
      let len_bytes = (part.len() as u64).to_le_bytes();
      h1 = ihash::fnv1a64_update(h1, &len_bytes);
      for b in len_bytes {
        h2 = h2.rotate_left(7) ^ u64::from(b).wrapping_mul(0x9e37_79b9_7f4a_7c15);
      }
      h1 = ihash::fnv1a64_update(h1, part);
      for &b in *part {
        h2 = h2.rotate_left(13) ^ u64::from(b).wrapping_add(0x517c_c1b7_2722_0a95);
        h2 = h2.wrapping_mul(0xbf58_476d_1ce4_e5b9);
      }
    }
    Self { total_len, h1, h2 }
  }
}

/// Failure encountered before caller parsing while reloading files.
#[derive(Debug, ThisError)]
pub enum ReloadErr {
  /// Underlying metadata or file read failure.
  #[error(transparent)]
  Io(#[from] IoError),
  /// File size or read byte count exceeded the configured `max_bytes` bound.
  #[error("file size {size} exceeds max_bytes limit {max_bytes}")]
  TooLarge {
    /// Reported size or bytes read before aborting.
    size: u64,
    /// Configured maximum allowed bytes per file.
    max_bytes: usize,
  },
}

impl ReloadErr {
  /// Generic I/O failure marker for adapter hooks outside `FsDriver`.
  #[must_use]
  #[inline]
  pub const fn other_io() -> Self {
    Self::Io(IoError::new(ErrorKind::Other))
  }
}

#[cfg(feature = "std")]
impl From<StdIoError> for ReloadErr {
  #[inline]
  fn from(err: StdIoError) -> Self {
    Self::Io(err.into())
  }
}

/// Outcome of one [`FileReloader`] poll round when no I/O or size limit error occurs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadOutcome<'a, T, E> {
  /// Metadata fingerprints matched the active LKG state; zero file reads occurred.
  Unchanged,
  /// New content passed validation and updated LKG.
  Reloaded(&'a T),
  /// Validation failed while preserving LKG. `first_for_digest` is `true` only on
  /// the first failure for this failed payload digest so callers avoid log storms.
  Rejected {
    /// Validation error from the parser when the file was re-read, or `None` when
    /// metadata matched an already-rejected payload.
    err: Option<E>,
    /// Whether this failed content digest has not been warned about yet.
    first_for_digest: bool,
  },
}

/// Reads `path` asynchronously up to `max_bytes`, failing explicitly without OOM
/// if metadata or stream growth exceeds `max_bytes`.
///
/// The chunk buffer is allocated once and reused for every read of the file,
/// and the metadata fingerprint is re-checked after the last read so a torn
/// snapshot from a non-atomic replacement never reports the pre-read
/// fingerprint.
pub(crate) async fn read_bounded_with_stat<D: FsDriver>(
  driver: &Rc<D>,
  path: PathView<'_>,
  max_bytes: usize,
) -> CoreResult<(FileFingerprint, Vec<u8>), ReloadErr> {
  // In the hosted build `PathArg` requires `AsRef<Path>`, so convert the byte
  // view to an owned path; the bare-metal build accepts `PathView` directly.
  #[cfg(feature = "std")]
  let file = File::open(Rc::clone(driver), path.to_path_buf()).await?;
  #[cfg(not(feature = "std"))]
  let file = File::open(Rc::clone(driver), path).await?;
  let stat = file.stat().await?;
  if stat.size > max_bytes as u64 {
    return Err(ReloadErr::TooLarge {
      size: stat.size,
      max_bytes,
    });
  }
  let limit = max_bytes.min(MAX_BOUNDED_ALLOC);
  let hint = usize::try_from(stat.size).unwrap_or(limit).min(limit);
  let mut out = Vec::new();
  if hint > 0 {
    out
      .try_reserve_exact(hint)
      .map_err(|_| IoError::new(ErrorKind::OutOfMemory))?;
  }
  // One staging chunk serves every read of this file, so a load spanning many
  // chunks allocates its chunk memory once instead of once per chunk.
  let chunk_cap = max_bytes.saturating_add(1).min(READ_CHUNK);
  let mut chunk = Vec::new();
  chunk
    .try_reserve_exact(chunk_cap)
    .map_err(|_| IoError::new(ErrorKind::OutOfMemory))?;
  let mut off = 0_u64;
  loop {
    let (res, back) = retry_buf(async |buf| file.read_at(buf, off).await, chunk).await;
    match res {
      Ok(0) => {
        let fp = FileFingerprint::from_stat(&stat);
        // A non-atomic replacement during the read would mix both versions into
        // `out`; publishing that payload under the pre-read fingerprint is torn.
        if FileFingerprint::from_stat(&file.stat().await?) != fp {
          return Err(ReloadErr::Io(IoError::new(ErrorKind::InvalidData)));
        }
        return Ok((fp, out));
      }
      Ok(n) => {
        if n > back.len() {
          // A completion reporting more bytes than the buffer holds must fail
          // explicitly instead of silently truncating the payload.
          return Err(ReloadErr::Io(IoError::new(ErrorKind::InvalidData)));
        }
        let total = out.len().saturating_add(n);
        if total > max_bytes {
          return Err(ReloadErr::TooLarge {
            size: total as u64,
            max_bytes,
          });
        }
        out
          .try_reserve(n)
          .map_err(|_| IoError::new(ErrorKind::OutOfMemory))?;
        out.extend_from_slice(&back[..n]);
        off = off.saturating_add(n as u64);
        chunk = back;
      }
      Err(err) => return Err(ReloadErr::Io(err)),
    }
  }
}

/// Async file hot-reloader with `(mtime, inode, size)` fingerprinting, bounded
/// reading, failed-digest warning suppression, and last-known-good retention.
pub struct FileReloader<T, const N: usize = 1> {
  max_bytes: usize,
  lkg: Option<T>,
  loaded_fps: Option<[FileFingerprint; N]>,
  rejected_fps: Option<[FileFingerprint; N]>,
  rejected_digest: Option<ContentDigest>,
}

impl<T, const N: usize> FileReloader<T, N> {
  /// Creates a reloader enforcing `max_bytes` per watched file.
  #[must_use]
  pub const fn new(max_bytes: usize) -> Self {
    Self {
      max_bytes,
      lkg: None,
      loaded_fps: None,
      rejected_fps: None,
      rejected_digest: None,
    }
  }

  /// Creates a reloader seeded with an initial last-known-good value.
  #[must_use]
  pub const fn with_lkg(max_bytes: usize, initial_lkg: T) -> Self {
    Self {
      max_bytes,
      lkg: Some(initial_lkg),
      loaded_fps: None,
      rejected_fps: None,
      rejected_digest: None,
    }
  }

  /// Configured per-file read limit in bytes.
  #[must_use]
  #[inline]
  pub const fn max_bytes(&self) -> usize {
    self.max_bytes
  }

  /// Returns the most recently validated LKG value, if present.
  #[must_use]
  #[inline]
  pub const fn lkg(&self) -> Option<&T> {
    self.lkg.as_ref()
  }

  /// Fingerprints of the active LKG snapshot, if loaded.
  #[must_use]
  #[inline]
  pub const fn loaded_fingerprints(&self) -> Option<&[FileFingerprint; N]> {
    self.loaded_fps.as_ref()
  }

  /// Polls `paths` using `driver` (`FsDriver`), skipping reads when metadata is unchanged
  /// and preserving LKG + deduplicating failure warnings when parsing rejects new content.
  pub async fn reload_all<D, A, P, E>(
    &mut self,
    driver: &Rc<D>,
    paths: &[A; N],
    parse: P,
  ) -> CoreResult<ReloadOutcome<'_, T, E>, ReloadErr>
  where
    D: FsDriver,
    A: PathArg,
    P: FnMut([&[u8]; N]) -> CoreResult<T, E>,
  {
    let views: [PathView<'_>; N] = from_fn(|idx| paths[idx].as_path_view());
    self.reload_views(driver, &views, parse).await
  }

  async fn reload_views<D, P, E>(
    &mut self,
    driver: &Rc<D>,
    views: &[PathView<'_>; N],
    parse: P,
  ) -> CoreResult<ReloadOutcome<'_, T, E>, ReloadErr>
  where
    D: FsDriver,
    P: FnMut([&[u8]; N]) -> CoreResult<T, E>,
  {
    let max_bytes = self.max_bytes;
    self
      .reload_all_with(
        || async {
          let mut fps = [FileFingerprint::default(); N];
          for (idx, &view) in views.iter().enumerate() {
            let st = driver.fs_stat(view).await?;
            fps[idx] = FileFingerprint::from_stat(&st);
          }
          Ok(fps)
        },
        || async {
          let mut fps = [FileFingerprint::default(); N];
          let mut bufs: [Vec<u8>; N] = [const { Vec::new() }; N];
          for (idx, &view) in views.iter().enumerate() {
            let (fp, bytes) = read_bounded_with_stat(driver, view, max_bytes).await?;
            fps[idx] = fp;
            bufs[idx] = bytes;
          }
          Ok((fps, bufs))
        },
        parse,
      )
      .await
  }

  /// Polls using custom async `stat_all` and `read_all` hooks while enforcing all
  /// fingerprinting, `max_bytes`, LKG preservation, and failure-digest deduplication rules.
  pub async fn reload_all_with<FStat, StatFut, FRead, ReadFut, P, E>(
    &mut self,
    mut stat_all: FStat,
    mut read_all: FRead,
    mut parse: P,
  ) -> CoreResult<ReloadOutcome<'_, T, E>, ReloadErr>
  where
    FStat: FnMut() -> StatFut,
    StatFut: Future<Output = CoreResult<[FileFingerprint; N], ReloadErr>>,
    FRead: FnMut() -> ReadFut,
    ReadFut: Future<Output = CoreResult<([FileFingerprint; N], [Vec<u8>; N]), ReloadErr>>,
    P: FnMut([&[u8]; N]) -> CoreResult<T, E>,
  {
    let fps = stat_all().await?;
    for fp in &fps {
      if fp.size > self.max_bytes as u64 {
        return Err(ReloadErr::TooLarge {
          size: fp.size,
          max_bytes: self.max_bytes,
        });
      }
    }
    if self.loaded_fps.as_ref() == Some(&fps) {
      return Ok(ReloadOutcome::Unchanged);
    }
    if self.rejected_fps.as_ref() == Some(&fps) {
      return Ok(ReloadOutcome::Rejected {
        err: None,
        first_for_digest: false,
      });
    }
    let (actual_fps, bufs) = read_all().await?;
    for buf in &bufs {
      if buf.len() > self.max_bytes {
        return Err(ReloadErr::TooLarge {
          size: buf.len() as u64,
          max_bytes: self.max_bytes,
        });
      }
    }
    let refs: [&[u8]; N] = from_fn(|idx| bufs[idx].as_slice());
    match parse(refs) {
      Ok(val) => {
        self.rejected_fps = None;
        self.rejected_digest = None;
        self.loaded_fps = Some(actual_fps);
        let stored = self.lkg.insert(val);
        Ok(ReloadOutcome::Reloaded(stored))
      }
      Err(err) => {
        let digest = ContentDigest::from_slices(&refs);
        let first_for_digest = self.rejected_digest != Some(digest);
        self.rejected_digest = Some(digest);
        self.rejected_fps = Some(actual_fps);
        Ok(ReloadOutcome::Rejected {
          err: Some(err),
          first_for_digest,
        })
      }
    }
  }
}

impl<T> FileReloader<T, 1> {
  /// Convenience single-file poll wrapper around [`Self::reload_all`].
  pub async fn reload<D, P, E>(
    &mut self,
    driver: &Rc<D>,
    path: impl PathArg,
    mut parse: P,
  ) -> CoreResult<ReloadOutcome<'_, T, E>, ReloadErr>
  where
    D: FsDriver,
    P: FnMut(&[u8]) -> CoreResult<T, E>,
  {
    let views = [path.as_path_view()];
    self
      .reload_views(driver, &views, |[bytes]| parse(bytes))
      .await
  }
}
