//! Bounded streaming persistence and chunked playback for external consensus snapshots.

use std::{
  cell::Cell,
  future::Future,
  io::ErrorKind,
  path::{Path, PathBuf},
  rc::Rc,
};

use crc32c_simd::Crc32cHasher;
use hio_buf::AlignedBuf;
use hio_exec::yield_now;
use hio_fs::{AtomicSyncMode, AtomicWrite};
use hio_trait::{FsDriver, IntoPathView, OpenOpt};
use quepaxa_io::{Snapshot, SnapshotMeta};

use super::{STREAM_READ_WINDOW_BYTE, map_io};
use crate::{
  error::{DriverErr, DriverResult},
  spool::SnapSpoolReader,
};

const SNAP_FILE_PREFIX: &str = "snapshot_";
pub(super) const SNAP_FILE_SUFFIX: &str = ".bin";
pub(super) const SNAP_TMP_SUFFIX: &str = ".tmp";

pub(super) fn snapshot_file_name(epoch: u64) -> String {
  format!("{SNAP_FILE_PREFIX}{epoch:016x}{SNAP_FILE_SUFFIX}")
}

pub(super) fn snapshot_tmp_name(epoch: u64) -> String {
  format!("{SNAP_FILE_PREFIX}{epoch:016x}{SNAP_TMP_SUFFIX}")
}

pub(super) fn parse_snapshot_epoch(name: &str, suffix: &str) -> Option<u64> {
  let rest = name.strip_prefix(SNAP_FILE_PREFIX)?.strip_suffix(suffix)?;
  if rest.len() != 16 {
    return None;
  }
  u64::from_str_radix(rest, 16).ok()
}

/// Streaming chunked reader over an externally persisted snapshot payload.
pub trait SnapPayloadReader: 'static {
  /// Reads up to `max_bytes` starting at `offset` into `buf`, returning `(read_len, buf)`.
  fn read_chunk_at(
    &mut self,
    offset: u64,
    max_bytes: usize,
    buf: Vec<u8>,
  ) -> impl Future<Output = DriverResult<(usize, Vec<u8>)>>;

  /// Closes the underlying snapshot payload handle cleanly.
  fn close(self) -> impl Future<Output = ()>;

  /// Closes the underlying snapshot payload handle, propagating any I/O failure.
  fn close_checked(self) -> impl Future<Output = DriverResult<()>>
  where
    Self: Sized,
  {
    async move {
      self.close().await;
      Ok(())
    }
  }
}

/// Static single-core store for reading externally persisted snapshot payloads.
pub trait SnapPayloadStore: Clone + 'static {
  /// Streaming chunk reader type.
  type Reader: SnapPayloadReader;

  /// Opens a bounded chunked reader for the snapshot payload persisted at `epoch`.
  fn open_reader(&self, epoch: u64) -> impl Future<Output = DriverResult<Self::Reader>>;

  /// Streams an external snapshot payload in bounded chunks via [`Self::open_reader`],
  /// verifying byte length and CRC32C without materializing the full snapshot in memory.
  fn stream_snapshot_chunks<F>(
    &self,
    epoch: u64,
    meta: &SnapshotMeta,
    mut on_chunk: F,
  ) -> impl Future<Output = DriverResult<()>>
  where
    F: FnMut(&[u8]) -> DriverResult<()>,
  {
    async move { stream_snapshot_payload_with(self, epoch, meta, &mut on_chunk).await }
  }

  /// Asynchronously reads and verifies an external snapshot payload via [`Self::open_reader`].
  fn read_snapshot_async(
    &self,
    epoch: u64,
    meta: &SnapshotMeta,
  ) -> impl Future<Output = DriverResult<Snapshot>> {
    async move { read_snapshot_payload_async(self, epoch, meta).await }
  }

  /// Removes obsolete external snapshot files except `keep_epoch` and any `pinned_epochs`.
  fn prune_snapshots(
    &self,
    keep_epoch: Option<u64>,
    pinned_epochs: &[u64],
  ) -> impl Future<Output = DriverResult<()>>;
}

async fn stream_snapshot_payload_with<S, F>(
  store: &S,
  epoch: u64,
  meta: &SnapshotMeta,
  on_chunk: &mut F,
) -> DriverResult<()>
where
  S: SnapPayloadStore,
  F: FnMut(&[u8]) -> DriverResult<()>,
{
  if !meta.verify_meta() {
    return Err(DriverErr::CorruptSnapshot);
  }
  let mut reader = store.open_reader(epoch).await?;
  let buf_cap = usize::try_from(meta.total_bytes)
    .unwrap_or(STREAM_READ_WINDOW_BYTE)
    .clamp(1, STREAM_READ_WINDOW_BYTE);
  let mut buf = Vec::with_capacity(buf_cap);
  let mut off = 0_u64;
  let mut chunks = 0_u32;
  let mut hasher = Crc32cHasher::new();

  let stream_res = async {
    loop {
      let (n, returned) = reader
        .read_chunk_at(off, STREAM_READ_WINDOW_BYTE, buf)
        .await?;
      buf = returned;
      if n == 0 {
        break;
      }
      let next_off = off
        .checked_add(n as u64)
        .ok_or(DriverErr::CorruptSnapshot)?;
      if next_off > meta.total_bytes {
        return Err(DriverErr::CorruptSnapshot);
      }
      hasher.update(&buf[..n]);
      on_chunk(&buf[..n])?;
      off = next_off;
      chunks = chunks.wrapping_add(1);
      if chunks.is_multiple_of(4) {
        yield_now().await;
      }
    }
    if off != meta.total_bytes || hasher.finalize() != meta.crc32 {
      return Err(DriverErr::CorruptSnapshot);
    }
    Ok(())
  }
  .await;

  let close_res = reader.close_checked().await;
  stream_res?;
  close_res
}

async fn read_snapshot_payload_async<S: SnapPayloadStore>(
  store: &S,
  epoch: u64,
  meta: &SnapshotMeta,
) -> DriverResult<Snapshot> {
  let total_len =
    usize::try_from(meta.total_bytes).map_err(|_| DriverErr::SnapshotBudgetExceeded)?;
  let mut state_byte = Vec::with_capacity(total_len.min(STREAM_READ_WINDOW_BYTE));
  stream_snapshot_payload_with(store, epoch, meta, &mut |chunk| {
    if state_byte.len().saturating_add(chunk.len()) > total_len {
      return Err(DriverErr::CorruptSnapshot);
    }
    state_byte.extend_from_slice(chunk);
    Ok(())
  })
  .await?;
  Snapshot::from_meta_and_bytes(meta.clone(), state_byte).ok_or(DriverErr::CorruptSnapshot)
}

/// Filesystem-backed external snapshot payload store rooted in a consensus directory.
pub struct FsSnapStore<D: FsDriver> {
  driver: Rc<D>,
  dir: PathBuf,
}

impl<D: FsDriver> Clone for FsSnapStore<D> {
  fn clone(&self) -> Self {
    Self {
      driver: Rc::clone(&self.driver),
      dir: self.dir.clone(),
    }
  }
}

impl<D: FsDriver> FsSnapStore<D> {
  pub(crate) fn new(driver: Rc<D>, dir: PathBuf) -> Self {
    Self { driver, dir }
  }
}

/// Bounded chunk reader streaming an external `snapshot_<epoch>.bin` file via [`FsDriver`].
pub struct FsSnapReader<D: FsDriver> {
  driver: Rc<D>,
  file: Option<D::File>,
}

impl<D: FsDriver> Drop for FsSnapReader<D> {
  fn drop(&mut self) {
    if let Some(file) = self.file.take() {
      self.driver.file_drop(file);
    }
  }
}

impl<D: FsDriver + 'static> SnapPayloadReader for FsSnapReader<D> {
  async fn read_chunk_at(
    &mut self,
    offset: u64,
    max_bytes: usize,
    mut buf: Vec<u8>,
  ) -> DriverResult<(usize, Vec<u8>)> {
    let Some(handle) = self.file.as_ref() else {
      return Err(DriverErr::InvalidState("snapshot reader closed".into()));
    };
    buf.clear();
    if buf.capacity() < max_bytes {
      buf.reserve(max_bytes - buf.capacity());
    }
    let (res, mut returned) = self.driver.file_read_at(handle, buf, offset).await;
    let n = res.map_err(map_io)?.min(max_bytes);
    returned.truncate(n);
    Ok((n, returned))
  }

  async fn close_checked(mut self) -> DriverResult<()> {
    if let Some(file) = self.file.take() {
      self.driver.file_close(file).await.map_err(map_io)?;
    }
    Ok(())
  }

  async fn close(self) {
    // reason: `SnapPayloadReader::close` is best-effort for stream serve/read-only paths; durable write paths call `close_checked`.
    let _ = self.close_checked().await;
  }
}

impl<D: FsDriver + 'static> SnapPayloadStore for FsSnapStore<D> {
  type Reader = FsSnapReader<D>;

  async fn open_reader(&self, epoch: u64) -> DriverResult<Self::Reader> {
    let path = self.dir.join(snapshot_file_name(epoch));
    let file = match self
      .driver
      .file_open(
        path.as_path().into_path_view(),
        OpenOpt::new().with_read(true),
      )
      .await
    {
      Ok(f) => f,
      Err(err) if err.kind() == ErrorKind::NotFound => return Err(DriverErr::CorruptSnapshot),
      Err(err) => return Err(map_io(err)),
    };
    Ok(FsSnapReader {
      driver: Rc::clone(&self.driver),
      file: Some(file),
    })
  }

  async fn prune_snapshots(
    &self,
    keep_epoch: Option<u64>,
    pinned_epochs: &[u64],
  ) -> DriverResult<()> {
    cleanup_snapshot_files_except(
      &*self.driver,
      &self.dir,
      keep_epoch,
      pinned_epochs,
      SNAP_FILE_SUFFIX,
    )
    .await
  }
}

struct SnapTempGuard<'a, D: FsDriver> {
  driver: &'a D,
  file: Option<D::File>,
}

impl<D: FsDriver> Drop for SnapTempGuard<'_, D> {
  fn drop(&mut self) {
    if let Some(f) = self.file.take() {
      self.driver.file_drop(f);
    }
  }
}

pub(super) async fn stream_spool_to_snapshot_file<D: FsDriver, R: SnapSpoolReader>(
  driver: &Rc<D>,
  dir: &Path,
  epoch: u64,
  meta: &SnapshotMeta,
  reader: &mut R,
  cleanup_errs: &Cell<u64>,
) -> DriverResult<()> {
  let dst_path = dir.join(snapshot_file_name(epoch));
  let tmp_name = snapshot_tmp_name(epoch);
  let (atomic, tmp_file) = AtomicWrite::create(driver, dst_path.as_path(), Some(&tmp_name))
    .await
    .map_err(map_io)?;
  let stream_res = async {
    let buf_cap = usize::try_from(meta.total_bytes)
      .unwrap_or(STREAM_READ_WINDOW_BYTE)
      .clamp(1, STREAM_READ_WINDOW_BYTE);
    let mut write_buf = Vec::with_capacity(buf_cap);
    let mut hasher = Crc32cHasher::new();
    let mut written = 0_u64;
    loop {
      let n = reader.next_chunk_into(&mut write_buf).await?;
      if n == 0 {
        break;
      }
      let next_written = written
        .checked_add(n as u64)
        .ok_or(DriverErr::CorruptSnapshot)?;
      if next_written > meta.total_bytes {
        return Err(DriverErr::CorruptSnapshot);
      }
      hasher.update(&write_buf[..n]);
      let (res, returned) = tmp_file.write_all_at(write_buf, written).await;
      write_buf = returned;
      res.map_err(map_io)?;
      written = next_written;
    }
    if written != meta.total_bytes || hasher.finalize() != meta.crc32 {
      return Err(DriverErr::CorruptSnapshot);
    }
    Ok(())
  }
  .await;
  if let Err(err) = stream_res {
    if tmp_file.close().await.is_err() {
      cleanup_errs.set(cleanup_errs.get().saturating_add(1));
    }
    atomic.abort().await;
    return Err(err);
  }
  atomic
    .commit(tmp_file, AtomicSyncMode::Full)
    .await
    .map_err(map_io)?;
  Ok(())
}

pub(super) async fn verify_external_snapshot_aligned<D: FsDriver>(
  driver: &D,
  dir: &Path,
  epoch: u64,
  meta: &SnapshotMeta,
) -> DriverResult<()> {
  if !meta.verify_meta() {
    return Err(DriverErr::CorruptSnapshot);
  }
  let path = dir.join(snapshot_file_name(epoch));
  let file = match driver
    .file_open(
      path.as_path().into_path_view(),
      OpenOpt::new().with_read(true),
    )
    .await
  {
    Ok(f) => f,
    Err(err) if err.kind() == ErrorKind::NotFound => return Err(DriverErr::CorruptSnapshot),
    Err(err) => return Err(map_io(err)),
  };
  let mut guard = SnapTempGuard {
    driver,
    file: Some(file),
  };

  let mut abuf = AlignedBuf::try_with_cap(STREAM_READ_WINDOW_BYTE)
    .map_err(|_| DriverErr::Io("failed to allocate aligned snapshot verify window".into()))?;
  let mut off = 0_u64;
  let mut chunks = 0_u32;
  let mut hasher = Crc32cHasher::new();

  let verify_res = async {
    let Some(ref f) = guard.file else {
      return Err(DriverErr::InvalidState("snapshot handle missing".into()));
    };
    loop {
      abuf.clear();
      let (res, returned) = driver.file_read_at(f, abuf, off).await;
      abuf = returned;
      let n = res.map_err(map_io)?;
      if n == 0 {
        break;
      }
      off = off.saturating_add(n as u64);
      if off > meta.total_bytes {
        return Err(DriverErr::CorruptSnapshot);
      }
      hasher.update(&abuf[..n]);
      chunks = chunks.wrapping_add(1);
      if chunks.is_multiple_of(4) {
        yield_now().await;
      }
    }
    if off != meta.total_bytes || hasher.finalize() != meta.crc32 {
      return Err(DriverErr::CorruptSnapshot);
    }
    Ok(())
  }
  .await;

  let close_res = match guard.file.take() {
    Some(f) => driver.file_close(f).await.map_err(map_io),
    None => Ok(()),
  };
  verify_res?;
  close_res?;
  Ok(())
}

pub(super) async fn cleanup_snapshot_files<D: FsDriver>(
  driver: &D,
  dir: &Path,
  keep_epoch: Option<u64>,
  suffix: &str,
) -> DriverResult<()> {
  cleanup_snapshot_files_except(driver, dir, keep_epoch, &[], suffix).await
}

pub(super) async fn cleanup_snapshot_files_except<D: FsDriver>(
  driver: &D,
  dir: &Path,
  keep_epoch: Option<u64>,
  pinned_epochs: &[u64],
  suffix: &str,
) -> DriverResult<()> {
  let entries = driver
    .fs_read_dir(dir.into_path_view())
    .await
    .map_err(map_io)?;
  let mut unlinked = false;
  for entry in entries {
    if !entry.is_file {
      continue;
    }
    let Some(name) = entry.name_str() else {
      continue;
    };
    let Some(ep) = parse_snapshot_epoch(name, suffix) else {
      continue;
    };
    if keep_epoch.is_some_and(|keep| ep == keep) || pinned_epochs.contains(&ep) {
      continue;
    }
    let path = dir.join(name);
    match driver.fs_unlink(path.as_path().into_path_view()).await {
      Ok(()) => unlinked = true,
      Err(err) if err.kind() == ErrorKind::NotFound => {}
      Err(err) => return Err(map_io(err)),
    }
  }
  if unlinked {
    driver
      .fs_sync_dir(dir.into_path_view())
      .await
      .map_err(map_io)?;
  }
  Ok(())
}
