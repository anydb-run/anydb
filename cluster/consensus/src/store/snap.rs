//! Bounded streaming persistence and chunked playback for external consensus snapshots.

use std::{
  cell::Cell,
  future::Future,
  io::ErrorKind,
  path::{Path, PathBuf},
  rc::Rc,
};

use anyframe::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, ChecksumAlg, CompAlg, EncAlg, FrameSpec,
  INCOMPAT_CANONICAL_STRICT, decode_header,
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
const SNAP_FRAME_MAGIC: [u8; 4] = *b"QPXS";
const SNAP_FRAME_VER: u16 = 1;
const SNAP_HDR_OFFSET: u64 = ANYFRAME_HDR_LEN as u64;
const SNAP_FRAME_SPEC: FrameSpec = FrameSpec {
  magic: SNAP_FRAME_MAGIC,
  format_ver: SNAP_FRAME_VER,
  checksum_alg: ChecksumAlg::Crc32c,
  comp_alg: CompAlg::Raw,
  enc_alg: EncAlg::None,
  ext_hdr_words: 0,
  compat_flags: 0,
  incompat_flags: INCOMPAT_CANONICAL_STRICT,
};

fn parse_snap_anyframe_hdr(raw: &[u8]) -> DriverResult<AnyFrameHdr> {
  if raw.len() < ANYFRAME_HDR_LEN {
    return Err(DriverErr::CorruptSnapshot);
  }
  let hdr =
    decode_header(raw, INCOMPAT_CANONICAL_STRICT).map_err(|_| DriverErr::CorruptSnapshot)?;
  if hdr.magic != SNAP_FRAME_MAGIC
    || hdr.format_ver != SNAP_FRAME_VER
    || hdr.checksum_alg() != Ok(ChecksumAlg::Crc32c)
    || hdr.comp_alg() != Ok(CompAlg::Raw)
    || hdr.enc_alg_kind() != Ok(EncAlg::None)
    || hdr.ext_hdr_words() != 0
    || !hdr.has_incompat(INCOMPAT_CANONICAL_STRICT)
  {
    return Err(DriverErr::CorruptSnapshot);
  }
  Ok(hdr)
}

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
  payload_len: u64,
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
    if offset >= self.payload_len || max_bytes == 0 {
      return Ok((0, buf));
    }
    let rem = self.payload_len - offset;
    let want = if let Ok(n) = usize::try_from(rem) {
      n.min(max_bytes)
    } else {
      max_bytes
    };
    if buf.capacity() < want {
      buf.reserve(want - buf.capacity());
    }
    let file_off = SNAP_HDR_OFFSET
      .checked_add(offset)
      .ok_or(DriverErr::CorruptSnapshot)?;
    let (res, mut returned) = self.driver.file_read_at(handle, buf, file_off).await;
    let n = res.map_err(map_io)?.min(want);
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
    let mut guard = SnapTempGuard {
      driver: &*self.driver,
      file: Some(file),
    };
    let hdr_res = async {
      let Some(f) = guard.file.as_ref() else {
        return Err(DriverErr::InvalidState("snapshot handle missing".into()));
      };
      let stat = self.driver.file_stat(f).await.map_err(map_io)?;
      let mut hdr_buf = [0_u8; ANYFRAME_HDR_LEN];
      let mut filled = 0_usize;
      let mut tmp = Vec::with_capacity(ANYFRAME_HDR_LEN);
      while filled < ANYFRAME_HDR_LEN {
        tmp.clear();
        let need = ANYFRAME_HDR_LEN - filled;
        if tmp.capacity() < need {
          tmp.reserve(need - tmp.capacity());
        }
        let (res, returned) = self.driver.file_read_at(f, tmp, filled as u64).await;
        tmp = returned;
        let n = res.map_err(map_io)?;
        if n == 0 {
          return Err(DriverErr::CorruptSnapshot);
        }
        let copy_n = n.min(need);
        hdr_buf[filled..filled + copy_n].copy_from_slice(&tmp[..copy_n]);
        filled += copy_n;
      }
      let hdr = parse_snap_anyframe_hdr(&hdr_buf)?;
      let payload_len = u64::from(hdr.payload_len);
      let expected_size = SNAP_HDR_OFFSET
        .checked_add(payload_len)
        .ok_or(DriverErr::CorruptSnapshot)?;
      if stat.size != expected_size {
        return Err(DriverErr::CorruptSnapshot);
      }
      Ok(payload_len)
    }
    .await;
    match hdr_res {
      Ok(payload_len) => Ok(FsSnapReader {
        driver: Rc::clone(&self.driver),
        file: guard.file.take(),
        payload_len,
      }),
      Err(err) => {
        if let Some(f) = guard.file.take() {
          // reason: header/size check already failed; close handle cleanly to prevent leaked fd drops.
          let _ = self.driver.file_close(f).await;
        }
        Err(err)
      }
    }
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
  let payload_len_u32 =
    u32::try_from(meta.total_bytes).map_err(|_| DriverErr::SnapshotBudgetExceeded)?;
  let hdr = AnyFrameHdr::from_spec(SNAP_FRAME_SPEC, payload_len_u32, meta.crc32)
    .map_err(|_| DriverErr::CorruptSnapshot)?;
  let dst_path = dir.join(snapshot_file_name(epoch));
  let tmp_name = snapshot_tmp_name(epoch);
  let (atomic, tmp_file) = AtomicWrite::create(driver, dst_path.as_path(), Some(&tmp_name))
    .await
    .map_err(map_io)?;
  let stream_res = async {
    let (hdr_res, _) = tmp_file.write_all_at(hdr.encode().to_vec(), 0).await;
    hdr_res.map_err(map_io)?;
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
      let file_off = SNAP_HDR_OFFSET
        .checked_add(written)
        .ok_or(DriverErr::CorruptSnapshot)?;
      let (res, returned) = tmp_file.write_all_at(write_buf, file_off).await;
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
  let mut file_off = 0_u64;
  let mut payload_off = 0_u64;
  let mut hdr_buf = [0_u8; ANYFRAME_HDR_LEN];
  let mut hdr_filled = 0_usize;
  let mut hdr_checked = false;
  let mut chunks = 0_u32;
  let mut hasher = Crc32cHasher::new();

  let verify_res = async {
    let Some(ref f) = guard.file else {
      return Err(DriverErr::InvalidState("snapshot handle missing".into()));
    };
    let stat = driver.file_stat(f).await.map_err(map_io)?;
    let expected_size = SNAP_HDR_OFFSET
      .checked_add(meta.total_bytes)
      .ok_or(DriverErr::CorruptSnapshot)?;
    if stat.size != expected_size {
      return Err(DriverErr::CorruptSnapshot);
    }
    loop {
      abuf.clear();
      let (res, returned) = driver.file_read_at(f, abuf, file_off).await;
      abuf = returned;
      let n = res.map_err(map_io)?;
      if n == 0 {
        break;
      }
      file_off = file_off.saturating_add(n as u64);
      let mut slice = &abuf[..n];
      if !hdr_checked {
        let need = ANYFRAME_HDR_LEN - hdr_filled;
        let take_n = slice.len().min(need);
        hdr_buf[hdr_filled..hdr_filled + take_n].copy_from_slice(&slice[..take_n]);
        hdr_filled += take_n;
        slice = &slice[take_n..];
        if hdr_filled == ANYFRAME_HDR_LEN {
          let hdr = parse_snap_anyframe_hdr(&hdr_buf)?;
          if u64::from(hdr.payload_len) != meta.total_bytes || hdr.payload_crc != meta.crc32 {
            return Err(DriverErr::CorruptSnapshot);
          }
          hdr_checked = true;
        }
      }
      if !slice.is_empty() {
        payload_off = payload_off.saturating_add(slice.len() as u64);
        if payload_off > meta.total_bytes {
          return Err(DriverErr::CorruptSnapshot);
        }
        hasher.update(slice);
      }
      chunks = chunks.wrapping_add(1);
      if chunks.is_multiple_of(4) {
        yield_now().await;
      }
    }
    if !hdr_checked || payload_off != meta.total_bytes || hasher.finalize() != meta.crc32 {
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
