//! Dual `VolStore` backends (`RawBlockVol` and `DirSegVol`) with zero-config raw-device probing.

pub mod dir;
pub mod raw;

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{PinnedDirectFile, VolErr, VolKind, VolResult, VolStore};
pub use dir::{DEFAULT_FD_CACHE_CAP, DirSegVol, PinnedSegFile};
use hio_buf::{AlignedBuf, Slice, io_align};
use hio_fs::{OpenOpt, metadata, read_dir};
use hio_trait::{ErrorKind, IoResult};
use ihash::HashMap;
pub use raw::{RawBlockVol, RawIoStats};
use wsieve::WSieve;

use crate::HioFile as File;

/// Flush observability counters for [`DirSegVol`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirFlushStats {
  /// Number of `flush()` calls invoked.
  pub flush_cnt: u64,
  /// Number of segment `sync_data()` calls issued during `flush()`.
  pub sync_data_cnt: u64,
  /// Number of `sync_dir()` calls issued during `flush()`.
  pub sync_dir_cnt: u64,
  /// Number of `read_dir()` calls issued during `flush()` (always `0`).
  pub read_dir_cnt: u64,
}

#[derive(Default)]
pub(crate) struct DirtyState {
  pub(crate) write_seq: u64,
  pub(crate) seg_map: HashMap<u64, u64>,
  pub(crate) dir_dirty_seq: Option<u64>,
}

/// Page-cache bypass policy applied when opening segment files in [`DirSegVol`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DirCacheMode {
  /// Enable `no_cache(true)` and use `O_DIRECT` when the filesystem supports it and volume
  /// alignment satisfies host I/O alignment; falls back cleanly on test filesystems such as `tmpfs`.
  #[default]
  DirectPreferred,
  /// Require `O_DIRECT` (`direct(true)` + `no_cache(true)`) strictly without buffered fallback.
  StrictDirect,
  /// Apply `no_cache(true)` without requiring `O_DIRECT`.
  NoCache,
  /// Use ordinary OS page-cached I/O (explicit opt-in for non-aligned tests).
  Buffered,
}

pub(crate) fn take_aligned_buf_from(
  existing: AlignedBuf,
  len: usize,
  align: usize,
) -> VolResult<AlignedBuf> {
  if existing.cap() >= len && existing.align() >= align {
    return Ok(existing);
  }
  AlignedBuf::try_with_zeroed_align(len, align)
    .map_err(|err| VolErr::Backend(Box::from(err.to_string())))
}

pub(crate) fn take_aligned_buf(
  slot: &RefCell<Option<AlignedBuf>>,
  len: usize,
  align: usize,
) -> VolResult<AlignedBuf> {
  if let Some(buf) = slot.borrow_mut().take() {
    return take_aligned_buf_from(buf, len, align);
  }
  AlignedBuf::try_with_zeroed_align(len, align)
    .map_err(|err| VolErr::Backend(Box::from(err.to_string())))
}

pub(crate) fn restore_aligned_buf(
  slot: &RefCell<Option<AlignedBuf>>,
  buf: AlignedBuf,
  retain_cap: usize,
) {
  if buf.cap() <= retain_cap {
    *slot.borrow_mut() = Some(buf);
  }
}

pub(crate) fn validate_aligned_range(offset: u64, len: u64, align: u32, cap: u64) -> VolResult<()> {
  let align_u64 = u64::from(align);
  if !offset.is_multiple_of(align_u64) {
    return Err(VolErr::Unaligned { offset, align });
  }
  if !len.is_multiple_of(align_u64) {
    return Err(VolErr::Unaligned { offset: len, align });
  }
  let end = offset.checked_add(len).ok_or(VolErr::OutOfBounds {
    end: u64::MAX,
    capacity: cap,
  })?;
  if end > cap {
    return Err(VolErr::OutOfBounds { end, capacity: cap });
  }
  Ok(())
}

pub(crate) fn validate_aligned_buf(
  offset: u64,
  abuf: &AlignedBuf,
  len: usize,
  req_align: usize,
) -> VolResult<()> {
  if abuf.align() < req_align {
    return Err(VolErr::Unaligned {
      offset,
      align: req_align as u32,
    });
  }
  if abuf.cap() < len {
    return Err(VolErr::Backend(Box::from(
      "aligned buffer smaller than transfer length",
    )));
  }
  Ok(())
}

pub(crate) async fn read_file_aligned_exact(
  file: &File,
  abuf: AlignedBuf,
  len: usize,
  offset: u64,
) -> (VolResult<usize>, AlignedBuf) {
  let view = match Slice::new_mut_keep(abuf, 0, len) {
    Ok(view) => view,
    Err((err, abuf)) => return (Err(VolErr::Backend(Box::from(err.to_string()))), abuf),
  };
  let (res, slice) = file.read_exact_at(view, offset).await;
  let inner = slice.into_inner();
  match res {
    Ok(()) => (Ok(len), inner),
    Err(err) => (Err(map_vol_io(err)), inner),
  }
}

pub(crate) async fn write_file_aligned_all(
  file: &File,
  abuf: AlignedBuf,
  len: usize,
  offset: u64,
) -> (VolResult<usize>, AlignedBuf) {
  let view = match Slice::new_keep(abuf, 0, len) {
    Ok(view) => view,
    Err((err, abuf)) => return (Err(VolErr::Backend(Box::from(err.to_string()))), abuf),
  };
  let (res, ret) = file.write_all_at(view, offset).await;
  match res {
    Ok(()) => (Ok(len), ret.into_inner()),
    Err(err) => (Err(map_vol_io(err)), ret.into_inner()),
  }
}

pub(crate) async fn close_evicted_files(files: Vec<Rc<File>>) -> VolResult<()> {
  let mut first_err: Option<VolErr> = None;
  for rc in files {
    if let Ok(file) = Rc::try_unwrap(rc)
      && let Err(err) = file.close().await
      && first_err.is_none()
    {
      first_err = Some(map_vol_io(err));
    }
  }
  match first_err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

pub(crate) struct SegReadScratchReq<'a> {
  pub(crate) file: &'a File,
  pub(crate) fd_cache: &'a RefCell<FdCache>,
  pub(crate) seg_idx: u64,
  pub(crate) local_off: u64,
  pub(crate) known_size: u64,
  pub(crate) take_len: usize,
  pub(crate) align: usize,
  pub(crate) req_align: usize,
  pub(crate) scratch: &'a RefCell<Option<AlignedBuf>>,
  pub(crate) retain_bytes: usize,
}

pub(crate) async fn read_seg_with_scratch(
  req: SegReadScratchReq<'_>,
  dst: &mut [u8],
) -> VolResult<()> {
  let avail = ((req.known_size - req.local_off) as usize).min(req.take_len);
  let aligned_io = avail.is_multiple_of(req.align);
  let io_len = if aligned_io {
    avail
  } else {
    avail.next_multiple_of(req.align).min(req.take_len)
  };
  let abuf = take_aligned_buf(req.scratch, io_len, req.req_align)?;
  let view = match Slice::new_mut_keep(abuf, 0, io_len) {
    Ok(v) => v,
    Err((e, buf_back)) => {
      restore_aligned_buf(req.scratch, buf_back, req.retain_bytes);
      return Err(VolErr::Backend(Box::from(e.to_string())));
    }
  };
  let (got, filled_buf) = if aligned_io {
    let (res, filled_view) = req.file.read_exact_at(view, req.local_off).await;
    let filled = filled_view.into_inner();
    match res {
      Ok(()) => (avail, filled),
      Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
        let st = req.file.stat().await.map_err(map_vol_io)?;
        req
          .fd_cache
          .borrow_mut()
          .set_size_hint(req.seg_idx, st.size);
        if req.local_off >= st.size {
          (0, filled)
        } else {
          let short_avail = ((st.size - req.local_off) as usize).min(req.take_len);
          let retry_len = short_avail.next_multiple_of(req.align).min(req.take_len);
          let retry_buf = take_aligned_buf_from(filled, retry_len, req.req_align)?;
          let retry_view = match Slice::new_mut_keep(retry_buf, 0, retry_len) {
            Ok(v) => v,
            Err((err, buf_back)) => {
              restore_aligned_buf(req.scratch, buf_back, req.retain_bytes);
              return Err(VolErr::Backend(Box::from(err.to_string())));
            }
          };
          let (r2, f2) = req.file.read_at(retry_view, req.local_off).await;
          let f2_buf = f2.into_inner();
          match r2 {
            Ok(n) => (n.min(short_avail), f2_buf),
            Err(err) => {
              restore_aligned_buf(req.scratch, f2_buf, req.retain_bytes);
              return Err(map_vol_io(err));
            }
          }
        }
      }
      Err(e) => {
        restore_aligned_buf(req.scratch, filled, req.retain_bytes);
        return Err(map_vol_io(e));
      }
    }
  } else {
    let (res, filled_view) = req.file.read_at(view, req.local_off).await;
    let filled = filled_view.into_inner();
    match res {
      Ok(n) => (n.min(avail), filled),
      Err(e) => {
        restore_aligned_buf(req.scratch, filled, req.retain_bytes);
        return Err(map_vol_io(e));
      }
    }
  };
  if got > 0 {
    dst[..got].copy_from_slice(&filled_buf.as_slice()[..got]);
  }
  if got < req.take_len {
    dst[got..req.take_len].fill(0);
  }
  restore_aligned_buf(req.scratch, filled_buf, req.retain_bytes);
  Ok(())
}

pub(crate) async fn write_seg_with_scratch(
  file: &File,
  local_off: u64,
  data: &[u8],
  req_align: usize,
  scratch: &RefCell<Option<AlignedBuf>>,
  retain_bytes: usize,
) -> VolResult<()> {
  let mut own = take_aligned_buf(scratch, data.len(), req_align)?;
  own.as_mut_slice()[..data.len()].copy_from_slice(data);
  let view = match Slice::new_keep(own, 0, data.len()) {
    Ok(v) => v,
    Err((e, buf_back)) => {
      restore_aligned_buf(scratch, buf_back, retain_bytes);
      return Err(VolErr::Backend(Box::from(e.to_string())));
    }
  };
  let (res, ret_view) = file.write_all_at(view, local_off).await;
  restore_aligned_buf(scratch, ret_view.into_inner(), retain_bytes);
  res.map_err(map_vol_io)
}

pub(crate) fn seg_file_path(dir: &Path, idx: u64) -> PathBuf {
  dir.join(format!("seg_{idx:06}.dat"))
}

fn parse_seg_name(name: &str) -> Option<u64> {
  let rest = name.strip_prefix("seg_")?.strip_suffix(".dat")?;
  rest.parse::<u64>().ok()
}

pub(crate) async fn open_seg_io_with_mode(
  path: &Path,
  write: bool,
  create: bool,
  cache_mode: DirCacheMode,
  direct_io: &Cell<bool>,
) -> IoResult<File> {
  let driver = crate::current_driver_io()?;
  let opt = OpenOpt::new(Rc::clone(&driver))
    .read(true)
    .write(write)
    .create(create);
  match cache_mode {
    DirCacheMode::Buffered => opt.open(path).await,
    DirCacheMode::NoCache => opt.no_cache(true).open(path).await,
    DirCacheMode::StrictDirect => opt.direct(true).no_cache(true).open(path).await,
    DirCacheMode::DirectPreferred => {
      if direct_io.get() {
        match opt.direct(true).no_cache(true).open(path).await {
          Ok(file) => return Ok(file),
          Err(err) if matches!(err.kind(), ErrorKind::Unsupported | ErrorKind::InvalidInput) => {
            direct_io.set(false);
          }
          Err(err) => return Err(err),
        }
      }
      match OpenOpt::new(Rc::clone(&driver))
        .read(true)
        .write(write)
        .create(create)
        .no_cache(true)
        .open(path)
        .await
      {
        Ok(file) => Ok(file),
        Err(err) if matches!(err.kind(), ErrorKind::Unsupported | ErrorKind::InvalidInput) => {
          OpenOpt::new(driver)
            .read(true)
            .write(write)
            .create(create)
            .open(path)
            .await
        }
        Err(err) => Err(err),
      }
    }
  }
}

pub(crate) async fn zero_fill_discard_range(
  file: &File,
  local_off: u64,
  take: u64,
  req_align: usize,
) -> VolResult<()> {
  const DISCARD_ZERO_CHUNK: usize = 64 * 1024;
  let chunk_len = (take as usize).min(DISCARD_ZERO_CHUNK);
  let mut zeros = AlignedBuf::try_with_zeroed_align(chunk_len, req_align)
    .map_err(|err| VolErr::Backend(Box::from(err.to_string())))?;
  let (mut rem, mut cur_off, mut w_res) = (take, local_off, Ok(()));
  while rem > 0 {
    let step = (rem as usize).min(DISCARD_ZERO_CHUNK);
    let view = match Slice::new_keep(zeros, 0, step) {
      Ok(v) => v,
      Err((err, back)) => {
        let _ = back;
        return Err(VolErr::Backend(Box::from(err.to_string())));
      }
    };
    let (res, ret) = file.write_all_at(view, cur_off).await;
    zeros = ret.into_inner();
    if let Err(err) = res {
      w_res = Err(err);
      break;
    }
    cur_off += step as u64;
    rem -= step as u64;
  }
  w_res.map_err(map_vol_io)
}

pub(crate) async fn scan_max_seg_cap_async(dir: &Path, seg_bytes: u64) -> VolResult<u64> {
  let entries = read_dir(&*crate::current_driver_vol()?, dir)
    .await
    .map_err(map_vol_io)?;
  let mut top1: Option<u64> = None;
  let mut top2: Option<u64> = None;
  for entry in entries {
    if entry.is_dir {
      continue;
    }
    if let Some(name) = entry.name_str()
      && let Some(idx) = parse_seg_name(name)
    {
      match top1 {
        None => top1 = Some(idx),
        Some(m1) if idx > m1 => {
          top2 = Some(m1);
          top1 = Some(idx);
        }
        Some(m1) if idx < m1 && top2.is_none_or(|m2| idx > m2) => {
          top2 = Some(idx);
        }
        _ => {}
      }
    }
  }
  let mut max_end = 0u64;
  for idx in [top1, top2].into_iter().flatten() {
    let path = seg_file_path(dir, idx);
    match metadata(&*crate::current_driver_vol()?, &path).await {
      Ok(st) => {
        let end = idx.saturating_mul(seg_bytes).saturating_add(st.size);
        max_end = max_end.max(end);
      }
      Err(e) if e.kind() == ErrorKind::NotFound => {}
      Err(e) => return Err(map_vol_io(e)),
    }
  }
  Ok(max_end)
}

/// Zero-copy borrowed [`AlignedBuf`] extension over [`VolStore`] avoiding bounce copies.
pub trait AlignedVolStore: VolStore {
  /// Reads `len` bytes at `offset` directly into `abuf` and returns `(result, abuf)`.
  fn read_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> impl Future<Output = (VolResult<usize>, AlignedBuf)>;

  /// Writes `len` bytes from `abuf` at `offset` directly and returns `(result, abuf)`.
  fn write_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> impl Future<Output = (VolResult<usize>, AlignedBuf)>;
}

/// Unified single-core volume backend dispatching between raw block devices and directory segments.
pub enum VolBackend {
  /// Direct raw block device or image-backed block volume.
  Raw(RawBlockVol),
  /// Directory of preallocated uniform segment files.
  Dir(DirSegVol),
}

impl VolBackend {
  /// Returns the underlying raw block volume when backed by [`VolBackend::Raw`].
  #[must_use]
  pub const fn as_raw(&self) -> Option<&RawBlockVol> {
    match self {
      Self::Raw(r) => Some(r),
      Self::Dir(_) => None,
    }
  }

  /// Reads `len` bytes at `offset` directly into `abuf` without bounce copying on aligned paths.
  pub async fn read_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    match self {
      Self::Raw(r) => r.read_aligned(offset, abuf, len).await,
      Self::Dir(d) => d.read_aligned(offset, abuf, len).await,
    }
  }

  /// Writes `len` bytes from `abuf` at `offset` directly without bounce copying on aligned paths.
  pub async fn write_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    match self {
      Self::Raw(r) => r.write_aligned(offset, abuf, len).await,
      Self::Dir(d) => d.write_aligned(offset, abuf, len).await,
    }
  }
}

impl AlignedVolStore for VolBackend {
  async fn read_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    VolBackend::read_aligned(self, offset, abuf, len).await
  }

  async fn write_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    VolBackend::write_aligned(self, offset, abuf, len).await
  }
}

impl VolStore for VolBackend {
  type PinnedFile = PinnedSegFile;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    match self {
      Self::Raw(r) => r.read_at(offset, buf).await,
      Self::Dir(d) => d.read_at(offset, buf).await,
    }
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    match self {
      Self::Raw(r) => r.write_at(offset, data).await,
      Self::Dir(d) => d.write_at(offset, data).await,
    }
  }

  async fn flush(&self) -> VolResult<()> {
    match self {
      Self::Raw(r) => r.flush().await,
      Self::Dir(d) => d.flush().await,
    }
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    match self {
      Self::Raw(r) => r.discard(offset, len).await,
      Self::Dir(d) => d.discard(offset, len).await,
    }
  }

  fn capacity_byte(&self) -> u64 {
    match self {
      Self::Raw(r) => r.capacity_byte(),
      Self::Dir(d) => d.capacity_byte(),
    }
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    match self {
      Self::Raw(r) => r.refresh_capacity().await,
      Self::Dir(d) => d.refresh_capacity().await,
    }
  }

  fn align_byte(&self) -> u32 {
    match self {
      Self::Raw(r) => r.align_byte(),
      Self::Dir(d) => d.align_byte(),
    }
  }

  fn vol_kind(&self) -> VolKind {
    match self {
      Self::Raw(r) => r.vol_kind(),
      Self::Dir(d) => d.vol_kind(),
    }
  }

  async fn resolve_pinned_file_span(
    &self,
    offset: u64,
    len: u64,
  ) -> VolResult<Option<(PinnedDirectFile<Self::PinnedFile>, u64)>> {
    match self {
      Self::Raw(_) => Ok(None),
      Self::Dir(d) => <DirSegVol as VolStore>::resolve_pinned_file_span(d, offset, len).await,
    }
  }
}

pub(crate) fn validate_dir_vol_open(
  align: u32,
  seg_bytes: u64,
  min_cap_bytes: u64,
  cache_mode: DirCacheMode,
) -> VolResult<(u32, bool)> {
  if align == 0 || !align.is_power_of_two() {
    return Err(VolErr::Unaligned {
      offset: u64::from(align),
      align,
    });
  }
  let align_u64 = u64::from(align);
  if seg_bytes == 0 || !seg_bytes.is_multiple_of(align_u64) {
    return Err(VolErr::Unaligned {
      offset: seg_bytes,
      align,
    });
  }
  if min_cap_bytes < align_u64.saturating_mul(2) || !min_cap_bytes.is_multiple_of(align_u64) {
    return Err(VolErr::Unaligned {
      offset: min_cap_bytes,
      align,
    });
  }
  let host_align = io_align();
  let align_ok_for_direct =
    (align as usize) >= host_align && (align as usize).is_multiple_of(host_align);
  if cache_mode == DirCacheMode::StrictDirect && !align_ok_for_direct {
    return Err(VolErr::Unaligned {
      offset: align_u64,
      align: host_align as u32,
    });
  }
  let direct_io = matches!(
    cache_mode,
    DirCacheMode::StrictDirect | DirCacheMode::DirectPreferred
  ) && align_ok_for_direct;
  Ok((align, direct_io))
}

pub(crate) async fn discard_or_zero_seg(
  file: File,
  local_off: u64,
  take: u64,
  align: u32,
) -> VolResult<()> {
  match file.discard_range(local_off, take).await {
    Ok(()) => file.close().await.map_err(map_vol_io),
    Err(e) if e.kind() == ErrorKind::Unsupported => {
      let req_align = (align as usize).max(io_align());
      let z_res = zero_fill_discard_range(&file, local_off, take, req_align).await;
      let close_res = file.close().await;
      z_res?;
      close_res.map_err(map_vol_io)
    }
    Err(e) => {
      let _ = file.close().await;
      Err(map_vol_io(e))
    }
  }
}

pub(crate) struct CachedSeg {
  pub(crate) file: Rc<File>,
  pub(crate) writable: bool,
  pub(crate) size_hint: u64,
}

pub(crate) struct FdCache {
  inner: WSieve<u64, CachedSeg>,
}

impl FdCache {
  pub(crate) fn with_capacity(cap: usize) -> Self {
    Self {
      inner: WSieve::with_capacity_clamped(cap),
    }
  }

  pub(crate) fn len(&self) -> usize {
    self.inner.len()
  }

  pub(crate) fn get(&mut self, seg_idx: u64, need_write: bool) -> Option<(Rc<File>, u64)> {
    let writable = self
      .inner
      .peek(&seg_idx)
      .is_some_and(|entry| !need_write || entry.writable);
    if !writable {
      return None;
    }
    let entry = self.inner.get(&seg_idx)?;
    let hit = (Rc::clone(&entry.file), entry.size_hint);
    Some(hit)
  }

  pub(crate) fn take(&mut self, seg_idx: u64) -> Option<Rc<File>> {
    self.inner.remove(&seg_idx).map(|(_, entry, _)| entry.file)
  }

  pub(crate) fn insert(&mut self, seg_idx: u64, entry: CachedSeg) -> Vec<Rc<File>> {
    let mut evicted = Vec::new();
    let replaced = self.inner.insert_on_evict(seg_idx, entry, 1, |_, old, _| {
      evicted.push(old.file);
    });
    if let Ok(Some((_, old, _))) = replaced {
      evicted.push(old.file);
    }
    evicted
  }

  pub(crate) fn update_size_hint(&mut self, seg_idx: u64, new_size: u64) {
    if let Some(entry) = self.inner.peek_mut(&seg_idx) {
      entry.size_hint = entry.size_hint.max(new_size);
    }
  }

  pub(crate) fn set_size_hint(&mut self, seg_idx: u64, exact_size: u64) {
    if let Some(entry) = self.inner.peek_mut(&seg_idx) {
      entry.size_hint = exact_size;
    }
  }
}

pub(crate) fn map_vol_io(err: impl Into<StdIoError>) -> VolErr {
  let io = err.into();
  if io.kind() == StdErrorKind::Unsupported {
    VolErr::Unsupported(Box::from(io.to_string()))
  } else {
    VolErr::Io(Box::new(io))
  }
}
