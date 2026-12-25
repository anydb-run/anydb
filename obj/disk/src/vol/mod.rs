//! Dual `VolStore` backends (`RawBlockVol` and `DirSegVol`) with zero-config raw-device probing.

pub mod dir;
pub mod raw;

use std::{
  collections::VecDeque,
  io::{Error as StdIoError, ErrorKind as StdErrorKind},
  rc::Rc,
};

use anydb_spi_obj::{VolErr, VolKind, VolResult, VolStore};
pub use dir::{DEFAULT_FD_CACHE_CAP, DirFlushStats, DirSegVol};
use hio::fs::File;
use hio_buf::AlignedBuf;
use ihash::HashMap;
pub use raw::RawBlockVol;

/// Unified single-core volume backend dispatching between raw block devices and directory segments.
pub enum VolBackend {
  /// Direct raw block device or image-backed block volume.
  Raw(RawBlockVol),
  /// Directory of preallocated uniform segment files.
  Dir(DirSegVol),
}

impl VolBackend {
  /// Explicitly shrinks backing capacity to `target_bytes` and reclaims tail segments if supported.
  pub async fn shrink_capacity(&self, target_bytes: u64) -> VolResult<()> {
    match self {
      Self::Raw(r) => r.discard_tail(target_bytes).await,
      Self::Dir(d) => d.shrink_capacity(target_bytes).await,
    }
  }

  /// Reads `len` bytes into a caller-owned [`AlignedBuf`], zero-copy on raw block devices.
  pub async fn read_aligned_at(
    &self,
    offset: u64,
    mut buf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    match self {
      Self::Raw(r) => r.read_aligned_at(offset, buf, len).await,
      Self::Dir(d) => {
        let Some(dst) = buf.as_mut_slice().get_mut(..len) else {
          return (
            Err(VolErr::Backend(Box::from(
              "aligned read buffer capacity shorter than requested length",
            ))),
            buf,
          );
        };
        let res = d.read_at(offset, dst).await;
        (res, buf)
      }
    }
  }

  /// Writes `len` bytes from a caller-owned [`AlignedBuf`], zero-copy on raw block devices.
  pub async fn write_aligned_at(
    &self,
    offset: u64,
    buf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    match self {
      Self::Raw(r) => r.write_aligned_at(offset, buf, len).await,
      Self::Dir(d) => {
        let Some(src) = buf.as_slice().get(..len) else {
          return (
            Err(VolErr::Backend(Box::from(
              "aligned write buffer capacity shorter than payload length",
            ))),
            buf,
          );
        };
        let res = d.write_at(offset, src).await;
        (res, buf)
      }
    }
  }
}

impl VolStore for VolBackend {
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
}

pub(crate) struct CachedSeg {
  pub(crate) file: Rc<File>,
  pub(crate) writable: bool,
  pub(crate) size_hint: u64,
}

#[derive(Default)]
pub(crate) struct FdCache {
  pub(crate) entries: HashMap<u64, CachedSeg>,
  lru: VecDeque<u64>,
}

impl FdCache {
  fn touch(&mut self, seg_idx: u64) {
    if let Some(pos) = self.lru.iter().position(|&id| id == seg_idx) {
      self.lru.remove(pos);
    }
    self.lru.push_back(seg_idx);
  }

  pub(crate) fn get(&mut self, seg_idx: u64, need_write: bool) -> Option<(Rc<File>, u64)> {
    let entry = self.entries.get(&seg_idx)?;
    if need_write && !entry.writable {
      return None;
    }
    let hit = (Rc::clone(&entry.file), entry.size_hint);
    self.touch(seg_idx);
    Some(hit)
  }

  pub(crate) fn take(&mut self, seg_idx: u64) -> Option<Rc<File>> {
    if let Some(pos) = self.lru.iter().position(|&id| id == seg_idx) {
      self.lru.remove(pos);
    }
    self.entries.remove(&seg_idx).map(|e| e.file)
  }

  pub(crate) fn insert(&mut self, seg_idx: u64, entry: CachedSeg, cap: usize) -> Vec<Rc<File>> {
    let mut evicted = Vec::new();
    if let Some(old) = self.entries.insert(seg_idx, entry) {
      evicted.push(old.file);
    }
    self.touch(seg_idx);
    while self.entries.len() > cap {
      let Some(victim_idx) = self.lru.pop_front() else {
        break;
      };
      if let Some(victim) = self.entries.remove(&victim_idx) {
        evicted.push(victim.file);
      }
    }
    evicted
  }

  pub(crate) fn update_size_hint(&mut self, seg_idx: u64, new_size: u64) {
    if let Some(entry) = self.entries.get_mut(&seg_idx) {
      entry.size_hint = entry.size_hint.max(new_size);
    }
  }

  pub(crate) fn set_size_hint(&mut self, seg_idx: u64, exact_size: u64) {
    if let Some(entry) = self.entries.get_mut(&seg_idx) {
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
