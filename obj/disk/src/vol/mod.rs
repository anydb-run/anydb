//! Dual `VolStore` backends (`RawBlockVol` and `DirSegVol`) with zero-config raw-device probing.

pub mod dir;
pub mod raw;

use std::io::{Error as StdIoError, ErrorKind as StdErrorKind};

use anydb_spi_obj::{VolErr, VolKind, VolResult, VolStore};
pub use dir::{DirFlushStats, DirSegVol};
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

pub(crate) fn map_vol_io(err: impl Into<StdIoError>) -> VolErr {
  let io = err.into();
  if io.kind() == StdErrorKind::Unsupported {
    VolErr::Unsupported(Box::from(io.to_string()))
  } else {
    VolErr::Io(Box::new(io))
  }
}
