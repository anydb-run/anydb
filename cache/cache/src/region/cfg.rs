//! Configuration, recovery modes, and error types for [`super::RegionCache`].

use std::{io::Error as StdIoError, path::PathBuf, rc::Rc};

use hio_buf::io_align;
use hio_fs::IoSched;
use thiserror::Error;

const DEFAULT_WRITE_BUF_BYTE: usize = 64 * 1024;
const DEFAULT_RECOVER_WINDOW_BYTE: usize = 64 * 1024;
const DEFAULT_FIXED_SLOTS: usize = 8;
const DEFAULT_FIXED_BLOCK_SIZE: usize = 64 * 1024;
const DEFAULT_RECLAIM_INVALID_RATIO_PCT: u8 = 50;
const DEFAULT_REINSERT_MAX_BYTE: usize = 64 * 1024;
const DEFAULT_HOT_HIT_THRESHOLD: u8 = 2;

/// Startup recovery mode when opening existing region files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RecoverMode {
  /// Skip replaying existing region files and start empty on open.
  None,
  /// Preserve verified prefix batches, truncate and quarantine any corrupt region for reset on rotation (default).
  ///
  /// This mode is designed for immutable block caches (such as `HybridCache` with monotonic,
  /// non-reused keys). For mutable overwrite/delete workloads, verified lower-epoch regions are
  /// retained when a higher-epoch region has mid-region corruption or a corrupt header without a
  /// configured `dataset_id`, so a lost higher-epoch tombstone or overwrite cannot suppress older
  /// retained entries.
  #[default]
  Safe,
  /// Fail `open` with [`DiskCacheErr::Corrupt`] on any header, tail, or CRC mismatch.
  Strict,
}

/// Errors produced by [`super::RegionCache`] initialization or unrecoverable I/O.
#[derive(Debug, Error)]
pub enum DiskCacheErr {
  /// Region count, alignment, or byte size violated bounds.
  #[error("invalid region cache configuration")]
  InvalidCfg,
  /// Entry exceeded the capacity of a single region or max frame budget.
  #[error("entry exceeds single region byte capacity")]
  EntryTooLarge,
  /// Startup recovery or verified lookup observed corrupted metadata or frame data.
  #[error("corrupt region cache frame or metadata")]
  Corrupt,
  /// Underlying filesystem error.
  #[error("disk cache io error: {0}")]
  Io(#[from] Box<StdIoError>),
}

impl DiskCacheErr {
  /// Clones the structured error variant without collapsing into plain strings.
  #[must_use]
  pub(crate) fn clone_err(&self) -> Self {
    match self {
      Self::InvalidCfg => Self::InvalidCfg,
      Self::EntryTooLarge => Self::EntryTooLarge,
      Self::Corrupt => Self::Corrupt,
      Self::Io(err) => Self::Io(Box::new(StdIoError::new(err.kind(), err.to_string()))),
    }
  }
}

/// Convenience result alias for disk cache operations.
pub type DiskCacheResult<T> = Result<T, DiskCacheErr>;

#[inline]
const fn is_zero_16(bytes: &[u8; 16]) -> bool {
  u128::from_le_bytes(*bytes) == 0
}

/// Non-reusable cluster and dataset history generation binding for [`super::RegionCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DatasetIdentity {
  /// Cluster or backing volume identifier (`[0; 16]` disallowed).
  pub cluster_id: [u8; 16],
  /// Non-reusable dataset history / lineage identifier (`[0; 16]` disallowed).
  pub history_id: [u8; 16],
  /// Monotonic dataset generation / incarnation counter (`0` disallowed).
  pub generation: u64,
}

impl DatasetIdentity {
  /// Creates a validated dataset identity, returning `None` if any component is zero.
  #[must_use]
  pub const fn new(cluster_id: [u8; 16], history_id: [u8; 16], generation: u64) -> Option<Self> {
    let cand = Self {
      cluster_id,
      history_id,
      generation,
    };
    if cand.is_valid() { Some(cand) } else { None }
  }

  /// Returns `true` when cluster, history, and generation are all non-zero.
  #[must_use]
  pub const fn is_valid(&self) -> bool {
    !is_zero_16(&self.cluster_id) && !is_zero_16(&self.history_id) && self.generation != 0
  }
}

/// Configuration for [`super::RegionCache`].
#[derive(Clone)]
pub struct RegionCfg {
  /// Directory storing `region_XXXX.acache` files.
  pub root: PathBuf,
  /// Number of fixed-size regions (must be `in 2..=1024`).
  pub region_cnt: usize,
  /// Aligned bytes per region file (must be a multiple of `io_align()` and `>= 2 * align`).
  pub region_byte: u64,
  /// In-memory write staging threshold in bytes (`0` flushes on every `put`).
  /// Defaults to 64 KiB or the space after the aligned header, whichever is smaller.
  pub write_buf_byte: usize,
  /// Aligned window size used during startup recovery scans.
  pub recover_window_byte: usize,
  /// Request `O_DIRECT` / `F_NOCACHE` unbuffered I/O on region handles.
  pub direct: bool,
  /// Registered fixed buffer slots (`0` disables `FixedBufPool`).
  pub fixed_buf_slots: usize,
  /// Byte capacity per registered fixed buffer slot (aligned to [`hio_buf::io_align`]).
  pub fixed_buf_block_size: usize,
  /// Startup recovery strategy on existing region files.
  pub recover_mode: RecoverMode,
  /// Optional shared I/O priority scheduler (`IoSched`).
  pub io_sched: Option<Rc<IoSched>>,
  /// Optional cluster + dataset history generation bound to every region superblock.
  pub dataset_id: Option<DatasetIdentity>,
  /// Minimum invalid-bytes percentage (`0..=100`) for invalid-ratio victim selection.
  pub reclaim_invalid_ratio_pct: u8,
  /// Per-reclaim hot-block reinsertion byte budget (`0` disables hot-block reinsertion).
  pub reinsert_max_bytes: usize,
  /// Minimum read hits (`>= 1`) required for a live entry to qualify for reinsertion.
  pub hot_hit_threshold: u8,
}

/// The first sector is reserved for the region header.
pub(super) fn payload_capacity(region_byte: u64, align: usize) -> u64 {
  region_byte.saturating_sub(align as u64)
}

impl RegionCfg {
  /// Builds a configuration with Foyer-aligned defaults checked on [`super::RegionCache::open`].
  pub fn new(root: impl Into<PathBuf>, region_cnt: usize, region_byte: u64) -> Self {
    let payload_cap = payload_capacity(region_byte, io_align());
    let default_write_buf = payload_cap.min(DEFAULT_WRITE_BUF_BYTE as u64) as usize;
    let default_reinsert_max = (payload_cap / 2).min(DEFAULT_REINSERT_MAX_BYTE as u64) as usize;
    Self {
      root: root.into(),
      region_cnt,
      region_byte,
      write_buf_byte: default_write_buf,
      recover_window_byte: DEFAULT_RECOVER_WINDOW_BYTE,
      direct: true,
      fixed_buf_slots: DEFAULT_FIXED_SLOTS,
      fixed_buf_block_size: DEFAULT_FIXED_BLOCK_SIZE,
      recover_mode: RecoverMode::Safe,
      io_sched: None,
      dataset_id: None,
      reclaim_invalid_ratio_pct: DEFAULT_RECLAIM_INVALID_RATIO_PCT,
      reinsert_max_bytes: default_reinsert_max,
      hot_hit_threshold: DEFAULT_HOT_HIT_THRESHOLD,
    }
  }

  /// Sets the staging write buffer flush threshold (`0` flushes every `put`).
  #[must_use]
  pub fn with_write_buf_byte(mut self, write_buf_byte: usize) -> Self {
    self.write_buf_byte = write_buf_byte;
    self
  }

  /// Sets the aligned window byte size for bounded-memory startup recovery.
  #[must_use]
  pub fn with_recover_window_byte(mut self, recover_window_byte: usize) -> Self {
    self.recover_window_byte = recover_window_byte;
    self
  }

  /// Configures whether region files request unbuffered `O_DIRECT` transfers.
  #[must_use]
  pub fn with_direct(mut self, direct: bool) -> Self {
    self.direct = direct;
    self
  }

  /// Configures `FixedBufPool` slot count and block size (`0` slots disables fixed buffers).
  #[must_use]
  pub fn with_fixed_buf_pool(mut self, slots: usize, block_size: usize) -> Self {
    self.fixed_buf_slots = slots;
    self.fixed_buf_block_size = block_size;
    self
  }

  /// Sets startup recovery behavior (`None`, `Safe`, or `Strict`).
  #[must_use]
  pub fn with_recover_mode(mut self, recover_mode: RecoverMode) -> Self {
    self.recover_mode = recover_mode;
    self
  }

  /// Binds a shared [`IoSched`] instance for foreground/background I/O separation.
  #[must_use]
  pub fn with_io_sched(mut self, sched: Rc<IoSched>) -> Self {
    self.io_sched = Some(sched);
    self
  }

  /// Binds every region superblock in this directory to a non-reusable [`DatasetIdentity`].
  #[must_use]
  pub fn with_dataset_id(mut self, dataset_id: DatasetIdentity) -> Self {
    self.dataset_id = Some(dataset_id);
    self
  }

  /// Sets the minimum invalid-bytes percentage (`0..=100`) for invalid-ratio victim selection.
  #[must_use]
  pub fn with_reclaim_invalid_ratio_pct(mut self, reclaim_invalid_ratio_pct: u8) -> Self {
    self.reclaim_invalid_ratio_pct = reclaim_invalid_ratio_pct;
    self
  }

  /// Sets the per-reclaim hot-block reinsertion byte budget (`0` disables reinsertion).
  #[must_use]
  pub fn with_reinsert_max_bytes(mut self, reinsert_max_bytes: usize) -> Self {
    self.reinsert_max_bytes = reinsert_max_bytes;
    self
  }

  /// Sets the minimum read-hit threshold (`>= 1`) required for hot-block reinsertion.
  #[must_use]
  pub fn with_hot_hit_threshold(mut self, hot_hit_threshold: u8) -> Self {
    self.hot_hit_threshold = hot_hit_threshold;
    self
  }
}
