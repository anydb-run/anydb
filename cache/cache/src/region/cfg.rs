//! Configuration, recovery modes, and error types for [`super::RegionCache`].

use std::{io::Error as StdIoError, path::PathBuf, rc::Rc};

use hio_fs::IoSched;
use thiserror::Error;

const DEFAULT_WRITE_BUF_BYTE: usize = 64 * 1024;
const DEFAULT_RECOVER_WINDOW_BYTE: usize = 64 * 1024;
const DEFAULT_FIXED_SLOTS: usize = 8;
const DEFAULT_FIXED_BLOCK_SIZE: usize = 64 * 1024;

/// Startup recovery mode when opening existing region files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RecoverMode {
  /// Skip replaying existing region files and start empty on open.
  None,
  /// Strictly validate all committed 4 KiB batches and safely truncate only an uncommitted torn tail (default).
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

/// Configuration for [`super::RegionCache`].
#[derive(Clone)]
pub struct RegionCfg {
  /// Directory storing `region_XXXX.acache` files.
  pub root: PathBuf,
  /// Number of fixed-size regions (must be `in 2..=1024`).
  pub region_cnt: usize,
  /// Aligned bytes per region file (must be a multiple of `io_align().max(4096)` and `>= 2 * align`).
  pub region_byte: u64,
  /// In-memory write staging threshold in bytes (`0` flushes on every `put`).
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
}

impl RegionCfg {
  /// Builds a configuration with Foyer-aligned defaults checked on [`super::RegionCache::open`].
  pub fn new(root: impl Into<PathBuf>, region_cnt: usize, region_byte: u64) -> Self {
    let default_write_buf = DEFAULT_WRITE_BUF_BYTE.min(region_byte.saturating_sub(4096) as usize);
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
}
