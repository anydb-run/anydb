//! Tier profiles, codec wire tags, and extensible compression policy hooks.

use core::time::Duration;

use crate::error::CodecError;

/// Minimum raw input size eligible for compression (64 B).
pub const MIN_COMPRESS_INPUT_BYTES: usize = 64;

/// Default right-shift divisor for minimum savings (`raw_len - (raw_len >> 5)`, ~3.125%).
pub const DEFAULT_SAVINGS_SHIFT: u8 = 5;

/// Default maximum uncompressed frame length accepted during decode (64 MiB).
pub const DEFAULT_MAX_FRAME_RAW_BYTES: usize = 64 * 1024 * 1024;

/// Default Zstandard decode window log cap (`1 << 24` = 16 MiB).
pub const DEFAULT_MAX_WINDOW_LOG: u8 = 24;

/// Default cooperative executor slice budget in microseconds (400 us).
pub const DEFAULT_TIME_BUDGET_US: u64 = 400;

/// Default steady-state per-core scratch capacity retained between calls (512 KiB).
pub const DEFAULT_SCRATCH_RETAIN_BYTES: usize = 512 * 1024;

/// Compression codec identifier matching `anydb_spi_obj::CodecKind` wire tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum CodecKind {
  /// Uncompressed raw bytes.
  #[default]
  Raw = 0,
  /// Raw-block LZ4 compression without redundant inner length prefix.
  Lz4Fast = 1,
  /// Standalone pure-Rust Zstandard frame.
  MzstdFrame = 2,
  /// Zstandard sub-block sharing a segment dictionary (`dict_id`).
  MzstdSolidSubBlock = 3,
}

impl CodecKind {
  /// Canonical wire/on-disk tag byte.
  #[inline]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Parses a canonical tag byte into [`CodecKind`].
  #[inline]
  pub const fn from_tag(tag: u8) -> Result<Self, CodecError> {
    match tag {
      0 => Ok(Self::Raw),
      1 => Ok(Self::Lz4Fast),
      2 => Ok(Self::MzstdFrame),
      3 => Ok(Self::MzstdSolidSubBlock),
      other => Err(CodecError::UnknownCodecTag(other)),
    }
  }
}

/// Storage tier compression profile preset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TierProfile {
  /// Hot foreground path favoring minimal latency (`Lz4Fast`).
  #[default]
  Hot,
  /// Hot path using ultra-fast negative-level Zstandard (`MzstdFrame` level `-1`).
  HotZstd,
  /// Warm tier balancing ratio and throughput (`MzstdFrame` level `3`).
  Warm,
  /// Cold / archival tier favoring ratio (`MzstdFrame` level `9`).
  Cold,
  /// Caller-tuned codec and compression level.
  Custom {
    /// Target codec when input passes entropy and size thresholds.
    codec: CodecKind,
    /// Zstandard compression level (ignored for `Raw` and `Lz4Fast`).
    zstd_level: i32,
  },
}

/// Extensible policy controlling codec selection, limits, shared dictionaries, and CPU budget.
pub trait CodecPolicy {
  /// Selects target codec for an input of `raw_len` bytes in `tier`.
  fn select_codec(&self, raw_len: usize, tier: TierProfile) -> CodecKind {
    if raw_len < self.min_compress_bytes() {
      return CodecKind::Raw;
    }
    match tier {
      TierProfile::Hot => CodecKind::Lz4Fast,
      TierProfile::HotZstd | TierProfile::Warm | TierProfile::Cold => CodecKind::MzstdFrame,
      TierProfile::Custom { codec, .. } => codec,
    }
  }

  /// Returns Zstandard compression level for `tier`.
  fn zstd_level(&self, tier: TierProfile) -> i32 {
    match tier {
      TierProfile::Hot => 1,
      TierProfile::HotZstd => -1,
      TierProfile::Warm => 3,
      TierProfile::Cold => 9,
      TierProfile::Custom { zstd_level, .. } => zstd_level,
    }
  }

  /// Minimum raw length below which payloads remain `Raw`.
  fn min_compress_bytes(&self) -> usize {
    MIN_COMPRESS_INPUT_BYTES
  }

  /// Shift `s` enforcing `stored_len < raw_len - (raw_len >> s)` when `min_saving_bps() == 0`.
  fn savings_shift(&self) -> u8 {
    DEFAULT_SAVINGS_SHIFT
  }

  /// Minimum net savings in basis points (`0` defers to [`CodecPolicy::savings_shift`]).
  fn min_saving_bps(&self) -> u16 {
    0
  }

  /// Maximum encoded length allowed to retain compression over `Raw`.
  ///
  /// A `savings_shift` of at least `usize::BITS` is treated as a shift of `0`, which
  /// leaves `max_stored_len` equal to `raw_len` instead of overflowing.
  fn max_stored_len(&self, raw_len: usize) -> usize {
    let bps = self.min_saving_bps();
    if bps == 0 {
      let shift = self.savings_shift();
      let drop = if u32::from(shift) >= usize::BITS {
        0
      } else {
        raw_len >> shift
      };
      raw_len.saturating_sub(drop)
    } else {
      let keep = 10_000_u128.saturating_sub(u128::from(bps));
      ((raw_len as u128 * keep) / 10_000) as usize
    }
  }

  /// Reports whether a payload compressed to `stored_len` bytes is worth keeping
  /// instead of falling back to `Raw`.
  ///
  /// When `min_saving_bps() == 0` the threshold is strict (`stored_len < max_stored_len`),
  /// otherwise it is inclusive (`stored_len <= max_stored_len`).
  #[inline]
  fn accepts_compressed(&self, raw_len: usize, stored_len: usize) -> bool {
    let max_stored = self.max_stored_len(raw_len);
    if self.min_saving_bps() == 0 {
      stored_len < max_stored
    } else {
      stored_len <= max_stored
    }
  }

  /// Maximum uncompressed payload length permitted during decompression.
  fn max_frame_raw_bytes(&self) -> usize {
    DEFAULT_MAX_FRAME_RAW_BYTES
  }

  /// Maximum Zstandard decoder window log (`10..=30`).
  fn max_window_log(&self) -> u8 {
    DEFAULT_MAX_WINDOW_LOG
  }

  /// Cooperative batch execution slice budget before yielding.
  fn time_budget(&self) -> Duration {
    Duration::from_micros(DEFAULT_TIME_BUDGET_US)
  }

  /// Optional segment-shared dictionary identifier (`0` means no shared dictionary).
  fn dict_id(&self, _tier: TierProfile) -> u32 {
    0
  }
}

/// Default tiered compression policy (`Hot` -> LZ4, `Warm` -> Zstd L3, `Cold` -> Zstd L9).
#[derive(Debug, Clone, Copy)]
pub struct DefaultCodecPolicy {
  /// Minimum input length eligible for compression.
  pub min_compress_bytes: usize,
  /// Shift controlling minimum compression savings (`raw_len >> savings_shift`).
  pub savings_shift: u8,
  /// Minimum net savings in basis points (`0` defers to `savings_shift`).
  pub min_saving_bps: u16,
  /// Hard cap on uncompressed frame output size.
  pub max_frame_raw_bytes: usize,
  /// Maximum Zstandard decoder window log.
  pub max_window_log: u8,
  /// Cooperative batch time slice budget.
  pub time_budget: Duration,
}

impl DefaultCodecPolicy {
  /// Creates a default policy with standard limits and 400 us yield budget.
  pub const fn new() -> Self {
    Self {
      min_compress_bytes: MIN_COMPRESS_INPUT_BYTES,
      savings_shift: DEFAULT_SAVINGS_SHIFT,
      min_saving_bps: 0,
      max_frame_raw_bytes: DEFAULT_MAX_FRAME_RAW_BYTES,
      max_window_log: DEFAULT_MAX_WINDOW_LOG,
      time_budget: Duration::from_micros(DEFAULT_TIME_BUDGET_US),
    }
  }

  /// Configures a minimum net savings threshold in basis points (e.g. `1_000` for 10%).
  #[inline]
  #[must_use]
  pub const fn with_min_saving_bps(mut self, bps: u16) -> Self {
    self.min_saving_bps = bps;
    self
  }
}

impl Default for DefaultCodecPolicy {
  fn default() -> Self {
    Self::new()
  }
}

impl CodecPolicy for DefaultCodecPolicy {
  #[inline]
  fn min_compress_bytes(&self) -> usize {
    self.min_compress_bytes
  }

  #[inline]
  fn savings_shift(&self) -> u8 {
    self.savings_shift
  }

  #[inline]
  fn min_saving_bps(&self) -> u16 {
    self.min_saving_bps
  }

  #[inline]
  fn max_frame_raw_bytes(&self) -> usize {
    self.max_frame_raw_bytes
  }

  #[inline]
  fn max_window_log(&self) -> u8 {
    self.max_window_log
  }

  #[inline]
  fn time_budget(&self) -> Duration {
    self.time_budget
  }
}
