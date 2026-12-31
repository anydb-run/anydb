//! Pure-value auto-increment cache configuration and validation.

use core::result;

use thiserror::Error;

/// Default number of resident auto-increment windows per core.
const DEFAULT_MAX_ENTRY: usize = 65_536;
/// Default idle lifetime of one cached window.
const DEFAULT_TTL_MS: u64 = 60_000;
/// Default first prefetch step.
const DEFAULT_MIN_STEP: u64 = 8;
/// Default largest step of a 64-bit sequence.
const DEFAULT_MAX_STEP: u64 = 32_768;
/// Default largest step of a 32-bit sequence.
const DEFAULT_MAX_STEP_I32: u64 = 4_096;

/// Validation error returned by [`AutoIdCfg::validate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum AutoIdCfgErr {
  /// A cache capacity is zero or does not fit the `u32` slot index.
  #[error("auto-id cache capacity {cap} is out of range")]
  Capacity {
    /// Requested capacity.
    cap: usize,
  },
  /// A configuration parameter violates one invariant.
  #[error("invalid auto-id configuration: {reason}")]
  Config {
    /// Human-readable reason.
    reason: &'static str,
  },
}

/// Tuning of one bounded auto-increment window cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoIdCfg {
  /// Hard upper bound on resident windows.
  pub max_entry: usize,
  /// Idle lifetime shared by the cache entry and the step observation window.
  pub ttl_ms: u64,
  /// First step of a cold window.
  pub min_step: u64,
  /// Largest step of a 64-bit sequence.
  pub max_step: u64,
  /// Largest step of a 32-bit sequence.
  pub max_step_i32: u64,
}

impl Default for AutoIdCfg {
  fn default() -> Self {
    Self {
      max_entry: DEFAULT_MAX_ENTRY,
      ttl_ms: DEFAULT_TTL_MS,
      min_step: DEFAULT_MIN_STEP,
      max_step: DEFAULT_MAX_STEP,
      max_step_i32: DEFAULT_MAX_STEP_I32,
    }
  }
}

impl AutoIdCfg {
  /// Rejects values that would break the bounded-cache or step invariants.
  ///
  /// # Errors
  ///
  /// Returns [`AutoIdCfgErr`] if any capacity, TTL, or step bound is invalid.
  pub fn validate(self) -> result::Result<(), AutoIdCfgErr> {
    if self.max_entry == 0 || self.max_entry >= u32::MAX as usize {
      return Err(AutoIdCfgErr::Capacity {
        cap: self.max_entry,
      });
    }
    if self.ttl_ms == 0 {
      return Err(AutoIdCfgErr::Config {
        reason: "ttl_ms must be positive",
      });
    }
    if self.min_step == 0 {
      return Err(AutoIdCfgErr::Config {
        reason: "min_step must be positive",
      });
    }
    if self.max_step < self.min_step || self.max_step_i32 < self.min_step {
      return Err(AutoIdCfgErr::Config {
        reason: "max_step must not be below min_step",
      });
    }
    if self.max_step > i64::MAX as u64 || self.max_step_i32 > i32::MAX as u64 {
      return Err(AutoIdCfgErr::Config {
        reason: "max_step must fit its identifier width",
      });
    }
    Ok(())
  }
}
