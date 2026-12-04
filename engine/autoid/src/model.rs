//! Configuration, cache key and identifier type of the auto-increment layer.

use crate::error::{AutoIdErr, Result};

/// Default number of resident auto-increment windows per core.
pub const DEFAULT_MAX_ENTRY: usize = 65_536;
/// Default idle lifetime of one cached window.
pub const DEFAULT_TTL_MS: u64 = 60_000;
/// Default first prefetch step.
pub const DEFAULT_MIN_STEP: u64 = 8;
/// Default largest step of a 64-bit sequence.
pub const DEFAULT_MAX_STEP: u64 = 32_768;
/// Default largest step of a 32-bit sequence.
pub const DEFAULT_MAX_STEP_I32: u64 = 4_096;

/// Tuning of one [`crate::BoundedAutoIdCache`].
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
  pub fn validate(self) -> Result<()> {
    if self.max_entry == 0 || self.max_entry >= u32::MAX as usize {
      return Err(AutoIdErr::Capacity {
        cap: self.max_entry,
      });
    }
    if self.ttl_ms == 0 {
      return Err(AutoIdErr::Config {
        reason: "ttl_ms must be positive",
      });
    }
    if self.min_step == 0 {
      return Err(AutoIdErr::Config {
        reason: "min_step must be positive",
      });
    }
    if self.max_step < self.min_step || self.max_step_i32 < self.min_step {
      return Err(AutoIdErr::Config {
        reason: "max_step must not be below min_step",
      });
    }
    if self.max_step > i64::MAX as u64 || self.max_step_i32 > i64::MAX as u64 {
      return Err(AutoIdErr::Config {
        reason: "max_step must fit a signed identifier",
      });
    }
    Ok(())
  }
}

/// Identity of one independent auto-increment sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AutoIdKey {
  /// Tenant owning the sequence.
  pub tenant_id: u64,
  /// Database owning the sequence.
  pub db_id: u64,
  /// Sequence identifier, such as `table_id` combined with a column number.
  pub seq_id: u64,
}

impl AutoIdKey {
  /// Builds one sequence identity.
  #[inline]
  pub const fn new(tenant_id: u64, db_id: u64, seq_id: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      seq_id,
    }
  }
}

/// Value domain of one auto-increment sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AutoIdKind {
  /// `SERIAL` / `INT4` sequence.
  Int4,
  /// `BIGSERIAL` / `INT8` sequence.
  Int8,
}

impl AutoIdKind {
  /// Largest identifier this type can represent.
  #[inline]
  pub const fn max_val(self) -> i64 {
    match self {
      Self::Int4 => i32::MAX as i64,
      Self::Int8 => i64::MAX,
    }
  }
}
