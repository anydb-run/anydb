//! Billing arithmetic over `SYS_USAGE_*` counters.
//!
//! `storage_byte_sec` is a `u128`, so a long-lived tenant cannot overflow a
//! 64-bit counter. Idle databases write no empty bucket: the current logical
//! size is multiplied by the elapsed seconds when the view is read.

use crate::source::UsageCounter;

/// Seconds in one 30-day month used for GB-month pricing.
pub const BYTE_SEC_PER_GB_MONTH: f64 = 1_000_000_000.0 * 2_592_000.0;
/// Seconds in one 30-day month using binary gigabytes.
pub const BYTE_SEC_PER_GIB_MONTH: f64 = 1_073_741_824.0 * 2_592_000.0;

/// Byte-seconds with lazy carry-forward applied at `now_ts`.
pub fn carried_byte_sec(
  storage_byte: u64,
  rolled_byte_sec: u128,
  last_rollup_ts: i64,
  now_ts: i64,
) -> u128 {
  let elapsed = now_ts.saturating_sub(last_rollup_ts).max(0) as u128;
  rolled_byte_sec.saturating_add(u128::from(storage_byte).saturating_mul(elapsed))
}

/// Byte-seconds of one counter with lazy carry-forward.
pub fn counter_byte_sec(counter: &UsageCounter, now_ts: i64) -> u128 {
  counter.carried_byte_sec(now_ts)
}

/// GB-month value of `storage_bytes` held for `seconds`.
pub fn gb_month(storage_byte: u64, second: i64) -> f64 {
  storage_byte as f64 * second.max(0) as f64 / BYTE_SEC_PER_GB_MONTH
}

/// GiB-month value of `storage_bytes` held for `seconds`.
pub fn gib_month(storage_byte: u64, second: i64) -> f64 {
  storage_byte as f64 * second.max(0) as f64 / BYTE_SEC_PER_GIB_MONTH
}

/// CPU hour of a millisecond counter.
pub fn cpu_hour(cpu_ms: f64) -> f64 {
  cpu_ms / 3_600_000.0
}

/// PostgreSQL `pg_size_pretty` formatting.
pub fn pg_size_pretty(byte: i64) -> String {
  const UNIT_LI: [&str; 6] = ["bytes", "kB", "MB", "GB", "TB", "PB"];
  let sign = if byte < 0 { "-" } else { "" };
  let mut value = byte.unsigned_abs() as f64;
  let mut unit = 0_usize;
  while value >= 10240.0 && unit + 1 < UNIT_LI.len() {
    value /= 1024.0;
    unit += 1;
  }
  if unit == 0 {
    format!("{sign}{} {}", byte.unsigned_abs(), UNIT_LI[0])
  } else {
    let rounded = value.round();
    if (value - rounded).abs() < 0.05 {
      format!("{sign}{rounded:.0} {}", UNIT_LI[unit])
    } else {
      format!("{sign}{value:.1} {}", UNIT_LI[unit])
    }
  }
}
