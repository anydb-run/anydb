//! Shared integer and UTC billing-month validation helpers.

use core::str::from_utf8;

/// Parses one canonical unsigned 64-bit decimal without leading zeros or signs.
#[must_use]
pub fn parse_u64(raw: &[u8]) -> Option<u64> {
  if raw.is_empty() || raw.len() > 20 || !raw.iter().all(u8::is_ascii_digit) {
    return None;
  }
  if raw.len() > 1 && raw[0] == b'0' {
    return None;
  }
  from_utf8(raw).ok()?.parse().ok()
}

/// Parses one canonical positive unsigned 64-bit decimal.
#[must_use]
pub fn parse_nonzero_u64(raw: &[u8]) -> Option<u64> {
  parse_u64(raw).filter(|&value| value != 0)
}

/// Parses one canonical positive unsigned 32-bit decimal.
#[must_use]
pub fn parse_nonzero_u32(raw: &[u8]) -> Option<u32> {
  parse_nonzero_u64(raw).and_then(|value| u32::try_from(value).ok())
}

/// Whether a UTC billing month is valid (`YYYYMM`).
#[must_use]
pub fn valid_month(month: u32) -> bool {
  (100001..=999912).contains(&month) && (1..=12).contains(&(month % 100))
}
