//! Wire/key mapping for PostgreSQL `date` day counts and infinities.

/// Smallest finite PostgreSQL date day count (excluding the `i32::MIN` `-infinity` sentinel).
const FINITE_DATE_MIN: i64 = i32::MIN as i64 + 1;

/// Largest finite PostgreSQL date day count (excluding the `i32::MAX` `infinity` sentinel).
const FINITE_DATE_MAX: i64 = i32::MAX as i64 - 1;

/// Maps a PostgreSQL `date` day count onto the signed wire/key space.
///
/// `i32::MIN` and `i32::MAX` are the `-infinity`/`+infinity` sentinels,
/// promoted to `i64::MIN`/`i64::MAX` so finite day counts never collide with
/// them and index order stays strictly ascending.
#[inline]
pub const fn encode_date_wire(days: i32) -> i64 {
  match days {
    i32::MIN => i64::MIN,
    i32::MAX => i64::MAX,
    _ => days as i64,
  }
}

/// Reverses [`encode_date_wire`], rejecting out-of-range and unpromoted sentinel values.
///
/// Only `i64::MIN`, `i64::MAX`, and the open finite interval
/// `(i32::MIN + 1)..=(i32::MAX - 1)` are accepted; `i32::MIN as i64`,
/// `i32::MAX as i64`, and values outside the promoted range return `None`.
#[inline]
pub const fn decode_date_wire(wire: i64) -> Option<i32> {
  match wire {
    i64::MIN => Some(i32::MIN),
    i64::MAX => Some(i32::MAX),
    FINITE_DATE_MIN..=FINITE_DATE_MAX => Some(wire as i32),
    _ => None,
  }
}
