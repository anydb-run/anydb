//! Strict RFC 5280 `UTCTime` and `GeneralizedTime` parser backed by `civil_date`.

use civil_date::{days_from_civil, days_in_month};

use crate::der::{TAG_GENERALIZED_TIME, TAG_UTC_TIME};

const UTC_LEN: usize = 13;
const GENERALIZED_LEN: usize = 15;
const SEC_PER_DAY: i64 = 86_400;

/// Decodes one RFC 5280 `Time` (`UTCTime` or `GeneralizedTime`) into Unix epoch seconds.
///
/// Rejects non-Zulu timestamps, non-digit fields, and invalid calendar dates
/// (such as February 31, April 31, or February 29 on a non-leap year).
#[must_use]
pub fn parse_x509_time_secs(tag: u8, time: &[u8]) -> Option<i64> {
  match tag {
    TAG_UTC_TIME => {
      if time.len() != UTC_LEN || *time.last()? != b'Z' {
        return None;
      }
      let year2 = dec2(time.get(0..2)?)?;
      let year = if year2 >= 50 {
        1900 + year2
      } else {
        2000 + year2
      };
      civil_utc_secs(year, time.get(2..UTC_LEN - 1)?)
    }
    TAG_GENERALIZED_TIME => {
      if time.len() != GENERALIZED_LEN || *time.last()? != b'Z' {
        return None;
      }
      let year = dec4(time.get(0..4)?)?;
      civil_utc_secs(year, time.get(4..GENERALIZED_LEN - 1)?)
    }
    _ => None,
  }
}

/// Decodes one RFC 5280 `Time` into non-negative Unix epoch milliseconds.
#[must_use]
pub fn parse_x509_time_ms(tag: u8, time: &[u8]) -> Option<u64> {
  let secs = parse_x509_time_secs(tag, time)?;
  u64::try_from(secs).ok()?.checked_mul(1_000)
}

fn civil_utc_secs(year: i64, rest: &[u8]) -> Option<i64> {
  if rest.len() != 10 {
    return None;
  }
  let month = dec2_u8(rest.get(0..2)?)?;
  let day = dec2_u8(rest.get(2..4)?)?;
  let hour = dec2_u8(rest.get(4..6)?)?;
  let minute = dec2_u8(rest.get(6..8)?)?;
  let second = dec2_u8(rest.get(8..10)?)?;
  let max_day = days_in_month(year, month);
  if max_day == 0 || day == 0 || day > max_day || hour > 23 || minute > 59 || second > 59 {
    return None;
  }
  let days = days_from_civil(year, month, day);
  days
    .checked_mul(SEC_PER_DAY)?
    .checked_add(i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second))
}

#[inline]
fn dec2_u8(bytes: &[u8]) -> Option<u8> {
  let [hi, lo] = *bytes else {
    return None;
  };
  let a = hi.checked_sub(b'0')?;
  let b = lo.checked_sub(b'0')?;
  if a > 9 || b > 9 {
    return None;
  }
  Some(a * 10 + b)
}

#[inline]
fn dec2(bytes: &[u8]) -> Option<i64> {
  dec2_u8(bytes).map(i64::from)
}

#[inline]
fn dec4(bytes: &[u8]) -> Option<i64> {
  Some(dec2(bytes.get(0..2)?)? * 100 + dec2(bytes.get(2..4)?)?)
}
