//! TiKV Row v2 integer widths and packed temporal values.
//!
//! Row v2 stores signed and unsigned integers in the narrowest little-endian
//! width that preserves the value: one, two, four or eight bytes.
//!
//! TiDB coprocessor responses carry date and timestamp cells in a packed
//! `Time(u64)` layout. [`MyTime::unpack_chunk_bit`] reads that chunk layout and
//! [`MyTime::to_unix_day`] / [`MyTime::to_unix_micro`] place a validated civil
//! value on the Unix timeline.

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// Nanoseconds in one microsecond.
pub const NANO_PER_MICRO: i64 = 1_000;

/// Microseconds in one second.
const MICRO_PER_SEC: i64 = 1_000_000;
/// Microseconds in one civil day.
const MICRO_PER_DAY: i64 = 86_400 * MICRO_PER_SEC;
/// Largest valid microsecond within one second.
const MICRO_MAX: u32 = 1_000_000;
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

/// Appends one signed integer in the minimal Row v2 little-endian width.
pub fn encode_v2_i64<B: TupleBuf>(value: i64, out: &mut B) {
  if let Ok(value) = i8::try_from(value) {
    out.push(value as u8);
  } else if let Ok(value) = i16::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else if let Ok(value) = i32::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else {
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Reads one signed Row v2 integer stored in one, two, four or eight bytes.
pub fn decode_v2_i64(raw: &[u8]) -> Result<i64> {
  Ok(match raw.len() {
    1 => i64::from(raw[0] as i8),
    2 => i64::from(i16::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "i16 v2 integer",
        actual: raw.len(),
      }
    })?)),
    4 => i64::from(i32::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "i32 v2 integer",
        actual: raw.len(),
      }
    })?)),
    8 => i64::from_le_bytes(raw.try_into().map_err(|_| Error::InvalidLength {
      kind: "i64 v2 integer",
      actual: raw.len(),
    })?),
    _ => {
      return Err(Error::InvalidLength {
        kind: "signed v2 integer",
        actual: raw.len(),
      });
    }
  })
}

/// Appends one unsigned integer in the minimal Row v2 little-endian width.
pub fn encode_v2_u64<B: TupleBuf>(value: u64, out: &mut B) {
  if let Ok(value) = u8::try_from(value) {
    out.push(value);
  } else if let Ok(value) = u16::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else if let Ok(value) = u32::try_from(value) {
    out.extend_from_slice(&value.to_le_bytes());
  } else {
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Reads one unsigned Row v2 integer stored in one, two, four or eight bytes.
pub fn decode_v2_u64(raw: &[u8]) -> Result<u64> {
  Ok(match raw.len() {
    1 => u64::from(raw[0]),
    2 => u64::from(u16::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "u16 v2 integer",
        actual: raw.len(),
      }
    })?)),
    4 => u64::from(u32::from_le_bytes(raw.try_into().map_err(|_| {
      Error::InvalidLength {
        kind: "u32 v2 integer",
        actual: raw.len(),
      }
    })?)),
    8 => u64::from_le_bytes(raw.try_into().map_err(|_| Error::InvalidLength {
      kind: "u64 v2 integer",
      actual: raw.len(),
    })?),
    _ => {
      return Err(Error::InvalidLength {
        kind: "unsigned v2 integer",
        actual: raw.len(),
      });
    }
  })
}

/// One MySQL civil date-time before packing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MyTime {
  /// Gregorian year.
  pub year: u32,
  /// Month in `0..=12`.
  pub month: u32,
  /// Day of month in `0..=31`.
  pub day: u32,
  /// Hour in `0..=23`.
  pub hour: u32,
  /// Minute in `0..=59`.
  pub minute: u32,
  /// Second in `0..=59`.
  pub second: u32,
  /// Microsecond in `0..=999_999`.
  pub micro: u32,
}

impl MyTime {
  /// The all-zero value, which TiKV encodes as a single zero `u64`.
  pub(crate) const ZERO: Self = Self {
    year: 0,
    month: 0,
    day: 0,
    hour: 0,
    minute: 0,
    second: 0,
    micro: 0,
  };

  /// Unpacks TiKV's Row v2 `u64` layout into the civil fields.
  #[inline]
  pub const fn unpack(packed: u64) -> Self {
    if packed == 0 {
      return Self::ZERO;
    }
    let ymdhms = packed >> 24;
    let ymd = ymdhms >> 17;
    let ym = ymd >> 5;
    let hms = ymdhms & ((1_u64 << 17) - 1);
    Self {
      day: (ymd & ((1_u64 << 5) - 1)) as u32,
      month: (ym % 13) as u32,
      year: (ym / 13) as u32,
      second: (hms & ((1_u64 << 6) - 1)) as u32,
      minute: ((hms >> 6) & ((1_u64 << 6) - 1)) as u32,
      hour: (hms >> 12) as u32,
      micro: (packed & ((1_u64 << 24) - 1)) as u32,
    }
  }

  /// Unpacks one TiKV `TypeChunk` `Time(u64)` bit layout into the civil fields.
  ///
  /// The bit packs `year 63..50`, `month 49..46`, `day 45..41`,
  /// `hour 40..36`, `minute 35..30`, `second 29..24`, `micro 23..4` and
  /// `fsp` plus time type in `3..0`.
  #[inline]
  pub const fn unpack_chunk_bit(bit: u64) -> Self {
    Self {
      year: ((bit >> 50) & 0x3FFF) as u32,
      month: ((bit >> 46) & 0x0F) as u32,
      day: ((bit >> 41) & 0x1F) as u32,
      hour: ((bit >> 36) & 0x1F) as u32,
      minute: ((bit >> 30) & 0x3F) as u32,
      second: ((bit >> 24) & 0x3F) as u32,
      micro: ((bit >> 4) & 0xF_FFFF) as u32,
    }
  }

  /// Days since the Unix epoch after validating the Gregorian calendar.
  ///
  /// Rejects year zero, months outside `1..=12`, days past the end of the
  /// month, and out-of-range time fields with [`Error::Temporal`].
  pub fn to_unix_day(self) -> Result<i32> {
    self.check_calendar()?;
    let day = day_from_civil(self.year, self.month, self.day);
    i32::try_from(day).map_err(|_| Error::Temporal("year"))
  }

  /// Microseconds since the Unix epoch after validating the calendar.
  ///
  /// Returns [`Error::Temporal`] when a field is invalid or the result does
  /// not fit `i64`.
  pub fn to_unix_micro(self) -> Result<i64> {
    let day = i64::from(self.to_unix_day()?);
    let second =
      i64::from(self.hour) * 3_600 + i64::from(self.minute) * 60 + i64::from(self.second);
    day
      .checked_mul(MICRO_PER_DAY)
      .and_then(|micro| micro.checked_add(second * MICRO_PER_SEC))
      .and_then(|micro| micro.checked_add(i64::from(self.micro)))
      .ok_or(Error::Temporal("unix microsecond overflow"))
  }

  /// Checks the civil fields against the proleptic Gregorian calendar.
  fn check_calendar(self) -> Result<()> {
    if self.year == 0 {
      return Err(Error::Temporal("year"));
    }
    if self.month == 0 || self.month > 12 {
      return Err(Error::Temporal("month"));
    }
    if self.day == 0 || self.day > day_in_month(self.year, self.month) {
      return Err(Error::Temporal("day"));
    }
    if self.hour >= 24 {
      return Err(Error::Temporal("hour"));
    }
    if self.minute >= 60 {
      return Err(Error::Temporal("minute"));
    }
    if self.second >= 60 {
      return Err(Error::Temporal("second"));
    }
    if self.micro >= MICRO_MAX {
      return Err(Error::Temporal("microsecond"));
    }
    Ok(())
  }
}

/// Days in one Gregorian month, accounting for leap years.
const fn day_in_month(year: u32, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
    2 => 28,
    _ => 0,
  }
}

/// Days from 1970-01-01 to a validated proleptic Gregorian date.
///
/// Howard Hinnant's civil-to-day algorithm, kept in `i64` so the public
/// `year` field cannot silently overflow the `i32` result.
fn day_from_civil(year: u32, month: u32, day: u32) -> i64 {
  let year = i64::from(year) - if month <= 2 { 1 } else { 0 };
  let era = year / 400;
  let yoe = year - era * 400;
  let month = i64::from(month);
  let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}
