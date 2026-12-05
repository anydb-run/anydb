//! TiKV Row v2 integers, `Duration` payloads and the packed MySQL `Time`.
//!
//! Row v2 stores signed and unsigned integers in the narrowest little-endian
//! width that preserves the value: one, two, four or eight bytes. `Duration`
//! uses the signed form over nanoseconds, and `Time`/`Date`/`Timestamp` share
//! the packed `u64` produced by `MyTime::to_packed_u64`.

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// Nanoseconds in one microsecond.
pub const NANO_PER_MICRO: i64 = 1_000;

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

/// Appends a `Duration` in nanoseconds using the Row v2 signed width.
#[inline]
pub fn encode_duration<B: TupleBuf>(nano: i64, out: &mut B) {
  encode_v2_i64(nano, out);
}

/// Reads a `Duration` in nanoseconds from its Row v2 signed width.
#[inline]
pub fn decode_duration(raw: &[u8]) -> Result<i64> {
  decode_v2_i64(raw)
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

  /// Packs the civil fields into TiKV's `u64` layout.
  #[inline]
  pub(crate) const fn pack(self) -> u64 {
    if self.year == 0
      && self.month == 0
      && self.day == 0
      && self.hour == 0
      && self.minute == 0
      && self.second == 0
      && self.micro == 0
    {
      return 0;
    }
    let ymd = ((self.year as u64 * 13 + self.month as u64) << 5) | self.day as u64;
    let hms = ((self.hour as u64) << 12) | ((self.minute as u64) << 6) | self.second as u64;
    (((ymd << 17) | hms) << 24) | self.micro as u64
  }

  /// Unpacks TiKV's `u64` layout into the civil fields.
  #[inline]
  pub(crate) const fn unpack(packed: u64) -> Self {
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
}

/// Appends one packed MySQL `Time` using the Row v2 unsigned width.
#[inline]
pub fn encode_my_time<B: TupleBuf>(time: MyTime, out: &mut B) {
  encode_v2_u64(time.pack(), out);
}

/// Reads one packed MySQL `Time` from its Row v2 unsigned width.
#[inline]
pub fn decode_my_time(raw: &[u8]) -> Result<MyTime> {
  Ok(MyTime::unpack(decode_v2_u64(raw)?))
}
