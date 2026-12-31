//! PostgreSQL fixed-width big-endian binary wire codecs for `date` (4B),
//! `time` (8B), `timetz` (12B), `timestamp` / `timestamptz` (8B), and
//! `interval` (16B).

use crate::{
  MICRO_PER_DAY, PgDate, PgInterval, PgTimestamp,
  error::{Error, Result},
  parse::MAX_TZ_OFFSET_SEC,
};

#[inline]
fn read_fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N]> {
  raw.try_into().map_err(|_| Error::InvalidBinaryLength {
    expected: N,
    actual: raw.len(),
  })
}

/// Decodes a 4-byte big-endian PostgreSQL `date` payload into [`PgDate`].
pub fn decode_date(raw: &[u8]) -> Result<PgDate> {
  let pg_day = i32::from_be_bytes(read_fixed::<4>(raw)?);
  PgDate::from_pg_day(pg_day)
}

/// Encodes [`PgDate`] into PostgreSQL's 4-byte big-endian `date` wire format.
pub fn encode_date(date: PgDate, out: &mut Vec<u8>) -> Result<()> {
  let pg_day = date.to_pg_day()?;
  out.extend_from_slice(&pg_day.to_be_bytes());
  Ok(())
}

/// Decodes an 8-byte big-endian PostgreSQL `time` payload into microseconds
/// since midnight (`0..=MICRO_PER_DAY`).
pub fn decode_time(raw: &[u8]) -> Result<i64> {
  let micro = i64::from_be_bytes(read_fixed::<8>(raw)?);
  if !(0..=MICRO_PER_DAY).contains(&micro) {
    return Err(Error::OutOfRange);
  }
  Ok(micro)
}

/// Encodes microseconds since midnight (`0..=MICRO_PER_DAY`) into PostgreSQL's
/// 8-byte big-endian `time` wire format.
pub fn encode_time(micro: i64, out: &mut Vec<u8>) -> Result<()> {
  if !(0..=MICRO_PER_DAY).contains(&micro) {
    return Err(Error::OutOfRange);
  }
  out.extend_from_slice(&micro.to_be_bytes());
  Ok(())
}

/// Decodes a 12-byte big-endian PostgreSQL `timetz` payload into
/// `(micro_since_midnight, offset_sec_east)`.
///
/// On the PostgreSQL wire, the trailing 4-byte signed zone is seconds west of
/// UTC, so its sign is inverted to seconds east of UTC.
pub fn decode_time_tz(raw: &[u8]) -> Result<(i64, i32)> {
  let bytes = read_fixed::<12>(raw)?;
  let micro = i64::from_be_bytes([
    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
  ]);
  if !(0..=MICRO_PER_DAY).contains(&micro) {
    return Err(Error::OutOfRange);
  }
  let zone_west = i32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
  let offset_east = zone_west.checked_neg().ok_or(Error::OutOfRange)?;
  if !(-MAX_TZ_OFFSET_SEC..=MAX_TZ_OFFSET_SEC).contains(&offset_east) {
    return Err(Error::OutOfRange);
  }
  Ok((micro, offset_east))
}

/// Encodes `(micro_since_midnight, offset_sec_east)` into PostgreSQL's 12-byte
/// big-endian `timetz` wire format (negating `offset_sec_east` to seconds west
/// of UTC).
pub fn encode_time_tz(micro: i64, offset_sec_east: i32, out: &mut Vec<u8>) -> Result<()> {
  if !(0..=MICRO_PER_DAY).contains(&micro) {
    return Err(Error::OutOfRange);
  }
  if !(-MAX_TZ_OFFSET_SEC..=MAX_TZ_OFFSET_SEC).contains(&offset_sec_east) {
    return Err(Error::OutOfRange);
  }
  let zone_west = offset_sec_east.checked_neg().ok_or(Error::OutOfRange)?;
  out.extend_from_slice(&micro.to_be_bytes());
  out.extend_from_slice(&zone_west.to_be_bytes());
  Ok(())
}

/// Decodes an 8-byte big-endian PostgreSQL `timestamp` or `timestamptz` payload
/// into [`PgTimestamp`].
pub fn decode_timestamp(raw: &[u8]) -> Result<PgTimestamp> {
  let pg_micro = i64::from_be_bytes(read_fixed::<8>(raw)?);
  PgTimestamp::from_pg_micro(pg_micro)
}

/// Encodes [`PgTimestamp`] into PostgreSQL's 8-byte big-endian `timestamp` /
/// `timestamptz` wire format.
pub fn encode_timestamp(timestamp: PgTimestamp, out: &mut Vec<u8>) -> Result<()> {
  let pg_micro = timestamp.to_pg_micro()?;
  out.extend_from_slice(&pg_micro.to_be_bytes());
  Ok(())
}

/// Decodes a 16-byte big-endian PostgreSQL `interval` payload
/// (`micro: i64, day: i32, month: i32`) into [`PgInterval`].
pub fn decode_interval(raw: &[u8]) -> Result<PgInterval> {
  let bytes = read_fixed::<16>(raw)?;
  let micro = i64::from_be_bytes([
    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
  ]);
  let day = i32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
  let month = i32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
  Ok(PgInterval { month, day, micro })
}

/// Encodes [`PgInterval`] into PostgreSQL's 16-byte big-endian `interval` wire
/// format (`micro`, `day`, `month`).
pub fn encode_interval(interval: PgInterval, out: &mut Vec<u8>) {
  out.extend_from_slice(&interval.micro.to_be_bytes());
  out.extend_from_slice(&interval.day.to_be_bytes());
  out.extend_from_slice(&interval.month.to_be_bytes());
}
