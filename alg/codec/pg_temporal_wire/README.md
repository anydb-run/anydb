# pg_temporal_wire

PostgreSQL `date`, `time`, `timetz`, `timestamp`, `timestamptz`, and `interval` text parser and binary wire codec built on `civil_date`.

## Capabilities

- Proleptic Gregorian calendar primitives (`day_from_civil`, `civil_from_day`, `is_leap_year`, `day_in_month`) delegating directly to `civil_date`.
- Unified PostgreSQL text parsing (`parse_date`, `parse_time`, `parse_time_tz`, `parse_timestamp`, `parse_timestamp_tz`, `parse_interval`, `split_tz_offset`) with explicit `PgDate` / `PgTimestamp` infinity representation, `BC` era support, strict ASCII digit validation rejecting illegal leading `+`, `24:00:00` handling, sub-microsecond truncation, `±15:00` (up to `±15:59:59`) timezone offsets, `ms`/`us` interval units, and checked overflow checks.
- Fixed-width big-endian PostgreSQL binary wire codecs (`decode_date`, `encode_date`, `decode_time`, `encode_time`, `decode_time_tz`, `encode_time_tz`, `decode_timestamp`, `encode_timestamp`, `decode_interval`, `encode_interval`) covering 4B `date`, 8B `time`/`timestamp`, 12B `timetz` (west-of-UTC sign inversion), and 16B `interval` (`micro`, `day`, `month`).

## Usage

```rust
use pg_temporal_wire::{
  PG_EPOCH_UNIX_DAY, PgDate, PgInterval, PgTimestamp, decode_interval, decode_timestamp,
  encode_interval, encode_timestamp, parse_date, parse_interval, parse_time, parse_time_tz,
  parse_timestamp_tz,
};

fn main() -> pg_temporal_wire::Result<()> {
  assert_eq!(parse_date("2000-01-01")?, PgDate::Finite(PG_EPOCH_UNIX_DAY));
  assert_eq!(parse_date("infinity")?, PgDate::PosInfinity);
  assert_eq!(parse_time("24:00:00")?, pg_temporal_wire::MICRO_PER_DAY);
  assert_eq!(parse_time_tz("01:02:03+08:00")?, (3_723_000_000, 28_800));

  let ts = parse_timestamp_tz("2024-02-29 12:00:00+00")?;
  let mut wire = Vec::new();
  encode_timestamp(ts, &mut wire)?;
  assert_eq!(decode_timestamp(&wire)?, ts);

  let interval = parse_interval("1 year 2 mons 3 days 500 ms 42 us")?;
  assert_eq!(
    interval,
    PgInterval {
      month: 14,
      day: 3,
      micro: 500_042,
    }
  );
  wire.clear();
  encode_interval(interval, &mut wire);
  assert_eq!(decode_interval(&wire)?, interval);
  Ok(())
}
```
