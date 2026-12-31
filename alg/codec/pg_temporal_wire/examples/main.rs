use pg_temporal_wire::{
  MICRO_PER_DAY, PG_EPOCH_UNIX_DAY, PgDate, PgInterval, PgTimestamp, Result, day_from_civil,
  decode_date, decode_interval, decode_time, decode_time_tz, decode_timestamp, encode_date,
  encode_interval, encode_time, encode_time_tz, encode_timestamp, parse_date, parse_interval,
  parse_time, parse_time_tz, parse_timestamp, parse_timestamp_tz,
};

fn main() -> Result<()> {
  assert_eq!(day_from_civil(2024, 2, 29), Some(19_782));
  assert_eq!(parse_date("2000-01-01")?, PgDate::Finite(PG_EPOCH_UNIX_DAY));
  assert_eq!(parse_date("0001-12-31 BC")?, PgDate::Finite(-719_163));
  assert_eq!(parse_date("infinity")?, PgDate::PosInfinity);
  assert_eq!(parse_date("-infinity")?, PgDate::NegInfinity);

  assert_eq!(parse_time("24:00:00")?, MICRO_PER_DAY);
  assert_eq!(parse_time_tz("01:02:03+08:00")?, (3_723_000_000, 28_800));

  let naive = parse_timestamp("2023-11-14 22:13:20.123456789+05:30")?;
  assert_eq!(naive, PgTimestamp::Finite(1_700_000_000_123_456));

  let zoned = parse_timestamp_tz("2023-11-14 22:13:20.123456789+05:30")?;
  assert_eq!(
    zoned,
    PgTimestamp::Finite(1_700_000_000_123_456 - 19_800_000_000)
  );

  let interval = parse_interval("1 year 2 mons 3 days 500 ms 42 us")?;
  assert_eq!(
    interval,
    PgInterval {
      month: 14,
      day: 3,
      micro: 500_042,
    }
  );

  let mut wire = Vec::new();
  encode_date(PgDate::Finite(PG_EPOCH_UNIX_DAY), &mut wire)?;
  assert_eq!(decode_date(&wire)?, PgDate::Finite(PG_EPOCH_UNIX_DAY));

  wire.clear();
  encode_time(MICRO_PER_DAY, &mut wire)?;
  assert_eq!(decode_time(&wire)?, MICRO_PER_DAY);

  wire.clear();
  encode_time_tz(3_723_000_000, 28_800, &mut wire)?;
  assert_eq!(decode_time_tz(&wire)?, (3_723_000_000, 28_800));

  wire.clear();
  encode_timestamp(zoned, &mut wire)?;
  assert_eq!(decode_timestamp(&wire)?, zoned);

  wire.clear();
  encode_interval(interval, &mut wire);
  assert_eq!(decode_interval(&wire)?, interval);

  println!(
    "pg_temporal_wire ok: month={} micro={}",
    interval.month, interval.micro
  );
  Ok(())
}
