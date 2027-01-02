use pg_temporal_wire::{
  Error, MICRO_PER_DAY, PG_DATE_NEG_INFINITY, PG_DATE_POS_INFINITY, PG_EPOCH_UNIX_DAY,
  PG_EPOCH_UNIX_MICRO, PG_TIMESTAMP_NEG_INFINITY, PG_TIMESTAMP_POS_INFINITY, PgDate, PgInterval,
  PgTimestamp, Result, civil_from_day, day_from_civil, day_in_month, decode_date, decode_interval,
  decode_time, decode_time_tz, decode_timestamp, encode_date, encode_interval, encode_time,
  encode_time_tz, encode_timestamp, is_leap_year, parse_date, parse_interval, parse_time,
  parse_time_tz, parse_timestamp, parse_timestamp_tz, split_tz_offset,
};

#[test]
fn calendar_primitives_delegate_to_civil_date() {
  assert!(is_leap_year(2000));
  assert!(is_leap_year(2024));
  assert!(is_leap_year(0));
  assert!(!is_leap_year(1900));
  assert!(!is_leap_year(2100));
  assert!(!is_leap_year(2023));

  assert_eq!(day_in_month(2024, 2), 29);
  assert_eq!(day_in_month(2023, 2), 28);
  assert_eq!(day_in_month(1900, 2), 28);
  assert_eq!(day_in_month(2000, 2), 29);
  assert_eq!(day_in_month(2024, 0), 0);
  assert_eq!(day_in_month(2024, 13), 0);
  assert_eq!(day_in_month(2024, u32::MAX), 0);

  assert_eq!(day_from_civil(1970, 1, 1), Some(0));
  assert_eq!(
    day_from_civil(2000, 1, 1),
    Some(i64::from(PG_EPOCH_UNIX_DAY))
  );
  assert_eq!(day_from_civil(2024, 2, 29), Some(19_782));
  assert_eq!(civil_from_day(19_782), Some((2024, 2, 29)));

  // Reject impossible calendar dates and extreme year overflows.
  assert_eq!(day_from_civil(2023, 2, 29), None);
  assert_eq!(day_from_civil(1900, 2, 29), None);
  assert_eq!(day_from_civil(2024, 4, 31), None);
  assert_eq!(day_from_civil(2024, 0, 1), None);
  assert_eq!(day_from_civil(2024, 1, 0), None);
  assert_eq!(day_from_civil(i64::MAX, 1, 1), None);
  assert_eq!(day_from_civil(i64::MIN, 1, 1), None);
  assert_eq!(civil_from_day(i64::MAX), None);
  assert_eq!(civil_from_day(i64::MIN), None);
}

#[test]
fn date_bc_leap_infinity_and_leading_plus_validation() -> Result<()> {
  assert_eq!(parse_date("1970-01-01")?, PgDate::Finite(0));
  assert_eq!(
    parse_date(" 2000-01-01 ")?,
    PgDate::Finite(PG_EPOCH_UNIX_DAY)
  );
  assert_eq!(parse_date("2024-02-29")?, PgDate::Finite(19_782));
  assert_eq!(parse_date("2000-02-29")?, PgDate::Finite(11_016));

  // PostgreSQL has no year zero: 0001-01-01 BC maps to civil year 0 (leap year).
  assert_eq!(parse_date("0001-12-31 BC")?, PgDate::Finite(-719_163));
  assert_eq!(parse_date("0001-01-01 BC")?, PgDate::Finite(-719_528));
  assert_eq!(parse_date("0001-01-01")?, PgDate::Finite(-719_162));
  assert_eq!(parse_date("0001-02-29 bc")?, PgDate::Finite(-719_469));
  assert_eq!(parse_date("0005-02-29 BC")?, PgDate::Finite(-720_930));

  // Non-leap years and year zero must fail.
  for bad in [
    "0000-01-01",
    "0000-01-01 BC",
    "2023-02-29",
    "1900-02-29",
    "2100-02-29",
    "0004-02-29 BC",
    // Illegal leading `+` on date components.
    "+2024-01-01",
    "2024-+01-01",
    "2024-01-+01",
    "2024-+01-+01",
    "-2024-01-01",
    "99999999999999999-03-01",
    "-9223372036854775808-01-01 BC",
  ] {
    assert!(matches!(parse_date(bad), Err(Error::InvalidDate)), "{bad}");
  }

  // Explicit infinity variants.
  assert_eq!(parse_date("infinity")?, PgDate::PosInfinity);
  assert_eq!(parse_date("INFINITY")?, PgDate::PosInfinity);
  assert_eq!(parse_date("+infinity")?, PgDate::PosInfinity);
  assert_eq!(parse_date("-infinity")?, PgDate::NegInfinity);
  assert_eq!(PgDate::PosInfinity.finite(), None);
  assert!(PgDate::NegInfinity.is_infinite());
  assert_eq!(PgDate::PosInfinity.to_unix_day_sentinel(), i32::MAX);
  assert_eq!(PgDate::NegInfinity.to_unix_day_sentinel(), i32::MIN);

  // Finite dates colliding with either Unix or PG infinity sentinels (or
  // overflowing PG-epoch `i32` subtraction) are rejected so parsed finite dates
  // always encode cleanly.
  for sentinel_collision in [
    "5881580-07-11",
    "5877642-06-23 BC",
    "5877642-06-24 BC",
    "5877612-06-21 BC",
    "5877612-06-22 BC",
  ] {
    assert_eq!(
      parse_date(sentinel_collision),
      Err(Error::OutOfRange),
      "{sentinel_collision}"
    );
  }
  let mut wire = Vec::new();
  let min_pg_date = parse_date("5877612-06-23 BC")?;
  assert_eq!(min_pg_date, PgDate::Finite(-2_147_472_690));
  encode_date(min_pg_date, &mut wire)?;
  assert_eq!(decode_date(&wire)?, min_pg_date);

  wire.clear();
  let max_unix_date = parse_date("5881580-07-10")?;
  assert_eq!(max_unix_date, PgDate::Finite(i32::MAX - 1));
  encode_date(max_unix_date, &mut wire)?;
  assert_eq!(decode_date(&wire)?, max_unix_date);
  Ok(())
}

#[test]
fn time_end_of_day_fraction_truncation_and_leading_plus() -> Result<()> {
  assert_eq!(parse_time("00:00:00")?, 0);
  assert_eq!(parse_time("12:34")?, 45_240_000_000);
  assert_eq!(parse_time("12:34:00")?, 45_240_000_000);
  assert_eq!(parse_time("24:00:00")?, MICRO_PER_DAY);
  assert_eq!(parse_time("24:00")?, MICRO_PER_DAY);
  assert_eq!(parse_time("24:00:00.00000000")?, MICRO_PER_DAY);

  // Beyond six fractional digits must round half-up to microseconds.
  assert_eq!(parse_time("12:34:56.123456999")?, 45_296_123_457);
  assert_eq!(parse_time("12:34:56.123456499")?, 45_296_123_456);
  assert_eq!(parse_time("23:59:59.9999999")?, MICRO_PER_DAY);
  assert_eq!(parse_time("24:00:00.0000001")?, MICRO_PER_DAY);
  assert_eq!(parse_time("23:59:60")?, MICRO_PER_DAY);
  assert_eq!(parse_time("23:59:60.000000")?, MICRO_PER_DAY);
  assert_eq!(parse_time("24:00:00.0000009"), Err(Error::InvalidTime));
  assert_eq!(parse_time("01:02:03.5")?, 3_723_500_000);
  assert_eq!(parse_time("12:30:00.5")?, 45_000_500_000);

  for bad in [
    "-00:00:01",
    "-00:00:01.5",
    "+01:02:03",
    "12:+30:00",
    "12:30:+00",
    "12:30:00.+1",
    "12:30:00.",
    "12:30.5",
    "02:03.5",
    "12",
    "24:00:00.5",
    "24:00:01",
    "24:01:00",
    "25:00:00",
    "001:00:00",
  ] {
    assert_eq!(parse_time(bad), Err(Error::InvalidTime), "{bad}");
  }
  Ok(())
}

#[test]
fn timetz_and_timezone_offsets_including_15_hour_bounds() -> Result<()> {
  assert_eq!(parse_time_tz("01:02:03+01:00:30")?, (3_723_000_000, 3_630));
  assert_eq!(parse_time_tz("12:00:00+05:30")?, (43_200_000_000, 19_800));
  assert_eq!(parse_time_tz("12:00:00-05")?, (43_200_000_000, -18_000));
  assert_eq!(parse_time_tz("12:00:00+0530")?, (43_200_000_000, 19_800));
  assert_eq!(parse_time_tz("12:00:00+053045")?, (43_200_000_000, 19_845));
  assert_eq!(parse_time_tz("12:00:00Z")?, (43_200_000_000, 0));
  assert_eq!(parse_time_tz("24:00:00+00:00")?, (MICRO_PER_DAY, 0));

  // +/-15:00 and up to +/-15:59:59 are accepted; +/-16:00 is rejected.
  assert_eq!(parse_time_tz("12:00:00+15:00")?, (43_200_000_000, 54_000));
  assert_eq!(parse_time_tz("12:00:00-15:00")?, (43_200_000_000, -54_000));
  assert_eq!(
    parse_time_tz("12:00:00+15:59:59")?,
    (43_200_000_000, 57_599)
  );
  assert_eq!(
    parse_time_tz("12:00:00-15:59:59")?,
    (43_200_000_000, -57_599)
  );

  for bad_offset in [
    "12:00:00+16:00",
    "12:00:00-16:00",
    "12:00:00+15:60",
    "12:00:00+08:00:60",
    "12:00:00+08:00:00:00",
    "12:00:00+08:",
    "12:00:00+080",
    "12:00:00+",
    "Z",
  ] {
    assert_eq!(
      split_tz_offset(bad_offset),
      Err(Error::InvalidTimeZoneOffset),
      "{bad_offset}"
    );
  }

  for bad_tz in ["12:00:00++1:+2", "12:00:00+08:+30", "+12:00:00+00"] {
    assert!(parse_time_tz(bad_tz).is_err(), "{bad_tz}");
  }
  Ok(())
}

#[test]
fn timestamp_and_timestamptz_bc_infinity_offset_and_fraction() -> Result<()> {
  // 1 BC vs 1 AD: year 0 is a leap year (366 days difference).
  let bc = parse_timestamp("0001-01-01 00:00:00 BC")?;
  let ad = parse_timestamp("0001-01-01 00:00:00")?;
  let (Some(bc_us), Some(ad_us)) = (bc.finite(), ad.finite()) else {
    return Err(Error::InvalidTimestamp);
  };
  assert_eq!(ad_us - bc_us, 366 * MICRO_PER_DAY);

  // `timestamp` ignores a valid offset; `timestamptz` normalizes to UTC.
  assert_eq!(
    parse_timestamp("2023-11-14 22:13:20.123456789+05:30")?,
    PgTimestamp::Finite(1_700_000_000_123_457)
  );
  assert_eq!(
    parse_timestamp_tz("2023-11-14 22:13:20.123456789+05:30")?,
    PgTimestamp::Finite(1_700_000_000_123_457 - 19_800_000_000)
  );
  assert_eq!(
    parse_timestamp("2024-01-01 23:59:60")?,
    parse_timestamp("2024-01-02 00:00:00")?
  );
  assert_eq!(
    parse_timestamp_tz("2024-01-01T00:00:00Z")?,
    PgTimestamp::Finite(1_704_067_200_000_000)
  );
  assert_eq!(
    parse_timestamp_tz("2024-01-01 00:00:00+15:00")?,
    PgTimestamp::Finite(1_704_067_200_000_000 - 54_000_000_000)
  );
  assert_eq!(
    parse_timestamp_tz("2024-01-01 00:00:00-15:00")?,
    PgTimestamp::Finite(1_704_067_200_000_000 + 54_000_000_000)
  );
  assert_eq!(
    parse_timestamp("2024-01-01 24:00:00")?,
    parse_timestamp("2024-01-02")?
  );
  assert_eq!(
    parse_timestamp_tz("0001-12-31 23:59:59+00 BC")?,
    parse_timestamp_tz("0001-12-31 23:59:59 BC+00")?
  );

  // Infinity variants.
  assert_eq!(parse_timestamp("infinity")?, PgTimestamp::PosInfinity);
  assert_eq!(parse_timestamp("+infinity")?, PgTimestamp::PosInfinity);
  assert_eq!(parse_timestamp("-infinity")?, PgTimestamp::NegInfinity);
  assert_eq!(parse_timestamp_tz("infinity")?, PgTimestamp::PosInfinity);
  assert_eq!(parse_timestamp_tz("-infinity")?, PgTimestamp::NegInfinity);

  // Reject bad offsets, BC year 0, and illegal leading `+`.
  for bad in [
    "0000-01-01 00:00:00",
    "0000-01-01 00:00:00 BC",
    "+2024-01-01 00:00:00",
    "2024-01-01 +12:00:00",
    "2024-01-01 12:+00:00",
    "2024-01-01 12:30.5",
    "2018-01-01 12:00:00++1:+2",
    "2024-01-01 12:00:00+16:00",
    "99999999999999999-03-01 00:00:00",
    "-9223372036854775808-01-01 00:00:00 BC",
  ] {
    assert!(parse_timestamp(bad).is_err(), "{bad}");
    assert!(parse_timestamp_tz(bad).is_err(), "{bad}");
  }

  // PostgreSQL `IS_VALID_TIMESTAMP` bounds: `4714-11-24 00:00:00 BC`..`294277-01-01`.
  assert_eq!(
    parse_timestamp("4714-11-23 23:59:59.999999 BC"),
    Err(Error::OutOfRange)
  );
  assert_eq!(
    parse_timestamp_tz("4714-11-23 23:59:59.999999 BC+00:00"),
    Err(Error::OutOfRange)
  );
  assert_eq!(
    parse_timestamp("294277-01-01 00:00:00"),
    Err(Error::OutOfRange)
  );
  assert_eq!(
    parse_timestamp("294276-12-31 23:59:59.999999"),
    Err(Error::OutOfRange)
  );
  assert_eq!(
    parse_timestamp("294247-01-10 04:00:54.775807"),
    Err(Error::OutOfRange)
  );
  let min_pg_ts = parse_timestamp("4714-11-24 00:00:00 BC")?;
  assert_eq!(
    parse_timestamp_tz("4714-11-24 00:00:00 BC+00:00")?,
    min_pg_ts
  );
  // `PgTimestamp::Finite(i64)` stores Unix-epoch microseconds (`i64::MAX - 1`).
  let max_unix_ts = parse_timestamp("294247-01-10 04:00:54.775806")?;
  let mut wire = Vec::new();
  encode_timestamp(min_pg_ts, &mut wire)?;
  assert_eq!(decode_timestamp(&wire)?, min_pg_ts);
  wire.clear();
  encode_timestamp(max_unix_ts, &mut wire)?;
  assert_eq!(decode_timestamp(&wire)?, max_unix_ts);
  assert!(parse_date("4714-11-24 BC")?.is_pg_valid());
  assert!(!parse_date("4714-11-23 BC")?.is_pg_valid());
  assert!(parse_date("5874897-12-31")?.is_pg_valid());
  assert!(!parse_date("5874898-01-01")?.is_pg_valid());
  Ok(())
}

#[test]
fn interval_units_ms_us_signed_display_and_checked_overflow() -> Result<()> {
  assert_eq!(parse_interval("00:00:00")?, PgInterval::default());
  assert_eq!(
    parse_interval("1 mon 2 days 01:02:03.123456789")?,
    PgInterval {
      month: 1,
      day: 2,
      micro: 3_723_123_457,
    }
  );
  assert_eq!(
    parse_interval("1.5 hours")?,
    PgInterval {
      month: 0,
      day: 0,
      micro: 5_400_000_000,
    }
  );
  assert_eq!(
    parse_interval("2 weeks 1.5 days ago")?,
    PgInterval {
      month: 0,
      day: -15,
      micro: -43_200_000_000,
    }
  );
  assert_eq!(
    parse_interval("1 decade 1 century 1 millennium")?,
    PgInterval {
      month: (10 + 100 + 1000) * 12,
      day: 0,
      micro: 0,
    }
  );
  assert_eq!(
    parse_interval("P1Y2M3DT4H5M6.5S")?,
    PgInterval {
      month: 14,
      day: 3,
      micro: 4 * 3_600_000_000 + 5 * 60_000_000 + 6_500_000,
    }
  );
  assert_eq!(
    parse_interval("P2W")?,
    PgInterval {
      month: 0,
      day: 14,
      micro: 0,
    }
  );
  assert_eq!(
    parse_interval("PT0.5H")?,
    PgInterval {
      month: 0,
      day: 0,
      micro: 1_800_000_000,
    }
  );
  assert_eq!(
    parse_interval("-1 year +2 mons -3 days +04:00:00")?,
    PgInterval {
      month: -10,
      day: -3,
      micro: 14_400_000_000,
    }
  );
  assert_eq!(
    parse_interval("250 ms 1 millisecond 2 milliseconds 9 us 10 microsecond 20 microseconds")?,
    PgInterval {
      month: 0,
      day: 0,
      micro: 253_039,
    }
  );
  assert_eq!(
    parse_interval("02:03:00.5")?,
    PgInterval {
      month: 0,
      day: 0,
      micro: 7_380_500_000,
    }
  );
  assert_eq!(
    parse_interval("-100:30:00.5")?,
    PgInterval {
      month: 0,
      day: 0,
      micro: -361_800_500_000,
    }
  );
  assert_eq!(
    parse_interval("-2562047788:00:54.775808")?,
    PgInterval {
      month: 0,
      day: 0,
      micro: i64::MIN,
    }
  );
  assert_eq!(
    parse_interval("2562047788:00:54.775807")?,
    PgInterval {
      month: 0,
      day: 0,
      micro: i64::MAX,
    }
  );

  // Checked overflow must reject instead of saturating.
  for overflow in [
    "1000000000 years",
    "2147483647 months 1 month",
    "-2147483648 days -1 day",
    "3000000000 hours",
    "9223372036854775000 us 1000 us",
    "10000000000000000 ms",
    "2562047788:00:54.775808",
    "-2562047788:00:54.775809",
    "3000000000:00:00",
    "9223372036854775807:00:00",
    "99999999999999999999:00:00",
    "1 day 2562047788:00:54.775808",
  ] {
    assert_eq!(
      parse_interval(overflow),
      Err(Error::OutOfRange),
      "{overflow}"
    );
  }

  for invalid in [
    "",
    "   ",
    "1",
    "days",
    "ago",
    "1 day ago 2 hours",
    "1 2 days",
    "1 01:02:03",
    "02:03.5",
    "1 day 12:+00:00",
    "1 day 12:00:+00",
    "1 fortnight",
    "P",
    "PT",
  ] {
    assert_eq!(
      parse_interval(invalid),
      Err(Error::InvalidInterval),
      "{invalid}"
    );
  }
  Ok(())
}

#[test]
fn binary_wire_roundtrips_and_validation() -> Result<()> {
  // 4-byte date.
  let mut buf = Vec::new();
  encode_date(PgDate::Finite(PG_EPOCH_UNIX_DAY), &mut buf)?;
  assert_eq!(buf, 0_i32.to_be_bytes());
  assert_eq!(decode_date(&buf)?, PgDate::Finite(PG_EPOCH_UNIX_DAY));

  buf.clear();
  encode_date(PgDate::PosInfinity, &mut buf)?;
  assert_eq!(buf, PG_DATE_POS_INFINITY.to_be_bytes());
  assert_eq!(decode_date(&buf)?, PgDate::PosInfinity);

  buf.clear();
  encode_date(PgDate::NegInfinity, &mut buf)?;
  assert_eq!(buf, PG_DATE_NEG_INFINITY.to_be_bytes());
  assert_eq!(decode_date(&buf)?, PgDate::NegInfinity);

  assert_eq!(
    encode_date(PgDate::Finite(i32::MIN + 1), &mut buf),
    Err(Error::OutOfRange)
  );
  assert_eq!(
    decode_date(&[0, 1, 2]),
    Err(Error::InvalidBinaryLength {
      expected: 4,
      actual: 3,
    })
  );

  // 8-byte time.
  buf.clear();
  encode_time(MICRO_PER_DAY, &mut buf)?;
  assert_eq!(buf, MICRO_PER_DAY.to_be_bytes());
  assert_eq!(decode_time(&buf)?, MICRO_PER_DAY);
  assert_eq!(encode_time(-1, &mut buf), Err(Error::OutOfRange));
  assert_eq!(
    decode_time(&(MICRO_PER_DAY + 1).to_be_bytes()),
    Err(Error::OutOfRange)
  );

  // 12-byte timetz: wire negates east-of-UTC offset into west-of-UTC.
  buf.clear();
  encode_time_tz(3_723_000_000, 54_000, &mut buf)?;
  assert_eq!(&buf[..8], &3_723_000_000_i64.to_be_bytes());
  assert_eq!(&buf[8..12], &(-54_000_i32).to_be_bytes());
  assert_eq!(decode_time_tz(&buf)?, (3_723_000_000, 54_000));
  assert_eq!(encode_time_tz(0, 60_000, &mut buf), Err(Error::OutOfRange));

  // 8-byte timestamp / timestamptz.
  let unix_us = PG_EPOCH_UNIX_MICRO + 123_456;
  buf.clear();
  encode_timestamp(PgTimestamp::Finite(unix_us), &mut buf)?;
  assert_eq!(buf, 123_456_i64.to_be_bytes());
  assert_eq!(decode_timestamp(&buf)?, PgTimestamp::Finite(unix_us));

  buf.clear();
  encode_timestamp(PgTimestamp::PosInfinity, &mut buf)?;
  assert_eq!(buf, PG_TIMESTAMP_POS_INFINITY.to_be_bytes());
  assert_eq!(decode_timestamp(&buf)?, PgTimestamp::PosInfinity);

  buf.clear();
  encode_timestamp(PgTimestamp::NegInfinity, &mut buf)?;
  assert_eq!(buf, PG_TIMESTAMP_NEG_INFINITY.to_be_bytes());
  assert_eq!(decode_timestamp(&buf)?, PgTimestamp::NegInfinity);

  // 16-byte interval: big-endian (micro, day, month).
  let interval = PgInterval {
    month: -14,
    day: 3,
    micro: 500_042,
  };
  buf.clear();
  encode_interval(interval, &mut buf);
  assert_eq!(buf.len(), 16);
  assert_eq!(&buf[..8], &interval.micro.to_be_bytes());
  assert_eq!(&buf[8..12], &interval.day.to_be_bytes());
  assert_eq!(&buf[12..16], &interval.month.to_be_bytes());
  assert_eq!(decode_interval(&buf)?, interval);
  assert_eq!(
    decode_interval(&[0; 15]),
    Err(Error::InvalidBinaryLength {
      expected: 16,
      actual: 15,
    })
  );
  Ok(())
}
