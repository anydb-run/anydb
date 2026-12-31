use civil_date::{civil_from_days, days_from_civil, days_in_month, is_leap_year};

#[test]
fn leap_year_and_month_lengths() {
  assert!(is_leap_year(2000));
  assert!(is_leap_year(2024));
  assert!(is_leap_year(0));
  assert!(is_leap_year(-4));
  assert!(!is_leap_year(1900));
  assert!(!is_leap_year(2100));
  assert!(!is_leap_year(2023));
  assert!(!is_leap_year(-100));

  assert_eq!(days_in_month(2000, 2), 29);
  assert_eq!(days_in_month(1900, 2), 28);
  assert_eq!(days_in_month(2100, 2), 28);
  assert_eq!(days_in_month(2024, 2), 29);
  assert_eq!(days_in_month(2023, 2), 28);

  for month in [1, 3, 5, 7, 8, 10, 12] {
    assert_eq!(days_in_month(2025, month), 31);
  }
  for month in [4, 6, 9, 11] {
    assert_eq!(days_in_month(2025, month), 30);
  }
  assert_eq!(days_in_month(2025, 0), 0);
  assert_eq!(days_in_month(2025, 13), 0);
}

#[test]
fn civil_epoch_anchors_and_pre_1970() {
  assert_eq!(days_from_civil(1970, 1, 1), 0);
  assert_eq!(civil_from_days(0), (1970, 1, 1));

  assert_eq!(days_from_civil(1969, 12, 31), -1);
  assert_eq!(civil_from_days(-1), (1969, 12, 31));

  assert_eq!(
    days_from_civil(1900, 3, 1) - days_from_civil(1900, 2, 28),
    1
  );
  assert_eq!(
    days_from_civil(2000, 3, 1) - days_from_civil(2000, 2, 28),
    2
  );
  assert_eq!(
    days_from_civil(2100, 3, 1) - days_from_civil(2100, 2, 28),
    1
  );

  assert_eq!(days_from_civil(0, 3, 1) - days_from_civil(0, 2, 28), 2);
  assert_eq!(days_from_civil(-1, 12, 31) + 1, days_from_civil(0, 1, 1));
}

#[test]
fn exhaustive_roundtrip_across_500_years() {
  let start = days_from_civil(1750, 1, 1);
  let end = days_from_civil(2250, 12, 31);
  let mut cur_year = 1750_i64;
  let mut cur_month = 1_u8;
  let mut cur_day = 1_u8;

  for d in start..=end {
    let (y, m, day) = civil_from_days(d);
    assert_eq!((y, m, day), (cur_year, cur_month, cur_day));
    assert_eq!(days_from_civil(y, m, day), d);

    let dim = days_in_month(cur_year, cur_month);
    if cur_day < dim {
      cur_day += 1;
    } else {
      cur_day = 1;
      if cur_month < 12 {
        cur_month += 1;
      } else {
        cur_month = 1;
        cur_year += 1;
      }
    }
  }
}

#[test]
fn i32_boundary_roundtrip() {
  let min_days = i64::from(i32::MIN);
  let max_days = i64::from(i32::MAX);

  for d in [
    min_days,
    min_days + 1,
    -719_469,
    -719_468,
    -1,
    0,
    1,
    max_days - 1,
    max_days,
  ] {
    let (y, m, day) = civil_from_days(d);
    assert!((1..=12).contains(&m));
    assert!((1..=days_in_month(y, m)).contains(&day));
    assert_eq!(days_from_civil(y, m, day), d);
  }
}

#[cfg(feature = "rfc2822")]
mod rfc2822_tests {
  use civil_date::{
    format_http_date_gmt, format_rfc2822_utc, is_valid_weekday_abbrev, parse_hms,
    parse_month_abbrev, parse_rfc2822_ms,
  };

  #[test]
  fn format_and_parse_roundtrip() {
    let samples = [
      (0_u64, "Thu, 01 Jan 1970 00:00:00 +0000"),
      (1_709_210_096_000, "Thu, 29 Feb 2024 12:34:56 +0000"),
      (1_735_110_000_000, "Wed, 25 Dec 2024 07:00:00 +0000"),
      (4_107_542_400_000, "Mon, 01 Mar 2100 00:00:00 +0000"),
    ];

    for (ms, expected) in samples {
      let mut buf = String::new();
      let res = format_rfc2822_utc(ms, &mut buf);
      assert!(res.is_ok());
      assert_eq!(buf, expected);
      assert_eq!(parse_rfc2822_ms(&buf), Some(ms));
    }
  }

  #[test]
  fn parse_variants_and_timezones() {
    assert_eq!(parse_rfc2822_ms("1 Jan 1970 00:00:00 +0000"), Some(0));
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 08:00:00 +0800"), Some(0));
    assert_eq!(parse_rfc2822_ms("Wed, 31 Dec 1969 19:00:00 -0500"), Some(0));
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0));
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 (UTC)"),
      Some(0)
    );
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 (UTC (old))"),
      Some(0)
    );
    assert_eq!(
      parse_rfc2822_ms("Thu,\t 01 Jan 1970 00:00:00 +0000 (a) (b)  "),
      Some(0)
    );
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:00 (UTC)"), Some(0));
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:00"), Some(0));
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:60 +0000"),
      Some(60_000)
    );
  }

  #[test]
  fn reject_invalid_calendar_dates_and_malformed_inputs() {
    // Reject impossible February days (including non-leap century 1900/2100).
    assert_eq!(parse_rfc2822_ms("Fri, 30 Feb 2024 12:00:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Sat, 31 Feb 2024 12:00:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Wed, 29 Feb 2023 12:00:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Mon, 29 Feb 2100 12:00:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 29 Feb 1900 12:00:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Tue, 31 Apr 2024 12:00:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 00 Jan 2024 12:00:00 +0000"), None);

    // Reject pre-1970 UTC timestamps.
    assert_eq!(parse_rfc2822_ms("Wed, 31 Dec 1969 23:59:59 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:30:00 +0100"), None);

    // Reject malformed clock, timezone, weekday, and non-ASCII fields.
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 24:00:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:60:00 +0000"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +2400"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0060"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +😀"), None);
    assert_eq!(parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 BOGUS"), None);
    assert_eq!(parse_rfc2822_ms("Foo, 01 Jan 1970 00:00:00 +0000"), None);
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 extra"),
      None
    );

    // Reject unbalanced/control-char trailing comments and non-ASCII whitespace.
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 (a))"),
      None
    );
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 ((a)"),
      None
    );
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 (a)b)"),
      None
    );
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 (a\r\nb)"),
      None
    );
    assert_eq!(
      parse_rfc2822_ms("Thu, 01 Jan 1970 00:00:00 +0000 (a\x7fb)"),
      None
    );
    assert_eq!(
      parse_rfc2822_ms("Thu,\u{3000}01\u{00A0}Jan\u{2003}1970 00:00:00 +0000"),
      None
    );
  }

  #[test]
  fn format_http_date_gmt_and_parse_helpers() {
    let mut out = String::new();
    assert!(format_http_date_gmt(0, &mut out).is_ok());
    assert_eq!(out, "Thu, 01 Jan 1970 00:00:00 GMT");
    out.clear();
    assert!(format_http_date_gmt(1_709_210_096_000, &mut out).is_ok());
    assert_eq!(out, "Thu, 29 Feb 2024 12:34:56 GMT");

    assert_eq!(parse_month_abbrev("Jan"), Some(1));
    assert_eq!(parse_month_abbrev("dec"), Some(12));
    assert_eq!(parse_month_abbrev("Janu"), None);
    assert!(is_valid_weekday_abbrev("Thu"));
    assert!(is_valid_weekday_abbrev("sun"));
    assert!(!is_valid_weekday_abbrev("Foo"));
    assert_eq!(parse_hms("12:34:56"), Some((12, 34, 56)));
    assert_eq!(parse_hms("1:02"), Some((1, 2, 0)));
    assert_eq!(parse_hms("00:00:60"), Some((0, 0, 60)));
    assert_eq!(parse_hms("24:00:00"), None);
    assert_eq!(parse_hms("00:60"), None);
    assert_eq!(parse_hms("00:00:61"), None);
  }
}
