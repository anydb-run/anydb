//! Shared duration literal parsing.

use anydb_base::{Error, parse_duration_ms};

#[test]
fn integer_and_fractional_units_are_supported() {
  assert_eq!(parse_duration_ms("5000").expect("bare ms"), 5_000);
  assert_eq!(parse_duration_ms("500ms").expect("ms"), 500);
  assert_eq!(parse_duration_ms("1.5s").expect("fractional"), 1_500);
  assert_eq!(parse_duration_ms("2m").expect("minutes"), 120_000);
  assert_eq!(
    parse_duration_ms("2min").expect("postgres minutes"),
    120_000
  );
  assert_eq!(parse_duration_ms("1H").expect("case folded"), 3_600_000);
  assert_eq!(parse_duration_ms(" '2d'; ").expect("quoted"), 172_800_000);
  assert_eq!(parse_duration_ms("0.4ms").expect("rounds up"), 1);
}

#[test]
fn invalid_and_overflowing_literals_are_rejected() {
  for (raw, want) in [
    ("", "empty duration"),
    ("ms", "invalid duration"),
    ("-1s", "invalid duration"),
    ("1x", "unknown duration suffix"),
    ("1.2.3s", "invalid duration"),
    ("18446744073709551615d", "duration overflows milliseconds"),
  ] {
    assert!(
      matches!(parse_duration_ms(raw), Err(Error::InvalidParameter(msg)) if msg == want),
      "literal {raw:?}"
    );
  }
}
