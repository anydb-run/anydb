//! Shared duration literal parsing.

use anydb_base::parse_duration_ms;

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
  assert!(parse_duration_ms("").is_err());
  assert!(parse_duration_ms("ms").is_err());
  assert!(parse_duration_ms("-1s").is_err());
  assert!(parse_duration_ms("1x").is_err());
  assert!(parse_duration_ms("1.2.3s").is_err());
  assert!(parse_duration_ms("18446744073709551615d").is_err());
}
