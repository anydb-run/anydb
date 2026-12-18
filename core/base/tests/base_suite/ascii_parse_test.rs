//! Strict ASCII integer and float parsing.

use anydb_base::{parse_f64, parse_i64, parse_u64};

#[test]
fn canonical_integers_round_trip() {
  assert_eq!(parse_i64(b"0"), Some(0));
  assert_eq!(parse_i64(b"-1"), Some(-1));
  assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
  assert_eq!(parse_i64(b"-9223372036854775808"), Some(i64::MIN));
  assert_eq!(parse_u64(b"18446744073709551615"), Some(u64::MAX));
}

#[test]
fn non_canonical_integers_are_rejected() {
  for raw in [
    b"".as_slice(),
    b"+1",
    b"01",
    b"-0",
    b"-",
    b" 1",
    b"1 ",
    b"1_0",
    b"0x10",
    b"9223372036854775808",
  ] {
    assert_eq!(parse_i64(raw), None, "{raw:?}");
  }
  for raw in [b"-1".as_slice(), b"01", b"+1", b"18446744073709551616"] {
    assert_eq!(parse_u64(raw), None, "{raw:?}");
  }
}

#[test]
fn floats_require_finite_ascii() {
  assert_eq!(parse_f64(b"1.5"), Some(1.5));
  assert_eq!(parse_f64(b"-2e3"), Some(-2000.0));
  assert_eq!(parse_f64(b"inf"), None);
  assert_eq!(parse_f64(b"NaN"), None);
  assert_eq!(parse_f64(b"1e400"), None);
  assert_eq!(parse_f64(b"\xFF"), None);
  assert_eq!(parse_f64(b""), None);
}
