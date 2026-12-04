use anydb_base::{crc32, is_valid, now_us};

#[test]
fn crc32_matches_the_check_value() {
  assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
}

#[test]
fn json_validation_accepts_well_formed_document() {
  assert!(is_valid(br#"{"a":1}"#));
  assert!(is_valid(b"[]"));
  assert!(!is_valid(b"{"));
}

#[test]
fn coarse_clock_moves_forward() {
  assert!(now_us() > 0);
}
