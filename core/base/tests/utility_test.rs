use anydb_base::{Crc32, JsonbDoc, crc32, now_us};

#[test]
fn crc32_matches_the_check_value() {
  assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
}

#[test]
fn crc32_streaming_matches_one_shot() {
  let mut hasher = Crc32::new();
  hasher.update(b"1234");
  hasher.update(b"56789");
  assert_eq!(hasher.finalize(), crc32(b"123456789"));
}

#[test]
fn json_validation_accepts_well_formed_document() {
  assert!(JsonbDoc::from_json_bytes(br#"{"a":1}"#).is_ok());
  assert!(JsonbDoc::from_json_bytes(b"[]").is_ok());
  assert!(JsonbDoc::from_json_bytes(b"{").is_err());
}

#[test]
fn coarse_clock_moves_forward() {
  assert!(now_us() > 0);
}
