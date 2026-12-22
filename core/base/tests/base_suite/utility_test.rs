use anydb_base::{JsonbDoc, now_us};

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
