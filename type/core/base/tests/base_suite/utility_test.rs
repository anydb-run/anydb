use std::{thread, time::Duration};

use anydb_base::{Error, JsonbDoc, now_ms, now_us, update_wall_clock};
use hio::MockRuntime;

#[test]
fn json_validation_accepts_well_formed_document() {
  let obj = JsonbDoc::from_json_bytes(br#"{"a":1}"#).expect("valid json object");
  assert_eq!(obj.to_json_string(), r#"{"a":1}"#);
  let arr = JsonbDoc::from_json_bytes(b"[]").expect("valid json array");
  assert_eq!(arr.to_json_string(), "[]");
  assert!(matches!(
    JsonbDoc::from_json_bytes(b"{"),
    Err(Error::InvalidText(_))
  ));
}

#[test]
fn coarse_clock_moves_forward_and_matches_ms_scale() {
  let outside_us = now_us();
  assert!(outside_us > 1_700_000_000_000_000);
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(Box::pin(async {
    update_wall_clock();
    let t0_us = now_us();
    let t0_ms = now_ms();
    thread::sleep(Duration::from_millis(2));
    update_wall_clock();
    let t1_us = now_us();
    let t1_ms = now_ms();
    assert!(t1_us >= t0_us + 1_000);
    assert!(t1_ms >= t0_ms);
    let expected_ms = u64::try_from(t1_us).expect("non-negative epoch") / 1000;
    assert!(t1_ms.abs_diff(expected_ms) <= 10);
  }));
}
