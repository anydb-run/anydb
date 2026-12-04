//! Fixed-width usage value round-trips and rejects corrupt input.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};
use anydb_usage::{USAGE_VALUE_LEN, decode_total_value, decode_value, encode_value};

fn slice() -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::MariaDb,
    9,
    TenantId::new(7),
    DatabaseId::new(3),
    RoleId::new(11),
  );
  slice.sql_cpu_us = 1_000;
  slice.tikv_cpu_us = 2_000;
  slice.read_op_cnt = 3;
  slice.write_op_cnt = 4;
  slice.processed_byte_cnt = 5;
  slice.write_byte_cnt = 6;
  slice.net_byte_cnt = 7;
  slice.logical_byte_delta = -8;
  slice.window_start_ms = 9_000;
  slice
}

#[test]
fn value_round_trips_every_counter() {
  let original = slice();
  let raw = encode_value(&original);
  assert_eq!(raw.len(), USAGE_VALUE_LEN);
  assert_eq!(USAGE_VALUE_LEN, 104);
  let decoded = decode_value(&raw).expect("valid value");
  assert_eq!(decoded, original);
  assert_eq!(decoded.engine(), Some(EngineKind::MariaDb));
  assert_eq!(decoded.logical_byte_delta, -8);
}

#[test]
fn malformed_values_are_rejected() {
  assert!(decode_value(&[]).is_err());
  assert!(decode_value(&[0_u8; 103]).is_err());

  let mut raw = encode_value(&slice());
  raw[0] = 42;
  assert!(decode_value(&raw).is_err());
  assert!(decode_total_value(&raw).is_ok());
}
