//! Fixed-width usage value round-trips and rejects corrupt input.

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, UsageSlice};
use anydb_usage::{
  Error, USAGE_ENVELOPE_VERSION, USAGE_VALUE_LEN, UsageTotal, decode_total_value, decode_value,
  encode_total_value, encode_value,
};

fn slice() -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::MariaDb,
    9,
    OrgId::new(7),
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
  slice.window_start_ms = 9_000;
  slice
}

fn total() -> UsageTotal {
  UsageTotal {
    org_id: 7,
    node_id: 9,
    window_start_ms: 9_000,
    sql_cpu_us: 1_000,
    tikv_cpu_us: 2_000,
    read_op_cnt: 3,
    write_op_cnt: 4,
    processed_byte_cnt: 5,
    write_byte_cnt: 6,
    net_byte_cnt: 7,
  }
}

#[test]
fn value_round_trip_carries_every_counter() {
  let original = slice();
  let raw = encode_value(&original).expect("encoded value");
  assert_eq!(raw.len(), USAGE_VALUE_LEN + 4);
  assert_eq!(raw[0], USAGE_ENVELOPE_VERSION);
  assert_eq!(raw[5], 2, "value format version");
  assert_eq!(&raw[2..4], &(USAGE_VALUE_LEN as u16).to_be_bytes());
  let decoded = decode_value(&raw).expect("valid value");
  assert_eq!(decoded, original);
  assert_eq!(decoded.engine(), Some(EngineKind::MariaDb));
  assert_eq!(decoded.net_byte_cnt, 7);
}

#[test]
fn total_value_round_trip_uses_the_reserved_tag() {
  let original = total();
  let raw = encode_total_value(&original);
  assert_eq!(raw[4], anydb_usage::ENGINE_TAG_ORG);
  assert_eq!(decode_total_value(&raw).expect("valid total"), original);
  // Engine decoding rejects the reserved org tag.
  assert!(decode_value(&raw).is_err());
}

#[test]
fn malformed_value_is_rejected() {
  assert!(decode_value(&[]).is_err());
  assert!(decode_value(&[0_u8; USAGE_VALUE_LEN - 1]).is_err());
  // A bare core body without the envelope is not a valid stored value.
  assert!(decode_value(&[0_u8; USAGE_VALUE_LEN]).is_err());
  let bare_core = encode_value(&slice()).expect("encoded value");
  assert!(decode_value(&bare_core[4..]).is_err());

  let mut raw = encode_value(&slice()).expect("encoded value");
  raw[4] = 42;
  assert!(decode_value(&raw).is_err());
  assert!(decode_total_value(&raw).is_err());

  // A wrong format version and non-zero header reserved bytes are rejected.
  let mut wrong_version = encode_value(&slice()).expect("encoded value");
  wrong_version[5] = 9;
  assert!(decode_value(&wrong_version).is_err());
  let mut reserved = encode_value(&slice()).expect("encoded value");
  reserved[6] = 1;
  assert!(decode_value(&reserved).is_err());

  // An org total must leave bytes 24..40 zero.
  let mut org_reserved = encode_total_value(&total());
  org_reserved[28] = 1;
  assert!(decode_total_value(&org_reserved).is_err());
}

#[test]
fn legacy_value_version_and_layout_are_rejected() {
  let mut old_version = encode_value(&slice()).expect("encoded value");
  old_version[5] = 1;
  assert!(matches!(
    decode_value(&old_version),
    Err(Error::CorruptValue)
  ));
  let mut old_total_version = encode_total_value(&total());
  old_total_version[5] = 1;
  assert!(matches!(
    decode_total_value(&old_total_version),
    Err(Error::CorruptValue)
  ));

  // The removed field shrank the core from 112 to 104 bytes. A legacy core
  // body carrying the old version must never be decoded with the new layout.
  let mut legacy_core = [0_u8; 112];
  legacy_core[0] = EngineKind::MariaDb as u8;
  legacy_core[1] = 1;
  let mut legacy = Vec::with_capacity(4 + legacy_core.len());
  legacy.push(USAGE_ENVELOPE_VERSION);
  legacy.push(0);
  legacy.extend_from_slice(&(legacy_core.len() as u16).to_be_bytes());
  legacy.extend_from_slice(&legacy_core);
  assert!(matches!(decode_value(&legacy), Err(Error::CorruptValue)));
  assert!(matches!(
    decode_total_value(&legacy),
    Err(Error::CorruptValue)
  ));
}

#[test]
fn envelope_skips_unknown_non_critical_tlv_and_rejects_critical() {
  let mut raw = encode_value(&slice()).expect("encoded value");
  // Trailing non-critical tag 7 with a one-byte payload is skipped.
  raw.extend_from_slice(&7_u16.to_be_bytes());
  raw.extend_from_slice(&1_u32.to_be_bytes());
  raw.push(9);
  assert_eq!(
    decode_value(&raw).expect("non-critical tail").sql_cpu_us,
    1_000
  );

  // An unknown critical tag cannot be dropped silently.
  let mut critical = encode_value(&slice()).expect("encoded value");
  critical.extend_from_slice(&anydb_base::tlv_critical(8).to_be_bytes());
  critical.extend_from_slice(&0_u32.to_be_bytes());
  assert!(decode_value(&critical).is_err());
}
