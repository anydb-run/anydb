//! Canonical trigger metadata value layout.

use anydb_base::{ColId, TableId};
use anydb_catalog::Error as CatalogError;
use anydb_spi_type::KeyspaceId;
use anydb_trigger::{Enable, EventSet, Level, Timing, TransitionName, TriggerMeta};

fn trigger() -> TriggerMeta {
  TriggerMeta {
    oid: 16_385,
    name: "audit_update".into(),
    timing: Timing::After,
    level: Level::Row,
    event_set: EventSet::INSERT.union(EventSet::UPDATE),
    update_col_li: vec![ColId::new(3), ColId::new(5)],
    when_expr: Some("NEW.total > 0".into()),
    function: "audit".into(),
    arg_li: vec!["one".into(), "two".into()],
    enable: Enable::Always,
    transition: TransitionName {
      old: Some("old_rows".into()),
      new: None,
    },
    is_constraint: true,
    deferrable: true,
    initially_deferred: true,
    constr_rel_id: Some(TableId::new(42)),
  }
}

#[test]
fn trigger_meta_round_trips() {
  let meta = trigger();
  let raw = meta.encode().expect("encode");
  assert_eq!(&raw[..4], b"TGM3");
  assert_eq!(TriggerMeta::decode(&raw).expect("decode"), meta);

  let mut plain = TriggerMeta::new(
    "plain",
    Timing::Before,
    Level::Row,
    EventSet::INSERT,
    "fn_plain",
  );
  plain.oid = 101;
  let plain_raw = plain.encode().expect("encode plain");
  assert_eq!(
    TriggerMeta::decode(&plain_raw).expect("decode plain"),
    plain
  );
}

fn recompute_tgm3_crc(raw: &mut [u8]) {
  let body_crc = crc32c(&raw[24..]);
  raw[16..20].copy_from_slice(&body_crc.to_le_bytes());
  let hdr_crc = crc32c(&raw[..20]);
  raw[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
}

fn crc32c(data: &[u8]) -> u32 {
  let mut crc = !0_u32;
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
    }
  }
  !crc
}

#[test]
fn trigger_meta_rejects_bad_input() {
  assert!(matches!(
    TriggerMeta::decode(b"XXXX"),
    Err(CatalogError::CorruptValue)
  ));
  let raw = trigger().encode().expect("encode");
  let mut legacy = raw.clone();
  legacy[3] = b'2';
  assert!(matches!(
    TriggerMeta::decode(&legacy),
    Err(CatalogError::CorruptValue)
  ));
  assert!(matches!(
    TriggerMeta::decode(&raw[..raw.len() - 1]),
    Err(CatalogError::CorruptValue)
  ));
  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(matches!(
    TriggerMeta::decode(&trailing),
    Err(CatalogError::CorruptValue)
  ));

  // Bad incompat_flags (bytes 10..12 in AnyFrame v1) with recomputed header CRC fails closed.
  let mut bad_incompat = raw.clone();
  bad_incompat[10..12].copy_from_slice(&(1_u16 << 7).to_le_bytes());
  recompute_tgm3_crc(&mut bad_incompat);
  assert!(matches!(
    TriggerMeta::decode(&bad_incompat),
    Err(CatalogError::CorruptValue)
  ));

  let mut bad_event = raw.clone();
  // TGM3 hdr (24) + oid (8) + name len (4) + name + timing (1) + level (1) = event_bits offset.
  bad_event[24 + 8 + 4 + "audit_update".len() + 2] = 0x80;
  recompute_tgm3_crc(&mut bad_event);
  assert!(matches!(
    TriggerMeta::decode(&bad_event),
    Err(CatalogError::CorruptValue)
  ));

  // GV7_39: oversized col_cnt / arg_cnt bounds fail closed before unbounded decode loops.
  let col_cnt_off = 24 + 8 + 4 + "audit_update".len() + 4;
  let mut too_many_cols = raw.clone();
  too_many_cols[col_cnt_off..col_cnt_off + 4].copy_from_slice(&1_025_u32.to_le_bytes());
  recompute_tgm3_crc(&mut too_many_cols);
  assert!(matches!(
    TriggerMeta::decode(&too_many_cols),
    Err(CatalogError::CorruptValue)
  ));
}

#[test]
fn gv10_16_trigger_meta_aad_rejects_table_and_keyspace_swap() {
  let meta = trigger();
  let ks1 = KeyspaceId::new(11).expect("ks1");
  let ks2 = KeyspaceId::new(22).expect("ks2");
  let raw = meta.encode_for(ks1, 100).expect("encode_for");
  assert_eq!(
    TriggerMeta::decode_for(&raw, ks1, 100).expect("decode_for"),
    meta
  );
  assert!(matches!(
    TriggerMeta::decode_for(&raw, ks1, 200),
    Err(CatalogError::CorruptValue)
  ));
  assert!(matches!(
    TriggerMeta::decode_for(&raw, ks2, 100),
    Err(CatalogError::CorruptValue)
  ));

  // Corrupting hdr_crc, payload_crc, or body bytes fails closed.
  let mut bad_hdr = raw.clone();
  bad_hdr[23] ^= 0x01;
  assert!(matches!(
    TriggerMeta::decode_for(&bad_hdr, ks1, 100),
    Err(CatalogError::CorruptValue)
  ));
  let mut bad_payload_crc = raw.clone();
  bad_payload_crc[16] ^= 0x01;
  assert!(matches!(
    TriggerMeta::decode_for(&bad_payload_crc, ks1, 100),
    Err(CatalogError::CorruptValue)
  ));
  let mut bad_body = raw.clone();
  bad_body[24] ^= 0x01;
  assert!(matches!(
    TriggerMeta::decode_for(&bad_body, ks1, 100),
    Err(CatalogError::CorruptValue)
  ));

  // Forging oid inside body with valid AnyFrame CRCs still fails AAD binding.
  let mut forged_oid = raw;
  let swapped_oid = (meta.oid + 1).to_le_bytes();
  forged_oid[24..32].copy_from_slice(&swapped_oid);
  recompute_tgm3_crc(&mut forged_oid);
  assert!(matches!(
    TriggerMeta::decode_for(&forged_oid, ks1, 100),
    Err(CatalogError::CorruptValue)
  ));
}
