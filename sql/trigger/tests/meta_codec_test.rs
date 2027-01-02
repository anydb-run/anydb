//! Canonical trigger metadata value layout.

use anydb_base::{ColId, Error as BaseError, TableId};
use anydb_catalog::Error as CatalogError;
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
  assert_eq!(&raw[..4], b"TGM2");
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

#[test]
fn trigger_meta_rejects_bad_input() {
  assert!(matches!(
    TriggerMeta::decode(b"XXXX"),
    Err(CatalogError::CorruptValue)
  ));
  let raw = trigger().encode().expect("encode");
  let mut legacy = raw.clone();
  legacy[3] = b'1';
  assert!(matches!(
    TriggerMeta::decode(&legacy),
    Err(CatalogError::CorruptValue)
  ));
  assert!(matches!(
    TriggerMeta::decode(&raw[..raw.len() - 1]),
    Err(CatalogError::Wire(BaseError::Codec("wire truncated")))
  ));
  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(matches!(
    TriggerMeta::decode(&trailing),
    Err(CatalogError::CorruptValue)
  ));
  let mut bad_event = raw.clone();
  // TGM2 (4) + oid (8) + name len (4) + name + timing (1) + level (1) = event_bits offset.
  bad_event[4 + 8 + 4 + "audit_update".len() + 2] = 0x80;
  assert!(matches!(
    TriggerMeta::decode(&bad_event),
    Err(CatalogError::CorruptValue)
  ));

  // GV7_39: oversized col_cnt / arg_cnt bounds fail closed before unbounded decode loops.
  let col_cnt_off = 4 + 8 + 4 + "audit_update".len() + 4;
  let mut too_many_cols = raw.clone();
  too_many_cols[col_cnt_off..col_cnt_off + 4].copy_from_slice(&1_025_u32.to_le_bytes());
  assert!(matches!(
    TriggerMeta::decode(&too_many_cols),
    Err(CatalogError::CorruptValue)
  ));
}
