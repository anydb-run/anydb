//! Canonical trigger metadata value layout.

use anydb_base::ColId;
use anydb_trigger::{Enable, EventSet, Level, Timing, TransitionName, TriggerMeta};

fn trigger() -> TriggerMeta {
  TriggerMeta {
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
  }
}

#[test]
fn trigger_meta_round_trips() {
  let meta = trigger();
  let raw = meta.encode().expect("encode");
  assert_eq!(&raw[..4], b"TGM1");
  assert_eq!(TriggerMeta::decode(&raw).expect("decode"), meta);
}

#[test]
fn trigger_meta_rejects_bad_input() {
  assert!(TriggerMeta::decode(b"XXXX").is_err());
  let raw = trigger().encode().expect("encode");
  assert!(TriggerMeta::decode(&raw[..raw.len() - 1]).is_err());
  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(TriggerMeta::decode(&trailing).is_err());
  let mut bad_event = raw.clone();
  bad_event[4 + 1 + "audit_update".len() + 2] = 0x80;
  assert!(TriggerMeta::decode(&bad_event).is_err());
}
