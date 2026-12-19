//! r11p18: replication slot and snapshot keys carry the full reversible name.

use anydb_catalog::{
  REPL_NAME_MAX_LEN, parse_repl_slot_key, parse_repl_snapshot_key, repl_slot_key,
  repl_snapshot_key, table_prefix_with,
};
use ihash::{HashSet, HashSetExt};

#[test]
fn repl_keys_round_trip_the_complete_name() {
  let max_name = "a".repeat(REPL_NAME_MAX_LEN);
  let name_li = [
    "slot",
    "slot_",
    "slot_a",
    "slot_aa",
    max_name.as_str(),
    "多字节名称",
  ];
  for org in [0_u64, 1, u64::MAX] {
    for db in [0_u64, 2, u64::MAX] {
      let mut slot_seen = HashSet::new();
      let mut snap_seen = HashSet::new();
      for name in name_li {
        let slot = repl_slot_key(org, db, name);
        assert_eq!(parse_repl_slot_key(&slot), Some((org, db, name)));

        let snap = repl_snapshot_key(org, db, name);
        assert_eq!(parse_repl_snapshot_key(&snap), Some((org, db, name)));
        assert_ne!(slot, snap);
        assert!(slot_seen.insert(slot));
        assert!(snap_seen.insert(snap));
      }
    }
  }
  // The same name in another org or database must not share a key.
  assert_ne!(repl_slot_key(1, 2, "slot_a"), repl_slot_key(2, 2, "slot_a"));
  assert_ne!(repl_slot_key(1, 2, "slot_a"), repl_slot_key(1, 3, "slot_a"));
  assert_ne!(
    repl_snapshot_key(1, 2, "slot_a"),
    repl_snapshot_key(1, 3, "slot_a")
  );
}

#[test]
fn repl_key_parsers_reject_malformed_rows() {
  let wrong_table = repl_snapshot_key(1, 2, "slot_a");
  assert_eq!(parse_repl_slot_key(&wrong_table), None);
  assert_eq!(
    parse_repl_snapshot_key(&repl_slot_key(1, 2, "slot_a")),
    None
  );

  let mut prefix_only = table_prefix_with(anydb_catalog::SYS_REPL_SLOT, 16);
  prefix_only.extend_from_slice(&1_u64.to_be_bytes());
  prefix_only.extend_from_slice(&2_u64.to_be_bytes());
  assert_eq!(parse_repl_slot_key(&prefix_only), None);

  let mut truncated = table_prefix_with(anydb_catalog::SYS_REPL_SLOT, 16);
  truncated.extend_from_slice(&1_u64.to_be_bytes());
  truncated.extend_from_slice(&2_u32.to_be_bytes());
  assert_eq!(parse_repl_slot_key(&truncated), None);

  let overlong = "a".repeat(REPL_NAME_MAX_LEN + 1);
  assert_eq!(
    parse_repl_slot_key(&repl_slot_key(1, 2, &overlong)),
    None
  );
  assert_eq!(
    parse_repl_snapshot_key(&repl_snapshot_key(1, 2, &overlong)),
    None
  );

  let mut invalid_utf8 = table_prefix_with(anydb_catalog::SYS_REPL_SNAPSHOT, 17);
  invalid_utf8.extend_from_slice(&1_u64.to_be_bytes());
  invalid_utf8.extend_from_slice(&2_u64.to_be_bytes());
  invalid_utf8.push(0xff);
  assert_eq!(parse_repl_snapshot_key(&invalid_utf8), None);
}
