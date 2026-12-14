//! Reserved system-table ranges and the auto-id window layout.

use std::error;

use anydb_catalog::{
  AUTOID_KIND_COLUMN, AdvisoryKind, AdvisoryLockId, AutoIdRowKey, SYS_ADVISORY_LOCK, SYS_AUTOID,
  SYS_CANCEL_SIGNAL, SYS_COLD_MANIFEST, SYS_DDL_JOB, SYS_DDL_LEASE, SYS_GC_LEASE, SYS_GC_TASK,
  SYS_IVM_LEASE, SYS_META_DB, SYS_META_ENUM, SYS_META_EXT, SYS_META_OBJ, SYS_META_OID,
  SYS_META_POLICY, SYS_META_PUB, SYS_META_SCHEMA, SYS_META_SEQ, SYS_META_SUB, SYS_META_TRIGGER,
  SYS_META_VIEW, SYS_NODE_LEASE, SYS_NOTIFY_LOG, SYS_REPL_SLOT, SYS_REPL_SNAPSHOT, SYS_SCHEMA_DIFF,
  SYS_SCHEMA_VER, SYS_SSI_EPOCH, SYS_STATS, SYS_SUB_LEASE, advisory_lock_key, autoid_db_end,
  autoid_db_prefix, autoid_key, autoid_object_end, autoid_object_prefix, autoid_table_end,
  autoid_table_prefix, autoid_tenant_end, is_meta_key, is_system_key, parse_autoid_key,
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn reserved_system_id_is_unique() -> TestResult {
  let id_li = [
    SYS_META_DB,
    SYS_META_SCHEMA,
    SYS_META_OBJ,
    SYS_META_OID,
    SYS_META_VIEW,
    SYS_META_SEQ,
    SYS_META_ENUM,
    SYS_META_POLICY,
    SYS_META_TRIGGER,
    SYS_META_PUB,
    SYS_META_SUB,
    SYS_META_EXT,
    SYS_GC_LEASE,
    SYS_SSI_EPOCH,
    SYS_DDL_JOB,
    SYS_COLD_MANIFEST,
    SYS_NOTIFY_LOG,
    SYS_REPL_SLOT,
    SYS_REPL_SNAPSHOT,
    SYS_IVM_LEASE,
    SYS_SCHEMA_VER,
    SYS_SCHEMA_DIFF,
    SYS_NODE_LEASE,
    SYS_DDL_LEASE,
    SYS_ADVISORY_LOCK,
    SYS_SUB_LEASE,
    SYS_CANCEL_SIGNAL,
    SYS_STATS,
    SYS_AUTOID,
    SYS_GC_TASK,
  ];
  for (pos, id) in id_li.iter().enumerate() {
    assert!(!id_li[pos + 1..].contains(id), "duplicate system id {id}");
  }
  assert_eq!(SYS_AUTOID, 133);
  const {
    assert!(SYS_REPL_SLOT == 78 && SYS_REPL_SLOT >= anydb_catalog::META_STREAM_END);
  }
  const {
    assert!(SYS_REPL_SNAPSHOT == 79 && SYS_REPL_SNAPSHOT >= anydb_catalog::META_STREAM_END);
  }
  let key = autoid_key(1, 2, AUTOID_KIND_COLUMN, 3, 4);
  assert!(is_system_key(&key));
  assert!(!is_meta_key(&key));
  assert!(
    autoid_tenant_end(u64::MAX) > autoid_key(u64::MAX, u64::MAX, u8::MAX, u64::MAX, u64::MAX)
  );
  Ok(())
}

#[test]
fn coordination_table_stay_outside_the_metadata_stream() -> TestResult {
  for key in [
    autoid_key(1, 2, AUTOID_KIND_COLUMN, 3, 4),
    anydb_catalog::node_lease_key(1),
    anydb_catalog::ddl_shard_lease_key(1),
    advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Big, 3)),
    anydb_catalog::sub_lease_key(1, 2, 3),
    anydb_catalog::cancel_signal_key(1, 3),
  ] {
    assert!(!is_meta_key(&key));
    assert!(is_system_key(&key));
  }
  Ok(())
}

#[test]
fn autoid_five_tuple_prefix_and_end_stay_strictly_isolated() {
  let obj_li = [7_u64, (1_u64 << 31) - 1, (1_u64 << 32) + 7, u64::MAX];
  for (pos, &obj_a) in obj_li.iter().enumerate() {
    let prefix = autoid_table_prefix(1, 1, obj_a);
    let end = autoid_table_end(1, 1, obj_a);
    let col_min = autoid_key(1, 1, AUTOID_KIND_COLUMN, obj_a, 0);
    let col_max = autoid_key(1, 1, AUTOID_KIND_COLUMN, obj_a, u64::MAX);
    assert!(prefix <= col_min && col_min < end);
    assert!(prefix <= col_max && col_max < end);
    assert_eq!(
      parse_autoid_key(&col_min),
      Some(AutoIdRowKey {
        tenant_id: 1,
        db_id: 1,
        kind: AUTOID_KIND_COLUMN,
        object_id: obj_a,
        sub_id: 0,
      })
    );
    assert_eq!(
      parse_autoid_key(&col_max),
      Some(AutoIdRowKey {
        tenant_id: 1,
        db_id: 1,
        kind: AUTOID_KIND_COLUMN,
        object_id: obj_a,
        sub_id: u64::MAX,
      })
    );

    // Every non-column domain in the same database stays outside [prefix, end).
    let sys_oid = autoid_key(1, 1, 4, 0, 0);
    assert!(sys_oid >= end, "table {obj_a} spilled into system domain");

    // Adjacent database stays outside [prefix, end).
    let next_db = autoid_key(1, 2, AUTOID_KIND_COLUMN, 1, 1);
    assert!(next_db >= end);

    // Every other object id stays disjoint.
    for (other_pos, &obj_b) in obj_li.iter().enumerate() {
      if other_pos != pos {
        let other = autoid_key(1, 1, AUTOID_KIND_COLUMN, obj_b, 1);
        assert!(other < prefix || other >= end);
      }
    }
  }

  // Trailing 0xFF bytes across every field stay bounded by strict successors.
  let edge_obj_prefix = autoid_object_prefix(u64::MAX, u64::MAX, u8::MAX, u64::MAX);
  let edge_obj_end = autoid_object_end(u64::MAX, u64::MAX, u8::MAX, u64::MAX);
  let edge_key = autoid_key(u64::MAX, u64::MAX, u8::MAX, u64::MAX, u64::MAX);
  assert!(edge_obj_prefix <= edge_key && edge_key < edge_obj_end);
  assert_eq!(
    parse_autoid_key(&edge_key),
    Some(AutoIdRowKey {
      tenant_id: u64::MAX,
      db_id: u64::MAX,
      kind: u8::MAX,
      object_id: u64::MAX,
      sub_id: u64::MAX,
    })
  );
  assert!(autoid_db_prefix(u64::MAX, u64::MAX) < edge_key);
  assert!(edge_key < autoid_db_end(u64::MAX, u64::MAX));
  assert!(
    autoid_key(1, 1, AUTOID_KIND_COLUMN, (1_u64 << 32) + 7, 1)
      != autoid_key(1, 1, AUTOID_KIND_COLUMN, 7, 1)
  );
  assert!(parse_autoid_key(&edge_key[..edge_key.len() - 1]).is_none());
}

#[test]
fn advisory_key_spaces_never_collide() {
  let raw = 0x0000_0001_0000_0002_u64;
  let big = advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Big, raw));
  let pair = advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Pair, raw));
  assert_ne!(big, pair);
  assert_eq!(big.len(), pair.len());
}
