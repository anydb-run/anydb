//! Reserved system-table ranges and the auto-id window layout.

use std::error;

use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, SYS_ADVISORY_LOCK, SYS_AUTOID, SYS_CANCEL_SIGNAL,
  SYS_COLD_MANIFEST, SYS_DDL_JOB, SYS_DDL_LEASE, SYS_GC_LEASE, SYS_GC_TASK, SYS_IVM_LEASE,
  SYS_META_DB, SYS_META_ENUM, SYS_META_EXT, SYS_META_OBJ, SYS_META_OID, SYS_META_POLICY,
  SYS_META_PUB, SYS_META_ROLE, SYS_META_SCHEMA, SYS_META_SEQ, SYS_META_SUB, SYS_META_TRIGGER,
  SYS_META_VIEW, SYS_NODE_LEASE, SYS_NOTIFY_LOG, SYS_REPL_SLOT, SYS_REPL_SNAPSHOT, SYS_SCHEMA_DIFF,
  SYS_SCHEMA_VER, SYS_SSI_EPOCH, SYS_STATS, SYS_SUB_LEASE, advisory_lock_key, autoid_key,
  autoid_tenant_end, is_meta_key, is_system_key,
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
    SYS_META_ROLE,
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
  let key = autoid_key(1, 2, 3);
  assert!(is_system_key(&key));
  assert!(!is_meta_key(&key));
  assert!(autoid_tenant_end(u64::MAX) > autoid_key(u64::MAX, u64::MAX, u64::MAX));
  Ok(())
}

#[test]
fn coordination_table_stay_outside_the_metadata_stream() -> TestResult {
  for key in [
    autoid_key(1, 2, 3),
    anydb_catalog::node_lease_key(1),
    anydb_catalog::ddl_shard_lease_key(1),
    advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Big, 3)),
    anydb_catalog::sub_lease_key(1, 2, 3),
    anydb_catalog::cancel_signal_key(1, 2, 3),
  ] {
    assert!(!is_meta_key(&key));
    assert!(is_system_key(&key));
  }
  Ok(())
}

#[test]
fn advisory_key_spaces_never_collide() {
  let raw = 0x0000_0001_0000_0002_u64;
  let big = advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Big, raw));
  let pair = advisory_lock_key(1, 2, AdvisoryLockId::new(AdvisoryKind::Pair, raw));
  assert_ne!(big, pair);
  assert_eq!(big.len(), pair.len());
}
