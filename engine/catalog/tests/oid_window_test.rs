//! Bounded OID window table and reserved system-id invariants.

use std::error;

use anydb_catalog::{
  DEFAULT_OID_WINDOW_CAP, DEFAULT_OID_WINDOW_TTL_MS, OidWindowMap, SYS_AUTOID, SYS_COLD_MANIFEST,
  SYS_DDL_JOB, SYS_GC_LEASE, SYS_ID_GEN, SYS_IVM_LEASE, SYS_META_DB, SYS_META_OBJ, SYS_META_OID,
  SYS_META_ROLE, SYS_META_SCHEMA, SYS_NOTIFY_LOG, SYS_REPL_SLOT, SYS_REPL_SNAPSHOT, SYS_SSI_EPOCH,
  SYS_STATS, SYS_USAGE_BUCKET, SYS_USAGE_CURRENT, SYS_USAGE_LEASE, SYS_USAGE_TABLE, autoid_key,
  autoid_tenant_end, is_meta_key, is_system_key,
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn reserved_system_id_is_unique() -> TestResult {
  let cdc = [
    SYS_META_DB,
    SYS_META_SCHEMA,
    SYS_META_OBJ,
    SYS_META_OID,
    SYS_ID_GEN,
    SYS_GC_LEASE,
    SYS_SSI_EPOCH,
    SYS_DDL_JOB,
    SYS_COLD_MANIFEST,
    SYS_NOTIFY_LOG,
    SYS_REPL_SLOT,
    SYS_REPL_SNAPSHOT,
    SYS_IVM_LEASE,
    SYS_META_ROLE,
  ];
  let non_cdc = [
    SYS_USAGE_CURRENT,
    SYS_USAGE_BUCKET,
    SYS_USAGE_TABLE,
    SYS_USAGE_LEASE,
    SYS_STATS,
    SYS_AUTOID,
  ];
  let mut all = cdc.to_vec();
  all.extend_from_slice(&non_cdc);
  for (pos, id) in all.iter().enumerate() {
    assert!(!all[pos + 1..].contains(id), "duplicate system id {id}");
  }
  assert_eq!(SYS_AUTOID, 133);
  let key = autoid_key(1, 2, 3);
  assert!(is_system_key(&key));
  assert!(!is_meta_key(&key));
  assert!(autoid_tenant_end(u64::MAX) > autoid_key(u64::MAX, u64::MAX, u64::MAX));
  Ok(())
}

#[test]
fn lru_evicts_the_least_recently_used_window() -> TestResult {
  let mut map = OidWindowMap::new(3, DEFAULT_OID_WINDOW_TTL_MS)?;
  map.insert((0, 0), 1, 3, 0);
  map.insert((0, 1), 1, 3, 0);
  map.insert((0, 2), 1, 3, 0);
  assert_eq!(map.len(), 3);
  assert_eq!(map.take((0, 0), 0), Some(1));

  let evicted = map.insert((0, 3), 1, 3, 0);
  assert_eq!(evicted, Some((0, 1)));
  assert_eq!(map.len(), 3);
  assert!(map.contains((0, 0)));
  assert!(!map.contains((0, 1)));
  assert!(map.slot_cnt() <= 3);
  Ok(())
}

#[test]
fn idle_window_expires_after_ttl() -> TestResult {
  let ttl_ms = 1_000;
  let mut map = OidWindowMap::new(4, ttl_ms)?;
  map.insert((1, 1), 5, 9, 100);
  assert_eq!(map.take((1, 1), 100), Some(5));
  assert_eq!(map.take((1, 1), 100 + ttl_ms), Some(6));
  assert_eq!(map.take((1, 1), 100 + ttl_ms + 1), None);
  assert!(!map.contains((1, 1)));
  assert!(map.is_empty());
  Ok(())
}

#[test]
fn reclaim_and_sweep_keep_the_table_bounded() -> TestResult {
  let mut map = OidWindowMap::new(DEFAULT_OID_WINDOW_CAP, 1_000)?;
  for seq in 0..32 {
    map.insert((7, seq), 1, 4, 0);
  }
  assert_eq!(map.len(), 32);
  assert_eq!(map.reclaim(8), 24);
  assert_eq!(map.len(), 8);

  map.insert((7, 100), 1, 4, 5_000);
  assert_eq!(map.sweep_expired(1_001), 8);
  assert_eq!(map.len(), 1);
  assert!(map.contains((7, 100)));
  Ok(())
}
