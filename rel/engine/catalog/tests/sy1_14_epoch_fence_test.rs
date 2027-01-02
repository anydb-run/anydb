//! Regression tests for SY1_14 lightweight `EpochFenceMap` and lazy `CatalogCache`.

use std::error::Error;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  CatalogCache, CatalogInvalidation, ColumnMeta, Error as CatalogError, ReplicaIdentity,
  TableExtList, TableKey, TableMeta,
};
use anydb_spi_type::SqlType;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

fn mk_table(org: u64, db: u64, schema: u64, table_id: u64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(schema),
    table_id: TableId::new(table_id),
    name: format!("t_{table_id}").into(),
    pg_oid: 20_000 + table_id as u32,
    phys_table_id: 4096 + table_id as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn mk_key(org: u64, db: u64, schema: u64, table_id: u64) -> TableKey {
  TableKey::new(
    OrgId::new(org),
    DatabaseId::new(db),
    SchemaId::new(schema),
    TableId::new(table_id),
  )
}

#[test]
fn sy1_14_catalog_cache_allocates_payload_lazily_and_honors_disable() -> TestResult {
  let cache = CatalogCache::new(64)?;
  assert_eq!(cache.capacity(), 64);
  assert_eq!(cache.len(), 0);
  assert!(cache.is_empty());
  assert!(!cache.has_payload_cache());

  // Epoch fencing works with zero LRU/index heap allocation.
  let k1 = mk_key(1, 1, 1, 10);
  let k2 = mk_key(2, 1, 1, 10);
  let ep_before = cache.fence().observed_epoch(k1);
  let peer_before = cache.fence().observed_epoch(k2);
  cache.fence().advance_db(1, 1);
  assert!(cache.fence().observed_epoch(k1) > ep_before);
  assert_eq!(cache.fence().observed_epoch(k2), peer_before);
  assert!(!cache.has_payload_cache());

  // Writing an entry allocates payload cache lazily on first write.
  assert!(cache.put(mk_table(1, 1, 1, 10)).is_none());
  assert!(cache.has_payload_cache());
  assert_eq!(cache.len(), 1);
  assert!(cache.get(k1).is_some());

  // Disabling payload cache frees LRU tables while keeping epoch fences intact.
  let obs_mid = cache.observed_epoch(k1);
  cache.disable_payload_cache();
  assert!(!cache.has_payload_cache());
  assert_eq!(cache.len(), 0);
  assert!(cache.get(k1).is_none());

  // Fresh puts while disabled honor the fence verdict without allocating LRU.
  assert!(cache.put_with_ext_if_fresh(mk_table(1, 1, 1, 10), TableExtList::default(), obs_mid));
  assert!(!cache.has_payload_cache());

  cache.fence().advance_table_id(1, 1, 10);
  assert!(
    !cache.put_with_ext_if_fresh(mk_table(1, 1, 1, 10), TableExtList::default(), obs_mid),
    "disabled payload cache must still reject stale puts via EpochFenceMap"
  );
  assert!(!cache.has_payload_cache());
  Ok(())
}

#[test]
fn sy1_14_fence_only_cache_tracks_hierarchical_invalidation_isolation() -> TestResult {
  let cache = CatalogCache::new_fence_only(128);
  assert!(!cache.has_payload_cache());
  assert_eq!(cache.len(), 0);

  let org1_t1 = mk_key(1, 10, 1, 100);
  let org1_t2 = mk_key(1, 10, 2, 101);
  let org2_t1 = mk_key(2, 10, 1, 100);

  let obs_1_t1 = cache.observed_epoch(org1_t1);
  let obs_1_t2 = cache.observed_epoch(org1_t2);
  let obs_2_t1 = cache.observed_epoch(org2_t1);

  cache.apply_invalidation(CatalogInvalidation::schema(1, 10, 1));
  assert!(cache.observed_epoch(org1_t1) > obs_1_t1);
  assert_eq!(cache.observed_epoch(org1_t2), obs_1_t2);
  assert_eq!(cache.observed_epoch(org2_t1), obs_2_t1);

  cache.apply_invalidation(CatalogInvalidation::org(1));
  assert!(cache.observed_epoch(org1_t2) > obs_1_t2);
  assert_eq!(cache.observed_epoch(org2_t1), obs_2_t1);

  let gen_before = cache.name_generation();
  cache.apply_invalidation(CatalogInvalidation::All { new_epoch: 1 });
  assert!(cache.observed_epoch(org2_t1) > obs_2_t1);
  assert!(cache.name_generation() > gen_before);
  assert!(!cache.has_payload_cache());
  Ok(())
}

#[test]
fn gv5_40_catalog_cache_validates_capacity_and_registers_reclaim_on_runtime() -> TestResult {
  assert!(matches!(
    CatalogCache::new(0),
    Err(CatalogError::Capacity { cap: 0 })
  ));
  let max_cap = u32::MAX as usize;
  assert!(matches!(
    CatalogCache::new(max_cap),
    Err(CatalogError::Capacity { cap }) if cap == max_cap
  ));

  // Outside an executor, `NoExecutor` is ignored while lazy payload write succeeds.
  let no_rt = CatalogCache::new(4)?;
  assert!(!no_rt.has_payload_cache());
  assert!(no_rt.put(mk_table(1, 1, 1, 1)).is_none());
  assert!(no_rt.has_payload_cache());

  // Inside an executor, reclaim registration succeeds without losing lazy payload allocation.
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = CatalogCache::new(4)?;
    assert!(!cache.has_payload_cache());
    for id in 1..=4_u64 {
      assert!(cache.put(mk_table(1, 1, 1, id)).is_none());
    }
    assert_eq!(cache.len(), 4);
    cache.reclaim();
    assert_eq!(cache.len(), 2);
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}
