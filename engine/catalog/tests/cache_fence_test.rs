//! Cache invalidation watermarks and explicit LRU eviction.

use std::{error, rc::Rc};

use anydb_base::{ColId, DatabaseId, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy};
use anydb_catalog::{
  BoundedLru, CachedTable, CatalogCache, CatalogInvalidation, ColumnMeta, MetaStream,
  ReplicaIdentity, TableExtList, TableKey, TableMeta,
};
use anydb_kv::{CdcEvent, CdcOp};

type TestResult = Result<(), Box<dyn error::Error>>;

fn table(tenant: u64, db: u64, table_id: u64) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(tenant),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn invalidation_epoch_fences_an_in_flight_load() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let key = TableKey::new(
    TenantId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let observed = cache.observed_epoch(key);
  let msg = CatalogInvalidation {
    tenant_id: 1,
    db_id: 2,
    schema_id: 1,
    table_id: 3,
    new_epoch: 99,
  };
  cache.apply_invalidation(msg);
  assert!(!cache.put_with_ext_if_fresh(table(1, 2, 3), Default::default(), observed));
  Ok(())
}

#[test]
fn saturated_remote_epoch_still_fences_the_next_invalidation() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let key = TableKey::new(
    TenantId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let msg = CatalogInvalidation {
    tenant_id: 1,
    db_id: 2,
    schema_id: 1,
    table_id: 3,
    new_epoch: u64::MAX,
  };
  cache.apply_invalidation(msg);
  let observed = cache.observed_epoch(key);
  cache.apply_invalidation(CatalogInvalidation {
    new_epoch: 1,
    ..msg
  });
  assert!(!cache.put_with_ext_if_fresh(table(1, 2, 3), Default::default(), observed));
  Ok(())
}

#[test]
fn stale_cold_load_keeps_the_decoded_table_snapshot() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let key = TableKey::new(
    TenantId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let observed = cache.observed_epoch(key);
  let meta = table(1, 2, 3);
  let cached = Rc::new(CachedTable::new(meta.clone(), TableExtList::default()));
  cache.apply_invalidation(CatalogInvalidation {
    tenant_id: 1,
    db_id: 2,
    schema_id: 1,
    table_id: 3,
    new_epoch: 7,
  });
  assert!(!cache.put_rc_if_fresh(Rc::clone(&cached), observed));
  // `Catalog::get_table_rc` hands back the decoded snapshot even when the
  // install lost the invalidation race, instead of reporting a missing table.
  assert_eq!(cached.meta.as_ref(), &meta);
  assert!(cache.get(key).is_none());
  Ok(())
}

#[test]
fn remove_db_fences_a_cold_load_that_started_before_it() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let key = TableKey::new(
    TenantId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let observed = cache.observed_epoch(key);
  cache.remove_db(1, 2);
  assert!(!cache.put_with_ext_if_fresh(table(1, 2, 3), Default::default(), observed));
  Ok(())
}

#[test]
fn lru_put_evicting_and_remove_where() -> TestResult {
  let lru = BoundedLru::new(2)?;
  assert!(lru.put_evicting(1_u64, 10_u64).is_none());
  assert!(lru.put_evicting(2, 20).is_none());
  assert_eq!(lru.put_evicting(3, 30), Some((1, 10)));
  assert_eq!(lru.len(), 2);
  let removed = lru.remove_where(|_, value| *value == 30);
  assert_eq!(removed, vec![(3, 30)]);
  assert!(lru.contains(&2));
  assert!(!lru.contains(&3));
  Ok(())
}

#[test]
fn every_metadata_table_projects_an_invalidation() -> TestResult {
  let event = CdcEvent {
    start_ts: 1,
    commit_ts: 2,
    op: CdcOp::Insert,
    key: anydb_catalog::db_key(1, 2),
    value: Vec::new(),
    old_value: None,
    txn_source: 0,
  };
  for key in [
    anydb_catalog::tenant_key(1),
    anydb_catalog::db_key(1, 2),
    anydb_catalog::schema_key(1, 2, 3),
    anydb_catalog::obj_key(1, 2, 3, 4),
    anydb_catalog::oid_key(1, 2, 20_000),
    anydb_catalog::role_key(1, 2),
    anydb_catalog::view_key(1, 2, 3, 4),
    anydb_catalog::seq_key(1, 2, 3, 4),
    anydb_catalog::enum_key(1, 2, 3, 4),
    anydb_catalog::policy_key(1, 2, 3, 4),
    anydb_catalog::trigger_key(1, 2, 3, 4),
    anydb_catalog::pub_key(1, 2, 3, 4),
    anydb_catalog::sub_key(1, 2, 3, 4),
    anydb_catalog::ext_key(1, 2, 3, 4),
    anydb_catalog::schema_ver_key(1, 2),
    anydb_catalog::schema_diff_key(1, 2, 3),
  ] {
    let event = CdcEvent {
      key: key.clone(),
      ..event.clone()
    };
    assert!(
      MetaStream::invalidation(&event).is_some(),
      "metadata key must project: {key:?}"
    );
  }
  Ok(())
}
