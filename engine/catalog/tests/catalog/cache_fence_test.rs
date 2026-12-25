//! Cache invalidation watermarks and explicit LRU eviction.

use std::{error, rc::Rc};

use anydb_base::{
  BoundedLru, ColId, DatabaseId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  CachedTable, Catalog, CatalogCache, CatalogInvalidation, ColumnMeta, DatabaseMeta,
  FIRST_USER_OID, MetaObject, MetaStream, ReplicaIdentity, TableExtList, TableKey, TableMeta,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CdcEvent, CdcOp, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId};
use hio::MockRuntime;
use hio_sync::Notify;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table(org: u64, db: u64, table_id: u64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 4096,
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

#[test]
fn invalidation_epoch_fences_an_in_flight_load() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let key = TableKey::new(
    OrgId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let observed = cache.observed_epoch(key);
  let msg = CatalogInvalidation::Table {
    org_id: 1,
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
    OrgId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let msg = CatalogInvalidation::Table {
    org_id: 1,
    db_id: 2,
    schema_id: 1,
    table_id: 3,
    new_epoch: u64::MAX,
  };
  cache.apply_invalidation(msg);
  let observed = cache.observed_epoch(key);
  cache.apply_invalidation(CatalogInvalidation::Table {
    org_id: 1,
    db_id: 2,
    schema_id: 1,
    table_id: 3,
    new_epoch: 1,
  });
  assert!(!cache.put_with_ext_if_fresh(table(1, 2, 3), Default::default(), observed));
  Ok(())
}

#[test]
fn stale_cold_load_keeps_the_decoded_table_snapshot() -> TestResult {
  let cache = CatalogCache::new(8)?;
  let key = TableKey::new(
    OrgId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let observed = cache.observed_epoch(key);
  let meta = table(1, 2, 3);
  let cached = Rc::new(CachedTable::new(meta.clone(), TableExtList::default()));
  cache.apply_invalidation(CatalogInvalidation::Table {
    org_id: 1,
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
    OrgId::new(1),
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
fn lru_insert_and_remove_where() -> TestResult {
  let lru = BoundedLru::new(2)?;
  assert!(lru.insert(1_u64, 10_u64).is_none());
  assert!(lru.insert(2, 20).is_none());
  assert_eq!(lru.insert(3, 30), Some((1, 10)));
  assert_eq!(lru.len(), 2);
  let removed = lru.remove_where(|_, value| *value == 30);
  assert_eq!(removed, vec![(3, 30)]);
  assert!(lru.contains(&2));
  assert!(!lru.contains(&3));
  Ok(())
}

#[test]
fn every_metadata_row_projects_a_targeted_invalidation() -> TestResult {
  let event = CdcEvent {
    commit_ts: HlcTs::new(2, 0),
    seq: 1,
    txn_source: 0,
    op: CdcOp::Put,
    key: anydb_catalog::db_key(1, 2),
    val: Some(Vec::new()),
  };
  let project = |key: Vec<u8>, value: Vec<u8>| {
    MetaStream::invalidation(&CdcEvent {
      key,
      val: Some(value),
      ..event.clone()
    })
  };
  for key in [
    anydb_catalog::db_key(1, 2),
    anydb_catalog::oid_key(1, 2, 20_000),
    anydb_catalog::schema_ver_key(1, 2),
  ] {
    assert!(
      matches!(
        project(key.clone(), Vec::new()),
        Some(CatalogInvalidation::Database {
          org_id: 1,
          db_id: 2
        })
      ),
      "database row must target its database: {key:?}"
    );
  }
  for key in [
    anydb_catalog::schema_key(1, 2, 3),
    anydb_catalog::view_key(1, 2, 3, 4),
    anydb_catalog::seq_key(1, 2, 3, 4),
    anydb_catalog::enum_key(1, 2, 3, 4),
    anydb_catalog::policy_key(1, 2, 3, 4),
    anydb_catalog::trigger_key(1, 2, 3, 4),
    anydb_catalog::pub_key(1, 2, 3, 4),
    anydb_catalog::sub_key(1, 2, 3, 4),
    anydb_catalog::ext_key(1, 2, 3, 4),
  ] {
    assert!(
      matches!(
        project(key.clone(), Vec::new()),
        Some(CatalogInvalidation::Schema {
          org_id: 1,
          db_id: 2,
          schema_id: 3
        })
      ),
      "schema-scoped row must target its schema: {key:?}"
    );
  }
  assert!(matches!(
    project(anydb_catalog::obj_key(1, 2, 3, 4), Vec::new()),
    Some(CatalogInvalidation::Table {
      org_id: 1,
      db_id: 2,
      schema_id: 3,
      table_id: 4,
      ..
    })
  ));
  // Org and role identity rows belong to the org control plane and must
  // never wipe this cache.
  let mut org_key = anydb_catalog::table_prefix_with(16, 9);
  org_key.push(b'r');
  org_key.extend_from_slice(&1_u64.to_be_bytes());
  let mut org_role_key = anydb_catalog::table_prefix_with(18, 18);
  org_role_key.extend_from_slice(&1_u64.to_be_bytes());
  org_role_key.push(b'r');
  org_role_key.push(EngineId::PG.get() as u8);
  org_role_key.extend_from_slice(&2_u64.to_be_bytes());
  for key in [org_key, org_role_key] {
    assert!(project(key.clone(), Vec::new()).is_none(), "{key:?}");
  }
  Ok(())
}

/// KV store that parks one `obj_key` read until the test resumes it.
struct RaceClient {
  inner: ScopedMemKvStore,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
  probe: Vec<u8>,
}

impl Clone for RaceClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      entered: Rc::clone(&self.entered),
      resume: Rc::clone(&self.resume),
      probe: self.probe.clone(),
    }
  }
}

struct RaceTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
  probe: Vec<u8>,
}

impl KvTxn for RaceTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key == self.probe.as_slice() {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if key_li.contains(&self.probe.as_slice()) {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for RaceClient {
  type Txn = RaceTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if key == self.probe.as_slice() {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if key == self.probe.as_slice() {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if key_li.contains(&self.probe.as_slice()) {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(RaceTxn {
      inner,
      entered: Rc::clone(&self.entered),
      resume: Rc::clone(&self.resume),
      probe: self.probe.clone(),
    })
  }
}

fn database() -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id: DatabaseId::new(2),
    owner_role_id: RoleId::new(1),
    name: "app".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

#[test]
fn invalidation_during_a_cold_load_returns_the_snapshot_without_caching() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let key = TableKey::new(
      OrgId::new(1),
      DatabaseId::new(2),
      SchemaId::new(1),
      TableId::new(3),
    );
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let client = RaceClient {
      inner: cluster.scoped_by_name("anydb")?,
      entered: Rc::clone(&entered),
      resume: Rc::clone(&resume),
      probe: anydb_catalog::obj_key(1, 2, 1, 3),
    };
    let catalog = Rc::new(Catalog::new(client)?);
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(OrgId::new(1), &database(), None, budget)
      .await?;
    catalog
      .register_schema(
        &MetaObject {
          org_id: OrgId::new(1),
          db_id: DatabaseId::new(2),
          schema_id: SchemaId::new(1),
          object_id: 1,
          name: "public".into(),
          pg_oid: 0,
          version: 1,
          payload: Vec::new(),
        },
        budget,
      )
      .await?;
    let meta = table(1, 2, 3);
    catalog.register_table(&meta, 1, budget).await?;
    // The registration warmed the cache; the race must start from a cold load.
    catalog.cache().clear();

    let load_catalog = Rc::clone(&catalog);
    let task = hio::spawn_local(async move {
      load_catalog
        .get_table_rc(
          OrgId::new(1),
          DatabaseId::new(2),
          SchemaId::new(1),
          TableId::new(3),
          budget,
        )
        .await
    });
    entered.notified().await;
    catalog
      .cache()
      .apply_invalidation(CatalogInvalidation::from_table(key, 99));
    resume.notify_one();

    let loaded = task.await.expect("join")?;
    assert_eq!(loaded.as_deref(), Some(&meta));
    assert!(catalog.cache().get(key).is_none());
    Ok(())
  })
}

#[test]
fn org_invalidation_clears_only_that_org() -> TestResult {
  let cache = CatalogCache::new(8)?;
  cache.put(table(1, 2, 3));
  cache.put(table(4, 5, 6));
  cache.apply_invalidation(CatalogInvalidation::org(1));
  assert!(
    cache
      .get(TableKey::new(
        OrgId::new(1),
        DatabaseId::new(2),
        SchemaId::new(1),
        TableId::new(3),
      ))
      .is_none()
  );
  assert_eq!(
    cache
      .get(TableKey::new(
        OrgId::new(4),
        DatabaseId::new(5),
        SchemaId::new(1),
        TableId::new(6),
      ))
      .map(|meta| meta.table_id),
    Some(TableId::new(6))
  );
  assert_eq!(cache.len(), 1);
  Ok(())
}

#[test]
fn single_table_invalidation_keeps_sibling_name_hints() -> TestResult {
  let cache = CatalogCache::new(8)?;
  cache.name_remember(1, 2, 1, "changed", TableId::new(3));
  cache.name_remember(1, 2, 1, "sibling", TableId::new(4));
  cache.name_remember_absent(1, 2, 1, "missing");
  cache.name_remember(9, 8, 7, "other", TableId::new(6));

  cache.apply_invalidation(CatalogInvalidation::Table {
    org_id: 1,
    db_id: 2,
    schema_id: 1,
    table_id: 3,
    new_epoch: 5,
  });

  assert_eq!(cache.name_lookup(1, 2, 1, "changed"), None);
  assert_eq!(
    cache.name_lookup(1, 2, 1, "sibling"),
    Some(Some(TableId::new(4)))
  );
  // A renamed table may claim a previously absent name, so negatives are dropped.
  assert_eq!(cache.name_lookup(1, 2, 1, "missing"), None);
  assert_eq!(
    cache.name_lookup(9, 8, 7, "other"),
    Some(Some(TableId::new(6)))
  );
  Ok(())
}

#[test]
fn remove_db_fences_only_that_database() -> TestResult {
  let cache = CatalogCache::new(8)?;
  cache.name_remember(1, 2, 1, "gone", TableId::new(3));
  cache.name_remember(1, 5, 1, "kept", TableId::new(6));
  let gone = TableKey::new(
    OrgId::new(1),
    DatabaseId::new(2),
    SchemaId::new(1),
    TableId::new(3),
  );
  let kept = TableKey::new(
    OrgId::new(1),
    DatabaseId::new(5),
    SchemaId::new(1),
    TableId::new(6),
  );
  let gone_observed = cache.observed_epoch(gone);
  let kept_observed = cache.observed_epoch(kept);

  cache.remove_db(1, 2);

  assert!(!cache.put_with_ext_if_fresh(table(1, 2, 3), Default::default(), gone_observed));
  assert!(cache.put_with_ext_if_fresh(table(1, 5, 6), Default::default(), kept_observed));
  assert_eq!(cache.name_lookup(1, 2, 1, "gone"), None);
  assert_eq!(
    cache.name_lookup(1, 5, 1, "kept"),
    Some(Some(TableId::new(6)))
  );
  Ok(())
}

#[test]
fn remove_org_fences_only_that_org() -> TestResult {
  let cache = CatalogCache::new(8)?;
  cache.name_remember(1, 2, 1, "gone", TableId::new(3));
  cache.name_remember(4, 5, 1, "kept", TableId::new(6));
  let kept = TableKey::new(
    OrgId::new(4),
    DatabaseId::new(5),
    SchemaId::new(1),
    TableId::new(6),
  );
  let kept_observed = cache.observed_epoch(kept);

  cache.remove_org(1);

  assert!(cache.put_with_ext_if_fresh(table(4, 5, 6), Default::default(), kept_observed));
  assert_eq!(cache.name_lookup(1, 2, 1, "gone"), None);
  assert_eq!(
    cache.name_lookup(4, 5, 1, "kept"),
    Some(Some(TableId::new(6)))
  );
  Ok(())
}

#[test]
fn rv6_03_indexed_invalidation_and_tenant_isolated_fences_at_scale() -> TestResult {
  let cache = CatalogCache::new(65_536)?;
  // Seed 65,536 descriptors + name hints across 10,000 orgs.
  for i in 0_u64..65_536 {
    let org = (i % 10_000) + 1;
    let db = 1 + (i / 10_000);
    let tid = i + 1;
    let meta = table(org, db, tid);
    let _ = cache.put(meta);
    cache.name_remember(org, db, 1, &format!("t_{i}"), TableId::new(tid));
  }
  assert_eq!(cache.len(), 65_536);

  // Healthy org #1 captures an in-flight cold-load epoch before noisy tenant churn.
  let healthy_key = TableKey::new(
    OrgId::new(1),
    DatabaseId::new(1),
    SchemaId::new(1),
    TableId::new(1_000_001),
  );
  let healthy_observed = cache.observed_epoch(healthy_key);

  // Noisy org #999,999 executes 20,000 table/schema/table_id invalidations; healthy org's
  // observed_epoch and name hints must remain untouched.
  for n in 0_u64..20_000 {
    let _ = cache.remove_table_id(OrgId::new(999_999), DatabaseId::new(1), TableId::new(n + 1));
    let _ = cache.remove_schema(999_999, 1, n + 100);
    cache.apply_invalidation(CatalogInvalidation::Table {
      org_id: 999_999,
      db_id: 1,
      schema_id: 1,
      table_id: n + 50_000,
      new_epoch: n + 1,
    });
  }
  assert!(
    cache.put_with_ext_if_fresh(table(1, 1, 1_000_001), Default::default(), healthy_observed),
    "noisy tenant DDL burst must not pollute sibling tenant put_if_fresh fence"
  );

  // 1,000 targeted org invalidations drop only those orgs' entries in O(k) while preserving siblings.
  let mut evicted_total = 0_usize;
  for org in 5_001_u64..=6_000 {
    evicted_total += cache.remove_org(org);
  }
  assert_eq!(evicted_total, 6_536);
  assert_eq!(cache.name_lookup(5_500, 1, 1, "t_5499"), None);
  assert_eq!(
    cache.name_lookup(1, 1, 1, "t_0"),
    Some(Some(TableId::new(1)))
  );
  Ok(())
}

#[test]
fn rv6_03_name_hint_lru_evicts_cold_entries_without_clearing_hot_tenants() -> TestResult {
  let cache = CatalogCache::new(64)?; // name_cap = 256
  cache.name_remember(1, 1, 1, "hot_healthy_table", TableId::new(42));
  for i in 0_u64..512 {
    cache.name_remember(999, 1, 1, &format!("noisy_{i}"), TableId::new(i + 1));
    // Hot tenant continues looking up its table, keeping it above cold LRU churn.
    assert_eq!(
      cache.name_lookup(1, 1, 1, "hot_healthy_table"),
      Some(Some(TableId::new(42)))
    );
  }
  Ok(())
}
