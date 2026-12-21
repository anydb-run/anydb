//! Cache invalidation watermarks and explicit LRU eviction.

use std::{error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, BoundedLru, ColId, DatabaseId, EngineKind, OrgId, RoleId, SchemaId, SqlType,
  TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  CachedTable, Catalog, CatalogCache, CatalogInvalidation, ColumnMeta, DatabaseMeta,
  FIRST_USER_OID, MetaObject, MetaStream, ReplicaIdentity, TableExtList, TableKey, TableMeta,
};
use anydb_kv::{
  CdcEvent, CdcOp, CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity,
  KvResult, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::{MockRuntime, sync::Notify};

type TestResult = Result<(), Box<dyn error::Error>>;

fn table(org: u64, db: u64, table_id: u64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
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
    start_ts: 1,
    commit_ts: 2,
    op: CdcOp::Insert,
    key: anydb_catalog::db_key(1, 2),
    value: Vec::new(),
    old_value: None,
    txn_source: 0,
  };
  let project = |key: Vec<u8>, value: Vec<u8>| {
    MetaStream::invalidation(&CdcEvent {
      key,
      value,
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
  for key in [
    anydb_org::org_key(OrgId::new(1)),
    anydb_org::org_role_key(OrgId::new(1), EngineKind::Pg, RoleId::new(2)),
  ] {
    assert!(project(key.clone(), Vec::new()).is_none(), "{key:?}");
  }
  Ok(())
}

/// KV client that parks one `obj_key` read until the test resumes it.
struct RaceClient {
  inner: MockTiKvClient,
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

impl KvIdentity for RaceClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for RaceClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if req
      .key_li
      .iter()
      .any(|key| key.as_slice() == self.probe.as_slice())
    {
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for RaceClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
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
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = TableKey::new(
      OrgId::new(1),
      DatabaseId::new(2),
      SchemaId::new(1),
      TableId::new(3),
    );
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let client = RaceClient {
      inner: MockTiKvClient::new(cluster, codec),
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
  assert!(
    cache
      .get(TableKey::new(
        OrgId::new(4),
        DatabaseId::new(5),
        SchemaId::new(1),
        TableId::new(6),
      ))
      .is_some()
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
