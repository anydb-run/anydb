//! Unique database-name key, concurrency, point-lookup bound, rename, drop and rollback.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  Catalog, DatabaseMeta, Error, FIRST_USER_OID, RenameDatabaseReq, db_key, db_name_key,
  db_norm_key, db_org_prefix, parse_db_key, parse_db_name_key,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Counting/fault-injecting wrapper over `MockTiKvClient`.
#[derive(Clone)]
struct ProbeClient {
  inner: MockTiKvClient,
  get_cnt: Rc<Cell<u32>>,
  scan_cnt: Rc<Cell<u32>>,
  fail_next_prewrite: Rc<Cell<bool>>,
}

impl ProbeClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      get_cnt: Rc::new(Cell::new(0)),
      scan_cnt: Rc::new(Cell::new(0)),
      fail_next_prewrite: Rc::new(Cell::new(false)),
    }
  }

  fn reset_cnt(&self) {
    self.get_cnt.set(0);
    self.scan_cnt.set(0);
  }
}

impl KvIdentity for ProbeClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for ProbeClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get().saturating_add(1));
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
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

  fn window(&self, store_id: u64) -> Rc<anydb_base::AdaptiveWindow> {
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

impl KvTxnRpc for ProbeClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.fail_next_prewrite.replace(false) {
      return Err(KvError::RegionError("injected prewrite failure"));
    }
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

fn db_meta(db_id: u64, name: &str) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID + db_id as u32,
    db_id: DatabaseId::new(db_id),
    owner_role_id: RoleId::new(1),
    name: name.into(),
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
fn db_name_key_encodes_full_normalized_bytes_without_hash_truncation() {
  let long_prefix = "a".repeat(80);
  let name_a = format!("{long_prefix}_alpha");
  let name_b = format!("{long_prefix}_beta");
  let key_a = db_name_key(7, &name_a);
  let key_b = db_name_key(7, &name_b);
  assert_ne!(key_a, key_b);
  assert_eq!(parse_db_name_key(&key_a), Some((7, name_a.as_str())));
  assert_eq!(parse_db_name_key(&key_b), Some((7, name_b.as_str())));
  assert!(parse_db_key(&key_a).is_none());
  assert!(!key_a.starts_with(&db_org_prefix(7)));
  assert_ne!(db_name_key(7, "app"), db_name_key(8, "app"));
}

#[test]
fn concurrent_register_same_name_allows_only_one_winner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let cat_a = Catalog::new(MockTiKvClient::new(cluster.clone(), codec.clone()))?;
    let cat_b = Catalog::new(MockTiKvClient::new(cluster, codec))?;
    let org = OrgId::new(11);
    let budget = TimeoutBudget::empty();

    let meta_a = db_meta(101, "orders");
    let meta_b = db_meta(202, "orders");
    let (res_a, res_b) = hio::join(
      cat_a.register_database_named_ts(org, &meta_a, "orders", None, budget),
      cat_b.register_database_named_ts(org, &meta_b, "orders", None, budget),
    )
    .await;

    let ok_cnt = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(ok_cnt, 1, "exactly one concurrent creator must win");
    let err = res_a
      .err()
      .or_else(|| res_b.err())
      .ok_or("expected loser")?;
    assert!(matches!(err, Error::DatabaseExists { .. }));

    // A second org can still create the exact same name concurrently.
    let other_org = OrgId::new(12);
    cat_b
      .register_database_named_ts(other_org, &meta_b, "orders", None, budget)
      .await?;
    assert_eq!(cat_a.list_database_li(org, budget).await?.len(), 1);
    assert_eq!(cat_a.list_database_li(other_org, budget).await?.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn get_database_by_name_uses_at_most_two_point_lookups() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let probe = ProbeClient::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ));
    let catalog = Catalog::new(probe.clone())?;
    let org = OrgId::new(5);
    let budget = TimeoutBudget::empty();

    catalog
      .register_database_named_ts(org, &db_meta(42, "MixedApp"), "mixedapp", None, budget)
      .await?;

    probe.reset_cnt();
    let (missing, _) = catalog
      .get_database_by_name_with_ts(org, "ghost", budget)
      .await?;
    assert!(missing.is_none());
    assert_eq!(probe.scan_cnt.get(), 0);
    assert_eq!(probe.get_cnt.get(), 1);

    probe.reset_cnt();
    let (found, _) = catalog
      .get_database_by_name_with_ts(org, "mixedapp", budget)
      .await?;
    assert_eq!(found.map(|m| m.db_id), Some(DatabaseId::new(42)));
    assert_eq!(probe.scan_cnt.get(), 0);
    assert_eq!(probe.get_cnt.get(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rename_drop_recreate_and_commit_rollback_keep_name_key_consistent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let probe = ProbeClient::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ));
    let catalog = Catalog::new(probe.clone())?;
    let org = OrgId::new(9);
    let budget = TimeoutBudget::empty();

    catalog
      .register_database_named_ts(org, &db_meta(10, "DbOne"), "dbone", None, budget)
      .await?;
    catalog
      .register_database_named_ts(org, &db_meta(20, "DbTwo"), "dbtwo", None, budget)
      .await?;

    // Renaming onto an existing normalized name must fail without mutating either row.
    let conflict = catalog
      .rename_database(
        RenameDatabaseReq {
          org_id: org,
          db_id: DatabaseId::new(10),
          new_name: "DBTWO",
          new_normalized_name: "dbtwo",
          org_policy: None,
        },
        budget,
      )
      .await
      .expect_err("rename collision must fail");
    assert!(matches!(conflict, Error::DatabaseExists { .. }));
    assert!(
      catalog
        .get_database_by_name(org, "dbone", budget)
        .await?
        .is_some()
    );

    // Renaming to a free name moves the unique key and releases the old one.
    let renamed = catalog
      .rename_database(
        RenameDatabaseReq {
          org_id: org,
          db_id: DatabaseId::new(10),
          new_name: "DbThree",
          new_normalized_name: "dbthree",
          org_policy: None,
        },
        budget,
      )
      .await?;
    assert_eq!(renamed.name.as_str(), "DbThree");
    assert!(
      catalog
        .get_database_by_name(org, "dbone", budget)
        .await?
        .is_none()
    );
    assert_eq!(
      catalog
        .get_database_by_name(org, "dbthree", budget)
        .await?
        .map(|m| m.db_id),
      Some(DatabaseId::new(10))
    );

    // The released old name can be claimed immediately by a new database.
    catalog
      .register_database_named_ts(org, &db_meta(30, "DbOne"), "dbone", None, budget)
      .await?;

    // Deleting a database removes `db_key`, `db_name_key` and `db_norm_key` atomically.
    catalog
      .delete_database_ts(org, DatabaseId::new(10), budget)
      .await?;
    assert!(
      catalog
        .get_raw(&db_key(org.get(), 10), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&db_name_key(org.get(), "dbthree"), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&db_norm_key(org.get(), 10), budget)
        .await?
        .is_none()
    );

    // A failed commit leaves neither descriptor nor unique name key behind.
    probe.fail_next_prewrite.set(true);
    let aborted = catalog
      .register_database_named_ts(org, &db_meta(40, "DbThree"), "dbthree", None, budget)
      .await;
    assert!(aborted.is_err());
    assert!(
      catalog
        .get_raw(&db_key(org.get(), 40), budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .get_raw(&db_name_key(org.get(), "dbthree"), budget)
        .await?
        .is_none()
    );

    // Retrying after rollback succeeds.
    catalog
      .register_database_named_ts(org, &db_meta(41, "DbThree"), "dbthree", None, budget)
      .await?;
    assert_eq!(
      catalog
        .get_database_by_name(org, "dbthree", budget)
        .await?
        .map(|m| m.db_id),
      Some(DatabaseId::new(41))
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
