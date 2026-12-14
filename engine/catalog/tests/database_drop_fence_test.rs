//! Database deletion must never erase a same-name database recreated while the
//! tail of the previous deletion is still sweeping child rows.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{
  AdaptiveWindow, ColId, DatabaseId, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, Error, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, MetaObject,
  ReplicaIdentity, TableExtList, TableMeta, db_key, schema_key,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutOp, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// One same-name generation registered while the tail of the previous deletion
/// is still sweeping.
struct RecreatePlan {
  catalog: Catalog<MockTiKvClient>,
  tenant_id: TenantId,
  meta: DatabaseMeta,
  schema: MetaObject,
  table: TableMeta,
}

/// Mock client that injects the storage-visible effects of the races the
/// deletion path must survive.
///
/// A pre-clean round commits a `WriteType::Lock` record on the descriptor row,
/// so a delete transaction that snapshots before that commit fails with
/// `WriteConflict` exactly like real TiKV. The optional recreation models a
/// same-name database committed inside the first tail-sweep scan.
struct FaultClient {
  inner: MockTiKvClient,
  probe: Vec<u8>,
  stale_armed: Rc<Cell<bool>>,
  lock_commit_ts: Rc<Cell<u64>>,
  lock_start_ts: Rc<Cell<u64>>,
  delete_start_ts: Rc<Cell<u64>>,
  tail_armed: Rc<Cell<bool>>,
  recreate: Rc<RefCell<Option<RecreatePlan>>>,
  tail_pair_li: Rc<RefCell<Option<PairLi>>>,
  /// Rejects every prewrite once armed, modelling a peer that always wins.
  conflict_armed: Rc<Cell<bool>>,
  conflict_cnt: Rc<Cell<u32>>,
}

impl Clone for FaultClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      probe: self.probe.clone(),
      stale_armed: Rc::clone(&self.stale_armed),
      lock_commit_ts: Rc::clone(&self.lock_commit_ts),
      lock_start_ts: Rc::clone(&self.lock_start_ts),
      delete_start_ts: Rc::clone(&self.delete_start_ts),
      tail_armed: Rc::clone(&self.tail_armed),
      recreate: Rc::clone(&self.recreate),
      tail_pair_li: Rc::clone(&self.tail_pair_li),
      conflict_armed: Rc::clone(&self.conflict_armed),
      conflict_cnt: Rc::clone(&self.conflict_cnt),
    }
  }
}

impl FaultClient {
  fn new(inner: MockTiKvClient, probe: Vec<u8>) -> Self {
    Self {
      inner,
      probe,
      stale_armed: Rc::new(Cell::new(false)),
      lock_commit_ts: Rc::new(Cell::new(0)),
      lock_start_ts: Rc::new(Cell::new(0)),
      delete_start_ts: Rc::new(Cell::new(0)),
      tail_armed: Rc::new(Cell::new(false)),
      recreate: Rc::new(RefCell::new(None)),
      tail_pair_li: Rc::new(RefCell::new(None)),
      conflict_armed: Rc::new(Cell::new(false)),
      conflict_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvIdentity for FaultClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for FaultClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let hit = self.stale_armed.replace(false)
      && req
        .key_li
        .iter()
        .any(|key| key.as_slice() == self.probe.as_slice());
    if hit {
      return Ok(req.key_li.iter().map(|_| None).collect());
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if self.tail_armed.replace(false) {
      let plan = self.recreate.borrow_mut().take();
      if let Some(plan) = plan {
        let budget = TimeoutBudget::empty();
        plan
          .catalog
          .register_database(plan.tenant_id, &plan.meta, None, budget)
          .await
          .map_err(|_| KvError::RegionError("tail recreation failed"))?;
        plan
          .catalog
          .put_schema(&plan.schema, budget)
          .await
          .map_err(|_| KvError::RegionError("tail recreation failed"))?;
        plan
          .catalog
          .register_table_with_ext(&plan.table, 1, &TableExtList::default(), budget)
          .await
          .map_err(|_| KvError::RegionError("tail recreation failed"))?;
      }
      let pair_li = self.tail_pair_li.borrow_mut().take();
      if let Some(pair_li) = pair_li {
        return Ok(pair_li);
      }
    }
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

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for FaultClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.conflict_armed.get() {
      self
        .conflict_cnt
        .set(self.conflict_cnt.get().saturating_add(1));
      return Err(KvError::Conflict);
    }
    let mut has_lock = false;
    let mut has_delete = false;
    for entry in req.mutation_li.iter() {
      if entry.key.as_slice() != self.probe.as_slice() {
        continue;
      }
      match entry.op {
        MutOp::Lock => has_lock = true,
        MutOp::Delete => has_delete = true,
        MutOp::Put | MutOp::SharedLock => {}
      }
    }
    if has_delete {
      // The pre-clean round committed a lock record on the descriptor row at a
      // newer timestamp than this transaction's snapshot, so TiKV rejects the
      // delete with a write conflict.
      let lock_commit_ts = self.lock_commit_ts.get();
      if lock_commit_ts != 0 && req.start_ts < lock_commit_ts {
        return Err(KvError::Conflict);
      }
      self.delete_start_ts.set(req.start_ts);
    }
    if has_lock {
      self.lock_start_ts.set(req.start_ts);
    }
    let resp = self.inner.prewrite(req).await?;
    // A one-phase prewrite commits without a separate `Commit` RPC, so the
    // committed timestamp is reported on the prewrite response.
    if resp.one_pc_commit_ts != 0 {
      if has_lock {
        self.lock_commit_ts.set(resp.one_pc_commit_ts);
      }
      if has_delete {
        self.tail_armed.set(true);
      }
    }
    Ok(resp)
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    if req.start_ts == self.lock_start_ts.get() {
      self.lock_commit_ts.set(req.commit_ts);
    }
    if self.delete_start_ts.get() != 0 && req.start_ts == self.delete_start_ts.get() {
      self.tail_armed.set(true);
    }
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

fn database_meta(db_id: DatabaseId) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id,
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
  }
}

fn public_schema(tenant_id: TenantId, db_id: DatabaseId) -> MetaObject {
  MetaObject {
    tenant_id,
    db_id,
    schema_id: SchemaId::new(1),
    object_id: 1,
    name: "public".into(),
    pg_oid: 0,
    version: 1,
    payload: Vec::new(),
  }
}

fn table_meta(tenant_id: TenantId, db_id: DatabaseId, table_id: u64, name: &str) -> TableMeta {
  TableMeta {
    tenant_id,
    db_id,
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: name.into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: FIRST_USER_PHYS_TABLE_ID,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: Some(ColId::new(1)),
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
fn non_empty_drop_snapshots_after_its_own_preclean_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let client = FaultClient::new(inner, db_key(tenant_id.get(), db_id.get()));
    let lock_commit_ts = Rc::clone(&client.lock_commit_ts);
    let delete_start_ts = Rc::clone(&client.delete_start_ts);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(tenant_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(tenant_id, db_id), budget)
      .await?;
    catalog
      .register_table_with_ext(&table_meta(tenant_id, db_id, 4, "t"), 1, &TableExtList::default(), budget)
      .await?;

    // The descriptor row is present, so the pre-clean sweep commits lock
    // records on it before the descriptor transaction runs.
    catalog.delete_database_ts(tenant_id, db_id, budget).await?;

    let lock_ts = lock_commit_ts.get();
    let delete_ts = delete_start_ts.get();
    assert!(lock_ts > 0, "the non-empty sweep must have committed a lock");
    assert!(
      delete_ts > lock_ts,
      "the descriptor delete must snapshot after the pre-clean lock commit ({delete_ts} <= {lock_ts})"
    );
    assert!(
      catalog
        .get_database(tenant_id, db_id, budget)
        .await?
        .is_none(),
      "the descriptor must be gone after the drop"
    );
    assert!(catalog
      .list_schema_li(tenant_id, db_id, budget)
      .await?
      .is_empty());
    assert!(catalog
      .list_table_with_ext_li(tenant_id, db_id, budget)
      .await?
      .is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tail_sweep_stops_when_the_database_reappears() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let client = FaultClient::new(inner, db_key(tenant_id.get(), db_id.get()));
    let armed = Rc::clone(&client.stale_armed);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(tenant_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(tenant_id, db_id), budget)
      .await?;
    catalog
      .register_table_with_ext(
        &table_meta(tenant_id, db_id, 4, "t"),
        1,
        &TableExtList::default(),
        budget,
      )
      .await?;

    // The delete observes the row as absent while the recreated generation is
    // already committed, exactly like a read taken before the recreate commit.
    armed.set(true);
    let drop_ts = catalog.delete_database_ts(tenant_id, db_id, budget).await?;
    assert!(
      !armed.get(),
      "the delete must have performed the stale read"
    );
    assert!(drop_ts.get() > 0);

    assert!(
      catalog
        .get_database(tenant_id, db_id, budget)
        .await?
        .is_some(),
      "recreated database row must survive the tail of the previous delete"
    );
    assert_eq!(
      catalog
        .list_schema_li(tenant_id, db_id, budget)
        .await?
        .len(),
      1,
      "recreated public schema must not be swept"
    );
    assert_eq!(
      catalog
        .list_table_with_ext_li(tenant_id, db_id, budget)
        .await?
        .len(),
      1,
      "recreated table must not be swept"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tail_sweep_conflicts_with_a_concurrent_registration() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let client = FaultClient::new(inner.clone(), db_key(tenant_id.get(), db_id.get()));
    let recreate = Rc::clone(&client.recreate);
    let tail_pair_li = Rc::clone(&client.tail_pair_li);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(tenant_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(tenant_id, db_id), budget)
      .await?;
    catalog
      .register_table_with_ext(
        &table_meta(tenant_id, db_id, 4, "t"),
        1,
        &TableExtList::default(),
        budget,
      )
      .await?;

    // The tail sweep scans a descriptor key left over from the old generation
    // while a same-name database commits; the fence conflict must stop the
    // sweep before the shared schema key is removed.
    *recreate.borrow_mut() = Some(RecreatePlan {
      catalog: Catalog::new(inner)?,
      tenant_id,
      meta: database_meta(db_id),
      schema: public_schema(tenant_id, db_id),
      table: table_meta(tenant_id, db_id, 4, "t"),
    });
    *tail_pair_li.borrow_mut() = Some(vec![(
      schema_key(tenant_id.get(), db_id.get(), SchemaId::new(1).get()),
      Vec::new(),
    )]);

    let drop_ts = catalog.delete_database_ts(tenant_id, db_id, budget).await?;
    assert!(drop_ts.get() > 0);
    assert!(
      recreate.borrow().is_none(),
      "the tail sweep must have observed the concurrent registration"
    );
    assert!(
      catalog
        .get_database(tenant_id, db_id, budget)
        .await?
        .is_some(),
      "the concurrently registered database row must survive"
    );
    assert_eq!(
      catalog
        .list_schema_li(tenant_id, db_id, budget)
        .await?
        .len(),
      1,
      "the concurrently registered public schema must survive the tail sweep"
    );
    assert_eq!(
      catalog
        .list_table_with_ext_li(tenant_id, db_id, budget)
        .await?
        .len(),
      1,
      "the concurrently registered table must survive the tail sweep"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn chunked_delete_cas_retries_are_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let client = FaultClient::new(inner, db_key(tenant_id.get(), db_id.get()));
    let armed = Rc::clone(&client.conflict_armed);
    let conflict_cnt = Rc::clone(&client.conflict_cnt);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(tenant_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(tenant_id, db_id), budget)
      .await?;

    // Every sweep round loses the CAS, so the sweep must give up after its
    // retry budget instead of spinning forever.
    armed.set(true);
    let err = catalog
      .delete_database_ts(tenant_id, db_id, budget)
      .await
      .expect_err("a permanently losing CAS must surface an error");
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
    let attempts = conflict_cnt.get();
    assert!(
      attempts > 1,
      "the sweep must retry a lost CAS at least once"
    );
    assert!(
      attempts <= 17,
      "the sweep retried {attempts} times, past its bounded budget"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
