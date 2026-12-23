//! Database deletion must never erase a same-name database recreated while the
//! tail of the previous deletion is still sweeping child rows.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy, TimeoutBudget,
  TimeoutCeiling, Tso,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, Error, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, MetaObject,
  ReplicaIdentity, TableExtList, TableMeta, db_key, schema_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// One same-name generation registered while the tail of the previous deletion
/// is still sweeping.
struct RecreatePlan {
  catalog: Catalog<ScopedMemKvStore>,
  org_id: OrgId,
  meta: DatabaseMeta,
  schema: MetaObject,
  table: TableMeta,
}

/// Mock store that injects the storage-visible effects of the races the
/// deletion path must survive.
struct FaultClient {
  inner: ScopedMemKvStore,
  probe: Vec<u8>,
  stale_armed: Rc<Cell<bool>>,
  lock_commit_ts: Rc<Cell<u64>>,
  delete_start_ts: Rc<Cell<u64>>,
  tail_armed: Rc<Cell<bool>>,
  recreate: Rc<RefCell<Option<RecreatePlan>>>,
  tail_pair_li: Rc<RefCell<Option<PairLi>>>,
  /// Rejects every commit once armed, modelling a peer that always wins.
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
  fn new(inner: ScopedMemKvStore, probe: Vec<u8>) -> Self {
    Self {
      inner,
      probe,
      stale_armed: Rc::new(Cell::new(false)),
      lock_commit_ts: Rc::new(Cell::new(0)),
      delete_start_ts: Rc::new(Cell::new(0)),
      tail_armed: Rc::new(Cell::new(false)),
      recreate: Rc::new(RefCell::new(None)),
      tail_pair_li: Rc::new(RefCell::new(None)),
      conflict_armed: Rc::new(Cell::new(false)),
      conflict_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn to_tso_u64(ts: HlcTs) -> u64 {
    Tso::compose(ts.physical_ms, u64::from(ts.logical))
      .map(Tso::get)
      .unwrap_or(0)
  }
}

struct FaultTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  client: FaultClient,
  has_lock: bool,
  has_delete: bool,
}

impl KvTxn for FaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key == self.client.probe.as_slice() && self.client.stale_armed.replace(false) {
      return Ok(None);
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if key_li.contains(&self.client.probe.as_slice()) && self.client.stale_armed.replace(false) {
      return Ok(key_li.iter().map(|_| None).collect());
    }
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if self.client.tail_armed.replace(false) {
      let plan = self.client.recreate.borrow_mut().take();
      if let Some(plan) = plan {
        let budget = TimeoutBudget::empty();
        plan
          .catalog
          .register_database(plan.org_id, &plan.meta, None, budget)
          .await
          .map_err(|_| KvErr::Unavailable("tail recreation failed".into()))?;
        plan
          .catalog
          .put_schema(&plan.schema, budget)
          .await
          .map_err(|_| KvErr::Unavailable("tail recreation failed".into()))?;
        plan
          .catalog
          .register_table_with_ext(&plan.table, 1, &TableExtList::default(), budget)
          .await
          .map_err(|_| KvErr::Unavailable("tail recreation failed".into()))?;
      }
      let pair_li = self.client.tail_pair_li.borrow_mut().take();
      if let Some(pair_li) = pair_li {
        return Ok(
          pair_li
            .into_iter()
            .map(|(key, val)| KvPair { key, val })
            .collect(),
        );
      }
    }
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
    if key.as_slice() == self.client.probe.as_slice() {
      self.has_delete = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.as_slice() == self.client.probe.as_slice() {
      self.has_delete = true;
    }
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    if key_li.contains(&self.client.probe.as_slice()) {
      self.has_lock = true;
    }
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    if self.client.conflict_armed.get() {
      self
        .client
        .conflict_cnt
        .set(self.client.conflict_cnt.get().saturating_add(1));
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    let start_ts = FaultClient::to_tso_u64(self.inner.start_ts());
    if self.has_delete {
      let lock_commit_ts = self.client.lock_commit_ts.get();
      if lock_commit_ts != 0 && start_ts < lock_commit_ts {
        let _ = self.inner.rollback().await;
        return Err(KvErr::Conflict);
      }
      self.client.delete_start_ts.set(start_ts);
    }
    let res = self.inner.commit(deadline).await?;
    let commit_ts = FaultClient::to_tso_u64(res.commit_ts);
    if self.has_lock && !self.has_delete {
      self.client.lock_commit_ts.set(commit_ts);
    }
    if self.has_delete {
      self.client.tail_armed.set(true);
    }
    Ok(res)
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.client.conflict_armed.get() {
      self
        .client
        .conflict_cnt
        .set(self.client.conflict_cnt.get().saturating_add(1));
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    let start_ts = FaultClient::to_tso_u64(self.inner.start_ts());
    if self.has_delete {
      let lock_commit_ts = self.client.lock_commit_ts.get();
      if lock_commit_ts != 0 && start_ts < lock_commit_ts {
        let _ = self.inner.rollback().await;
        return Err(KvErr::Conflict);
      }
      self.client.delete_start_ts.set(start_ts);
    }
    let res = self.inner.commit_fenced(fence_li, deadline).await?;
    let commit_ts = FaultClient::to_tso_u64(res.commit_ts);
    if self.has_lock && !self.has_delete {
      self.client.lock_commit_ts.set(commit_ts);
    }
    if self.has_delete {
      self.client.tail_armed.set(true);
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultClient {
  type Txn = FaultTxn;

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
    if key == self.probe.as_slice() && self.stale_armed.replace(false) {
      return Ok(None);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if key == self.probe.as_slice() && self.stale_armed.replace(false) {
      return Ok(None);
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if key_li.contains(&self.probe.as_slice()) && self.stale_armed.replace(false) {
      return Ok(key_li.iter().map(|_| None).collect());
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
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(FaultTxn {
      inner,
      client: self.clone(),
      has_lock: false,
      has_delete: false,
    })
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
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

fn public_schema(org_id: OrgId, db_id: DatabaseId) -> MetaObject {
  MetaObject {
    org_id,
    db_id,
    schema_id: SchemaId::new(1),
    object_id: 1,
    name: "public".into(),
    pg_oid: 0,
    version: 1,
    payload: Vec::new(),
  }
}

fn table_meta(org_id: OrgId, db_id: DatabaseId, table_id: u64, name: &str) -> TableMeta {
  TableMeta {
    org_id,
    db_id,
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: name.into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: FIRST_USER_PHYS_TABLE_ID,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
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
    let cluster = MockKvCluster::new();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = cluster.scoped_by_name("anydb")?;
    let client = FaultClient::new(inner, db_key(org_id.get(), db_id.get()));
    let lock_commit_ts = Rc::clone(&client.lock_commit_ts);
    let delete_start_ts = Rc::clone(&client.delete_start_ts);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(org_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(org_id, db_id), budget)
      .await?;
    catalog
      .register_table_with_ext(&table_meta(org_id, db_id, 4, "t"), 1, &TableExtList::default(), budget)
      .await?;

    // The descriptor row is present, so the pre-clean sweep commits lock
    // records on it before the descriptor transaction runs.
    catalog.delete_database_ts(org_id, db_id, budget).await?;

    let lock_ts = lock_commit_ts.get();
    let delete_ts = delete_start_ts.get();
    assert!(lock_ts > 0, "the non-empty sweep must have committed a lock");
    assert!(
      delete_ts > lock_ts,
      "the descriptor delete must snapshot after the pre-clean lock commit ({delete_ts} <= {lock_ts})"
    );
    assert!(
      catalog
        .get_database(org_id, db_id, budget)
        .await?
        .is_none(),
      "the descriptor must be gone after the drop"
    );
    assert!(catalog
      .list_schema_li(org_id, db_id, budget)
      .await?
      .is_empty());
    assert!(catalog
      .list_table_with_ext_li(org_id, db_id, budget)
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
    let cluster = MockKvCluster::new();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = cluster.scoped_by_name("anydb")?;
    let client = FaultClient::new(inner, db_key(org_id.get(), db_id.get()));
    let armed = Rc::clone(&client.stale_armed);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(org_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(org_id, db_id), budget)
      .await?;
    catalog
      .register_table_with_ext(
        &table_meta(org_id, db_id, 4, "t"),
        1,
        &TableExtList::default(),
        budget,
      )
      .await?;

    // The delete observes the row as absent while the recreated generation is
    // already committed, exactly like a read taken before the recreate commit.
    armed.set(true);
    let drop_ts = catalog.delete_database_ts(org_id, db_id, budget).await?;
    assert!(
      !armed.get(),
      "the delete must have performed the stale read"
    );
    assert!(drop_ts.get() > 0);

    assert!(
      catalog.get_database(org_id, db_id, budget).await?.is_some(),
      "recreated database row must survive the tail of the previous delete"
    );
    assert_eq!(
      catalog.list_schema_li(org_id, db_id, budget).await?.len(),
      1,
      "recreated public schema must not be swept"
    );
    assert_eq!(
      catalog
        .list_table_with_ext_li(org_id, db_id, budget)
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
    let cluster = MockKvCluster::new();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = cluster.scoped_by_name("anydb")?;
    let client = FaultClient::new(inner.clone(), db_key(org_id.get(), db_id.get()));
    let recreate = Rc::clone(&client.recreate);
    let tail_pair_li = Rc::clone(&client.tail_pair_li);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(org_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(org_id, db_id), budget)
      .await?;
    catalog
      .register_table_with_ext(
        &table_meta(org_id, db_id, 4, "t"),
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
      org_id,
      meta: database_meta(db_id),
      schema: public_schema(org_id, db_id),
      table: table_meta(org_id, db_id, 4, "t"),
    });
    *tail_pair_li.borrow_mut() = Some(vec![(
      schema_key(org_id.get(), db_id.get(), SchemaId::new(1).get()),
      Vec::new(),
    )]);

    let drop_ts = catalog.delete_database_ts(org_id, db_id, budget).await?;
    assert!(drop_ts.get() > 0);
    assert!(
      recreate.borrow().is_none(),
      "the tail sweep must have observed the concurrent registration"
    );
    assert!(
      catalog.get_database(org_id, db_id, budget).await?.is_some(),
      "the concurrently registered database row must survive"
    );
    assert_eq!(
      catalog.list_schema_li(org_id, db_id, budget).await?.len(),
      1,
      "the concurrently registered public schema must survive the tail sweep"
    );
    assert_eq!(
      catalog
        .list_table_with_ext_li(org_id, db_id, budget)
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
    let cluster = MockKvCluster::new();
    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let inner = cluster.scoped_by_name("anydb")?;
    let client = FaultClient::new(inner, db_key(org_id.get(), db_id.get()));
    let armed = Rc::clone(&client.conflict_armed);
    let conflict_cnt = Rc::clone(&client.conflict_cnt);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(org_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(org_id, db_id), budget)
      .await?;

    // Every sweep round loses the CAS, so the sweep must give up after its
    // retry budget instead of spinning forever.
    armed.set(true);
    let err = catalog
      .delete_database_ts(org_id, db_id, budget)
      .await
      .expect_err("a permanently losing CAS must surface an error");
    assert!(matches!(err, Error::Kv(KvErr::Conflict)));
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
