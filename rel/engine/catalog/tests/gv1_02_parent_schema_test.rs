//! Regression tests for `GV1_02`: `require_parent_schema` must read the
//! parent schema and database keys through the active transaction handle under
//! its shared lock instead of bypassing the transaction with `backend.get`.

use core::{
  cell::{Cell, RefCell},
  pin::pin,
};
use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, Error, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, MetaObject,
  ReplicaIdentity, TableExtList, TableKey, TableMeta, db_key, obj_key, schema_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, SqlType};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_ID: SchemaId = SchemaId::new(3);

#[derive(Default, Clone, Copy)]
struct ProbeStats {
  backend_get_schema_cnt: usize,
  backend_get_db_cnt: usize,
  txn_shared_lock_schema_cnt: usize,
  txn_get_schema_cnt: usize,
  txn_get_db_cnt: usize,
  txn_get_schema_after_lock: bool,
  interleaved_drop_locked: bool,
  interleaved_register_ok: bool,
}

#[derive(Clone, Copy)]
enum HookPhase {
  RegisterSchemaBeforeLock,
  DropSchemaAfterRead,
}

#[derive(Clone)]
struct ProbeKv {
  inner: ScopedMemKvStore,
  schema_row: Vec<u8>,
  db_row: Vec<u8>,
  stats: Rc<Cell<ProbeStats>>,
  hook: Rc<RefCell<Option<HookPhase>>>,
}

impl ProbeKv {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      schema_row: schema_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get()),
      db_row: db_key(ORG_ID.get(), DB_ID.get()),
      stats: Rc::new(Cell::new(ProbeStats::default())),
      hook: Rc::new(RefCell::new(None)),
    }
  }

  fn reset_stats(&self) {
    self.stats.set(ProbeStats::default());
  }

  fn arm_hook(&self, phase: HookPhase) {
    *self.hook.borrow_mut() = Some(phase);
  }

  fn stats(&self) -> ProbeStats {
    self.stats.get()
  }
}

struct ProbeTxn {
  inner: ScopedMemKvTxn,
  kv: ProbeKv,
}

impl KvTxn for ProbeTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key == self.kv.schema_row.as_slice() {
      let mut s = self.kv.stats.get();
      s.txn_get_schema_cnt += 1;
      if s.txn_shared_lock_schema_cnt > 0 {
        s.txn_get_schema_after_lock = true;
      }
      self.kv.stats.set(s);
    } else if key == self.kv.db_row.as_slice() {
      let mut s = self.kv.stats.get();
      s.txn_get_db_cnt += 1;
      self.kv.stats.set(s);
    }
    let val = self.inner.get(key, deadline).await?;
    if key == self.kv.schema_row.as_slice()
      && val.is_some()
      && matches!(
        self.kv.hook.borrow().as_ref(),
        Some(HookPhase::DropSchemaAfterRead)
      )
    {
      let _ = self.kv.hook.borrow_mut().take();
      let peer = Catalog::new(self.kv.inner.clone())
        .map_err(|err| KvErr::Unavailable(err.to_string().into()))?;
      let drop_res =
        Box::pin(peer.delete_schema(ORG_ID, DB_ID, SCHEMA_ID, TimeoutBudget::empty())).await;
      let locked = matches!(drop_res, Err(Error::Kv(KvErr::KeyLocked)));
      let mut s = self.kv.stats.get();
      s.interleaved_drop_locked = locked;
      self.kv.stats.set(s);
    }
    Ok(val)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    batch: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, batch, deadline).await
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    let locks_schema = key_li.contains(&self.kv.schema_row.as_slice());
    if locks_schema
      && matches!(
        self.kv.hook.borrow().as_ref(),
        Some(HookPhase::RegisterSchemaBeforeLock)
      )
    {
      let _ = self.kv.hook.borrow_mut().take();
      let peer = Catalog::new(self.kv.inner.clone())
        .map_err(|err| KvErr::Unavailable(err.to_string().into()))?;
      let reg_res = Box::pin(peer.register_schema(&schema_meta(), TimeoutBudget::empty())).await;
      let mut s = self.kv.stats.get();
      s.interleaved_register_ok = reg_res.is_ok();
      self.kv.stats.set(s);
    }
    if locks_schema && mode == LockMode::Shared {
      let mut s = self.kv.stats.get();
      s.txn_shared_lock_schema_cnt += 1;
      self.kv.stats.set(s);
    }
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

impl KvStore for ProbeKv {
  type Txn = ProbeTxn;

  fn epoch(&self) -> Epoch {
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
    if key == self.schema_row.as_slice() {
      let mut s = self.stats.get();
      s.backend_get_schema_cnt += 1;
      self.stats.set(s);
    } else if key == self.db_row.as_slice() {
      let mut s = self.stats.get();
      s.backend_get_db_cnt += 1;
      self.stats.set(s);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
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
    batch: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, batch, deadline).await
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
    Ok(ProbeTxn {
      inner: self.inner.begin(deadline).await?,
      kv: self.clone(),
    })
  }
}

fn db_meta() -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id: DB_ID,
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

fn schema_meta() -> MetaObject {
  MetaObject {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    object_id: SCHEMA_ID.get(),
    name: "s_concurrent".into(),
    pg_oid: 30_003,
    version: 1,
    payload: Vec::new(),
  }
}

fn table_meta(table_id: u64, name: &str) -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(table_id),
    name: name.into(),
    pg_oid: FIRST_USER_OID + table_id as u32,
    phys_table_id: FIRST_USER_PHYS_TABLE_ID + table_id as i64,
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
fn gv1_02_require_parent_schema_reads_via_txn_under_shared_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let probe = ProbeKv::new(raw_kv.clone());
    let catalog = Catalog::new(probe.clone())?;
    let budget = TimeoutBudget::empty();

    // Missing database must be observed through `txn.get` with zero `backend.get`.
    probe.reset_stats();
    let missing_db_err = catalog
      .register_table_with_ext(&table_meta(1, "no_db"), 1, &TableExtList::default(), budget)
      .await
      .err();
    assert!(matches!(
      missing_db_err,
      Some(Error::DatabaseNotFound { org_id, db_id }) if org_id == ORG_ID && db_id == DB_ID
    ));
    let stats = probe.stats();
    assert_eq!(stats.backend_get_schema_cnt, 0);
    assert_eq!(stats.backend_get_db_cnt, 0);
    assert_eq!(stats.txn_shared_lock_schema_cnt, 1);
    assert_eq!(stats.txn_get_schema_cnt, 1);
    assert_eq!(stats.txn_get_db_cnt, 1);
    assert!(stats.txn_get_schema_after_lock);

    // Existing database + missing schema must also stay inside `txn.get`.
    catalog
      .register_database(ORG_ID, &db_meta(), None, budget)
      .await?;
    probe.reset_stats();
    let missing_schema_err = catalog
      .register_table_with_ext(
        &table_meta(2, "no_schema"),
        1,
        &TableExtList::default(),
        budget,
      )
      .await
      .err();
    assert!(matches!(
      missing_schema_err,
      Some(Error::SchemaNotFound { org_id, db_id, schema_id })
        if org_id == ORG_ID && db_id == DB_ID && schema_id == SCHEMA_ID
    ));
    let stats = probe.stats();
    assert_eq!(stats.backend_get_schema_cnt, 0);
    assert_eq!(stats.backend_get_db_cnt, 0);
    assert_eq!(stats.txn_shared_lock_schema_cnt, 1);
    assert_eq!(stats.txn_get_schema_cnt, 1);
    assert_eq!(stats.txn_get_db_cnt, 1);

    // Existing schema succeeds via `txn.get` without touching `backend.get` or reading `db_key`.
    catalog.register_schema(&schema_meta(), budget).await?;
    probe.reset_stats();
    catalog
      .register_table_with_ext(
        &table_meta(3, "valid_tbl"),
        1,
        &TableExtList::default(),
        budget,
      )
      .await?;
    let stats = probe.stats();
    assert_eq!(stats.backend_get_schema_cnt, 0);
    assert_eq!(stats.backend_get_db_cnt, 0);
    assert_eq!(stats.txn_shared_lock_schema_cnt, 1);
    assert_eq!(stats.txn_get_schema_cnt, 1);
    assert_eq!(stats.txn_get_db_cnt, 0);
    assert!(stats.txn_get_schema_after_lock);
    let created_row = obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get(), 3);
    let created_raw = raw_kv
      .get(&created_row, None, None)
      .await?
      .ok_or("registered table row must be persisted")?;
    let (created_meta, _, created_epoch) = TableMeta::decode_with_ext_epoch(&created_raw)?;
    assert_eq!(created_meta.name.as_str(), "valid_tbl");
    assert!(created_epoch >= 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_02_concurrent_drop_schema_and_create_table_stay_consistent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let probe = ProbeKv::new(raw_kv.clone());
    let catalog = Catalog::new(probe.clone())?;
    let budget = TimeoutBudget::empty();

    catalog
      .register_database(ORG_ID, &db_meta(), None, budget)
      .await?;

    // Snapshot consistency: a schema committed after `begin_txn` must not be visible
    // through a lock-bypassing `backend.get(..., None, ...)`.
    probe.reset_stats();
    probe.arm_hook(HookPhase::RegisterSchemaBeforeLock);
    let snapshot_err = pin!(catalog.register_table_with_ext(
      &table_meta(10, "snapshot_isolated"),
      1,
      &TableExtList::default(),
      budget,
    ))
    .await
    .err();
    let stats = probe.stats();
    assert!(stats.interleaved_register_ok);
    assert_eq!(stats.backend_get_schema_cnt, 0);
    assert!(matches!(
      snapshot_err,
      Some(Error::SchemaNotFound { org_id, db_id, schema_id })
        if org_id == ORG_ID && db_id == DB_ID && schema_id == SCHEMA_ID
    ));
    let tbl_row = obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get(), 10);
    assert!(raw_kv.get(&tbl_row, None, None).await?.is_none());

    // Interleaved DROP SCHEMA while table creation holds the shared lock on `schema_row`:
    // the drop conflicts with the shared lock, so no dangling table is left without its schema.
    probe.reset_stats();
    probe.arm_hook(HookPhase::DropSchemaAfterRead);
    pin!(catalog.register_table_with_ext(
      &table_meta(11, "fenced_tbl"),
      1,
      &TableExtList::default(),
      budget,
    ))
    .await?;
    let fenced_row = obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get(), 11);
    let fenced_raw = raw_kv
      .get(&fenced_row, None, None)
      .await?
      .ok_or("table created under the parent schema lock must be persisted")?;
    let (fenced_meta, _, created_epoch) = TableMeta::decode_with_ext_epoch(&fenced_raw)?;
    let stats = probe.stats();
    assert_eq!(fenced_meta.name.as_str(), "fenced_tbl");
    assert!(created_epoch >= 1);
    assert!(stats.interleaved_drop_locked);
    assert_eq!(stats.backend_get_schema_cnt, 0);
    assert!(
      catalog
        .get_schema(ORG_ID, DB_ID, SCHEMA_ID, budget)
        .await?
        .is_some(),
      "parent schema must survive while concurrent table creation holds its shared lock"
    );
    assert_eq!(
      catalog
        .list_table_with_ext_li(ORG_ID, DB_ID, budget)
        .await?
        .len(),
      1
    );

    // Dropping the table and schema cleanly prevents later table creation from leaving orphans.
    catalog
      .delete_table(
        TableKey::new(ORG_ID, DB_ID, SCHEMA_ID, TableId::new(11)),
        fenced_meta.pg_oid,
        budget,
      )
      .await?;
    catalog
      .delete_schema(ORG_ID, DB_ID, SCHEMA_ID, budget)
      .await?;
    let post_drop_err = catalog
      .register_table_with_ext(
        &table_meta(12, "after_drop"),
        1,
        &TableExtList::default(),
        budget,
      )
      .await
      .err();
    assert!(matches!(
      post_drop_err,
      Some(Error::SchemaNotFound { org_id, db_id, schema_id })
        if org_id == ORG_ID && db_id == DB_ID && schema_id == SCHEMA_ID
    ));
    assert!(
      catalog
        .list_table_with_ext_li(ORG_ID, DB_ID, budget)
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
