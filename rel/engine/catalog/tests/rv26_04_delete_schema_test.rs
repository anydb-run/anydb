//! Regression tests for `RV26_04`: bounded chunked `delete_schema` fenced by
//! `schema_key` existence and batched `SYS_META_EXT` name cleanup.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, CatalogNameKind, ColumnMeta, DELETE_CHUNK, DatabaseMeta, FIRST_USER_OID,
  FIRST_USER_PHYS_TABLE_ID, MetaObject, ReplicaIdentity, TableExtList, TableMeta, meta_name_key,
  meta_object_key, obj_key, schema_key,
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
const SCHEMA_DROP: SchemaId = SchemaId::new(3);
const SCHEMA_KEEP: SchemaId = SchemaId::new(4);

#[derive(Default, Clone, Copy)]
struct Telemetry {
  txn_begin_cnt: usize,
  txn_commit_cnt: usize,
  store_get_cnt: usize,
  txn_get_cnt: usize,
  txn_batch_get_cnt: usize,
  max_scan_limit: usize,
  scan_cnt: usize,
  fail_after_commits: Option<usize>,
}

#[derive(Clone)]
struct TelemetryKv {
  inner: ScopedMemKvStore,
  stats: Rc<Cell<Telemetry>>,
}

impl TelemetryKv {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      stats: Rc::new(Cell::new(Telemetry::default())),
    }
  }

  fn reset(&self) {
    self.stats.set(Telemetry::default());
  }

  fn fail_after_commits(&self, allow_commits: usize) {
    let mut s = self.stats.get();
    s.txn_commit_cnt = 0;
    s.fail_after_commits = Some(allow_commits);
    self.stats.set(s);
  }

  fn stats(&self) -> Telemetry {
    self.stats.get()
  }
}

struct TelemetryTxn {
  inner: ScopedMemKvTxn,
  stats: Rc<Cell<Telemetry>>,
}

impl KvTxn for TelemetryTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    let mut s = self.stats.get();
    s.txn_get_cnt += 1;
    self.stats.set(s);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut s = self.stats.get();
    s.txn_batch_get_cnt += 1;
    self.stats.set(s);
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let mut s = self.stats.get();
    s.scan_cnt += 1;
    s.max_scan_limit = s.max_scan_limit.max(range.limit);
    self.stats.set(s);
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
    let mut s = self.stats.get();
    if let Some(limit) = s.fail_after_commits
      && s.txn_commit_cnt >= limit
    {
      let _ = self.inner.rollback().await;
      return Err(KvErr::LockTimeout);
    }
    s.txn_commit_cnt += 1;
    self.stats.set(s);
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for TelemetryKv {
  type Txn = TelemetryTxn;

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
    let mut s = self.stats.get();
    s.store_get_cnt += 1;
    self.stats.set(s);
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
    let mut s = self.stats.get();
    s.scan_cnt += 1;
    s.max_scan_limit = s.max_scan_limit.max(range.limit);
    self.stats.set(s);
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
    let mut s = self.stats.get();
    s.txn_begin_cnt += 1;
    self.stats.set(s);
    Ok(TelemetryTxn {
      inner: self.inner.begin(deadline).await?,
      stats: Rc::clone(&self.stats),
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

fn meta_obj(schema_id: SchemaId, object_id: u64, name: &str) -> MetaObject {
  MetaObject {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id,
    object_id,
    name: name.into(),
    pg_oid: 30_000 + object_id as u32,
    version: 1,
    payload: vec![object_id as u8],
  }
}

fn ext_name_val(schema_id: SchemaId, oid: u64) -> Vec<u8> {
  let mut buf = Vec::with_capacity(16);
  buf.extend_from_slice(&schema_id.get().to_be_bytes());
  buf.extend_from_slice(&oid.to_be_bytes());
  buf
}

#[test]
fn rv26_04_delete_schema_uses_bounded_fenced_chunks_and_batched_ext_reads() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let tele_kv = TelemetryKv::new(raw_kv.clone());
    let catalog = Catalog::new(tele_kv.clone())?;
    let budget = TimeoutBudget::empty();

    catalog
      .register_database(ORG_ID, &db_meta(), None, budget)
      .await?;
    catalog
      .register_schema(&meta_obj(SCHEMA_DROP, SCHEMA_DROP.get(), "s_drop"), budget)
      .await?;
    catalog
      .register_schema(&meta_obj(SCHEMA_KEEP, SCHEMA_KEEP.get(), "s_keep"), budget)
      .await?;

    // Populate > 3 * DELETE_CHUNK objects (1,100 views + 600 extensions = 1,700 objects)
    // in `SCHEMA_DROP`, plus matching `CatalogNameKind::Extension` name entries.
    for i in 1..=1_100_u64 {
      catalog
        .put_view(&meta_obj(SCHEMA_DROP, i, &format!("v_{i}")), budget)
        .await?;
    }
    let mut name_items = Vec::with_capacity(602);
    for i in 1..=600_u64 {
      let oid = 10_000 + i;
      let name = if i == 600 {
        "ext_shared".to_string()
      } else {
        format!("ext_{i}")
      };
      catalog
        .put_extension(&meta_obj(SCHEMA_DROP, oid, &name), budget)
        .await?;
      let nk = meta_name_key(
        ORG_ID.get(),
        DB_ID.get(),
        0,
        CatalogNameKind::Extension,
        &name,
      );
      // Point `ext_shared` at `SCHEMA_KEEP` so dropping `SCHEMA_DROP` must NOT delete it!
      let owner = if i == 600 {
        ext_name_val(SCHEMA_KEEP, 99_999)
      } else {
        ext_name_val(SCHEMA_DROP, oid)
      };
      name_items.push((nk, owner));
    }

    // Create a view + extension in `SCHEMA_KEEP` that must stay untouched.
    catalog
      .put_view(&meta_obj(SCHEMA_KEEP, 88_888, "v_keep"), budget)
      .await?;
    catalog
      .put_extension(&meta_obj(SCHEMA_KEEP, 99_999, "ext_shared"), budget)
      .await?;
    let mut name_txn = raw_kv.begin(None).await?;
    let mut fence_li = Vec::new();
    for (k, v) in name_items {
      let fence = raw_kv.shard_fence(&k)?;
      if !fence_li.contains(&fence) {
        fence_li.push(fence);
      }
      name_txn.put(k, v)?;
    }
    name_txn.commit(&fence_li, None).await?;

    tele_kv.reset();
    catalog
      .delete_schema(ORG_ID, DB_ID, SCHEMA_DROP, budget)
      .await?;
    let stats = tele_kv.stats();

    assert!(
      stats.max_scan_limit > 0 && stats.max_scan_limit <= DELETE_CHUNK,
      "schema deletion must bound every scan by DELETE_CHUNK ({DELETE_CHUNK}), got {}",
      stats.max_scan_limit
    );
    assert!(
      stats.txn_batch_get_cnt >= 2,
      "expected >= 2 batched extension name lookups across 600 extensions, got {}",
      stats.txn_batch_get_cnt
    );
    assert!(
      stats.store_get_cnt <= 16 && stats.txn_get_cnt <= 32,
      "expected no N+1 per-row get loop on 600 extensions (store_get={}, txn_get={})",
      stats.store_get_cnt,
      stats.txn_get_cnt
    );

    assert!(
      catalog
        .get_schema(ORG_ID, DB_ID, SCHEMA_DROP, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .list_view_li(ORG_ID, DB_ID, SCHEMA_DROP, budget)
        .await?
        .is_empty()
    );
    assert!(
      catalog
        .list_extension_li(ORG_ID, DB_ID, SCHEMA_DROP, budget)
        .await?
        .is_empty()
    );

    // Owned extension name key is deleted, while cross-schema `ext_shared` survives.
    let dropped_nk = meta_name_key(
      ORG_ID.get(),
      DB_ID.get(),
      0,
      CatalogNameKind::Extension,
      "ext_1",
    );
    assert!(raw_kv.get(&dropped_nk, None, None).await?.is_none());
    let kept_nk = meta_name_key(
      ORG_ID.get(),
      DB_ID.get(),
      0,
      CatalogNameKind::Extension,
      "ext_shared",
    );
    assert_eq!(
      raw_kv.get(&kept_nk, None, None).await?,
      Some(ext_name_val(SCHEMA_KEEP, 99_999))
    );

    // Old schema name is freed and `SCHEMA_KEEP` objects survived intact.
    catalog
      .register_schema(&meta_obj(SchemaId::new(5), 5, "s_drop"), budget)
      .await?;
    assert_eq!(
      catalog
        .list_view_li(ORG_ID, DB_ID, SCHEMA_KEEP, budget)
        .await?
        .len(),
      1
    );
    assert_eq!(
      catalog
        .get_extension(ORG_ID, DB_ID, SCHEMA_KEEP, 99_999, budget)
        .await?
        .map(|m| m.object_id),
      Some(99_999)
    );
    Ok(())
  }))
}

fn table_meta_for(schema_id: SchemaId, table_id: TableId, name: &str) -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id,
    table_id,
    name: name.into(),
    pg_oid: FIRST_USER_OID + table_id.get() as u32,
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
fn rv36_03_pre_sweep_failure_preserves_surviving_object_name_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let tele_kv = TelemetryKv::new(raw_kv.clone());
    let catalog = Catalog::new(tele_kv.clone())?;
    let budget = TimeoutBudget::empty();

    catalog
      .register_database(ORG_ID, &db_meta(), None, budget)
      .await?;
    catalog
      .register_schema(&meta_obj(SCHEMA_DROP, SCHEMA_DROP.get(), "s_abort"), budget)
      .await?;

    // Populate > DELETE_CHUNK views so pre-cleanup spans multiple transactions,
    // plus one surviving view near the end.
    let total_views = (DELETE_CHUNK + 50) as u64;
    for i in 1..=total_views {
      catalog
        .put_view(&meta_obj(SCHEMA_DROP, i, &format!("v_{i}")), budget)
        .await?;
    }

    // Abort on the 2nd write commit (after 1st chunk of views succeeds, before chunk 2 finishes).
    tele_kv.reset();
    tele_kv.fail_after_commits(1);
    let err = catalog
      .delete_schema(ORG_ID, DB_ID, SCHEMA_DROP, budget)
      .await
      .unwrap_err();
    assert!(
      matches!(err, anydb_catalog::Error::Kv(KvErr::LockTimeout)),
      "expected injected Timeout error, got {err:?}"
    );
    tele_kv.reset();

    // Schema row is still alive.
    let schema_raw = raw_kv
      .get(
        &schema_key(ORG_ID.get(), DB_ID.get(), SCHEMA_DROP.get()),
        None,
        None,
      )
      .await?
      .expect("aborted schema row must survive");
    assert_eq!(MetaObject::decode(&schema_raw)?.name, "s_abort");
    // Check both deleted views (chunk 1: v_1 removed atomically with its name key)
    // and surviving views (chunk 2: total_views row AND its SYS_META_NAME key intact).
    let first_view_key = meta_object_key(
      anydb_catalog::SYS_META_VIEW,
      ORG_ID.get(),
      DB_ID.get(),
      SCHEMA_DROP.get(),
      1,
    );
    let first_view_nk = meta_name_key(
      ORG_ID.get(),
      DB_ID.get(),
      SCHEMA_DROP.get(),
      CatalogNameKind::View,
      "v_1",
    );
    match (
      raw_kv.get(&first_view_key, None, None).await?,
      raw_kv.get(&first_view_nk, None, None).await?,
    ) {
      (Some(row), Some(nk)) => {
        assert_eq!(MetaObject::decode(&row)?.object_id, 1);
        assert_eq!(nk, 1_u64.to_be_bytes());
      }
      (None, None) => {}
      (row, nk) => panic!("view row and SYS_META_NAME index diverged: row={row:?}, nk={nk:?}"),
    }

    // Every surviving view row must retain its `SYS_META_NAME` uniqueness index!
    let last_view_key = meta_object_key(
      anydb_catalog::SYS_META_VIEW,
      ORG_ID.get(),
      DB_ID.get(),
      SCHEMA_DROP.get(),
      total_views,
    );
    let last_view_raw = raw_kv
      .get(&last_view_key, None, None)
      .await?
      .expect("surviving last view row");
    assert_eq!(
      MetaObject::decode(&last_view_raw)?.name,
      format!("v_{total_views}")
    );
    let last_view_nk = meta_name_key(
      ORG_ID.get(),
      DB_ID.get(),
      SCHEMA_DROP.get(),
      CatalogNameKind::View,
      &format!("v_{total_views}"),
    );
    assert_eq!(
      raw_kv.get(&last_view_nk, None, None).await?,
      Some(total_views.to_be_bytes().to_vec()),
      "surviving view must keep its SYS_META_NAME key when delete_schema aborts mid-way"
    );
    Ok(())
  }))
}

#[test]
fn rv36_03_delete_schema_does_not_wipe_surviving_table_name_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let tele_kv = TelemetryKv::new(raw_kv.clone());
    let catalog = Catalog::new(tele_kv)?;
    let budget = TimeoutBudget::empty();

    catalog
      .register_database(ORG_ID, &db_meta(), None, budget)
      .await?;
    catalog
      .register_schema(
        &meta_obj(SCHEMA_DROP, SCHEMA_DROP.get(), "s_with_tbl"),
        budget,
      )
      .await?;
    let tid = TableId::new(777);
    catalog
      .register_table_with_ext(
        &table_meta_for(SCHEMA_DROP, tid, "orders"),
        1,
        &TableExtList::default(),
        budget,
      )
      .await?;
    catalog
      .put_view(&meta_obj(SCHEMA_DROP, 91, "v_drop"), budget)
      .await?;

    catalog
      .delete_schema(ORG_ID, DB_ID, SCHEMA_DROP, budget)
      .await?;

    // Non-table schema object and its name key are removed.
    assert!(
      catalog
        .get_view(ORG_ID, DB_ID, SCHEMA_DROP, 91, budget)
        .await?
        .is_none()
    );
    let view_nk = meta_name_key(
      ORG_ID.get(),
      DB_ID.get(),
      SCHEMA_DROP.get(),
      CatalogNameKind::View,
      "v_drop",
    );
    assert!(raw_kv.get(&view_nk, None, None).await?.is_none());

    // Surviving `SYS_META_OBJ` table row MUST retain its `CatalogNameKind::Table` name key.
    let tbl_row_key = obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_DROP.get(), tid.get());
    let tbl_raw = raw_kv
      .get(&tbl_row_key, None, None)
      .await?
      .expect("surviving table row");
    assert_eq!(TableMeta::decode(&tbl_raw)?.name, "orders");
    let tbl_nk = meta_name_key(
      ORG_ID.get(),
      DB_ID.get(),
      SCHEMA_DROP.get(),
      CatalogNameKind::Table,
      "orders",
    );
    assert_eq!(
      raw_kv.get(&tbl_nk, None, None).await?,
      Some(tid.get().to_be_bytes().to_vec()),
      "delete_schema must not silently wipe CatalogNameKind::Table while SYS_META_OBJ row survives"
    );
    Ok(())
  }))
}

#[test]
fn rv36_03_empty_schema_delete_uses_bounded_txns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let tele_kv = TelemetryKv::new(raw_kv);
    let catalog = Catalog::new(tele_kv.clone())?;
    let budget = TimeoutBudget::empty();

    catalog
      .register_database(ORG_ID, &db_meta(), None, budget)
      .await?;
    catalog
      .register_schema(&meta_obj(SCHEMA_DROP, SCHEMA_DROP.get(), "s_empty"), budget)
      .await?;

    tele_kv.reset();
    catalog
      .delete_schema(ORG_ID, DB_ID, SCHEMA_DROP, budget)
      .await?;
    let stats = tele_kv.stats();
    assert!(
      stats.txn_begin_cnt <= 4,
      "empty schema delete must open <= 4 transactions (got {})",
      stats.txn_begin_cnt
    );
    assert!(
      catalog
        .get_schema(ORG_ID, DB_ID, SCHEMA_DROP, budget)
        .await?
        .is_none()
    );
    Ok(())
  }))
}
