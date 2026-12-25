//! Regression tests for `RV26_04`: bounded chunked `delete_schema` fenced by
//! `schema_key` existence and batched `SYS_META_EXT` name cleanup.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{
  Catalog, CatalogNameKind, DELETE_CHUNK, DatabaseMeta, FIRST_USER_OID, MetaObject,
  meta_name_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_DROP: SchemaId = SchemaId::new(3);
const SCHEMA_KEEP: SchemaId = SchemaId::new(4);

#[derive(Default, Clone, Copy)]
struct Telemetry {
  store_get_cnt: usize,
  txn_get_cnt: usize,
  txn_batch_get_cnt: usize,
  max_scan_limit: usize,
  scan_cnt: usize,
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
  rt.block_on(async {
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
  })
}
