//! Regression tests for `RV26_02` (unique index range bounds, nullable-unique merge,
//! and bounded scan limits) and `RV26_03` (stateless restarted lookup without shard fanout).

use core::{cell::Cell, future::poll_fn, task::Poll};
use std::{error, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, PutMode, RelTxn, RowBytes, ShardKey,
  TableKind, TableMeta, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DeadlineMs, Epoch, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer,
  SqlType, TableId,
};
use anydb_store::encode_spi_row;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const TBL_ID: TableId = TableId::new(6100);
const IDX_EMAIL: IndexId = IndexId::new(1);
const IDX_CODE: IndexId = IndexId::new(2);
const IDX_SHARD_TAG: IndexId = IndexId::new(3);
const IDX_TAG: IndexId = IndexId::new(4);

#[derive(Default, Clone, Copy)]
struct Telemetry {
  pause_next_get: bool,
  get_cnt: usize,
  scan_cnt: usize,
  scanned_rows: usize,
  max_scan_limit: usize,
}

#[derive(Clone)]
struct TelemetryKv {
  inner: MemKvStore,
  stats: Rc<Cell<Telemetry>>,
}

impl TelemetryKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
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
  inner: MemKvTxn,
  stats: Rc<Cell<Telemetry>>,
}

impl KvTxn for TelemetryTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    let mut s = self.stats.get();
    s.get_cnt += 1;
    let mut pause = s.pause_next_get;
    s.pause_next_get = false;
    self.stats.set(s);
    let value = self.inner.get(key, deadline).await?;
    if pause {
      poll_fn(|cx| {
        if pause {
          pause = false;
          cx.waker().wake_by_ref();
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    Ok(value)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let out = self.inner.scan(range, deadline).await?;
    let mut s = self.stats.get();
    s.scan_cnt += 1;
    s.scanned_rows += out.len();
    s.max_scan_limit = s.max_scan_limit.max(range.limit);
    self.stats.set(s);
    Ok(out)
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
    s.get_cnt += 1;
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
    let out = self.inner.scan(range, read_ts, deadline).await?;
    let mut s = self.stats.get();
    s.scan_cnt += 1;
    s.scanned_rows += out.len();
    s.max_scan_limit = s.max_scan_limit.max(range.limit);
    self.stats.set(s);
    Ok(out)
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
    org_id: ORG_ID,
    db_id: DB_ID,
    name: "rv26".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  }
}

fn table_meta() -> TableMeta {
  let mut idx_code = IndexMeta::new(IDX_CODE, "idx_code", vec![ColId::new(4)]).with_unique(true);
  idx_code.null_not_distinct = true;
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TBL_ID,
    name: "accounts".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(2)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
      ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "email", SqlType::Text),
      ColumnMeta::new(ColId::new(4), "code", SqlType::Text),
      ColumnMeta::new(ColId::new(5), "tag", SqlType::Text),
    ],
    index_li: vec![
      IndexMeta::new(IDX_EMAIL, "idx_email", vec![ColId::new(3)]).with_unique(true),
      idx_code,
      IndexMeta::new(
        IDX_SHARD_TAG,
        "idx_shard_tag",
        vec![ColId::new(1), ColId::new(5)],
      ),
      IndexMeta::new(IDX_TAG, "idx_tag", vec![ColId::new(5)]),
    ],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn encode_text_key(val: &str) -> Vec<u8> {
  let mut buf = Vec::new();
  try_encode_spi_key_col(&[Datum::Text(val)], &mut buf).expect("encode text key");
  buf
}

fn build_row(
  tenant: u64,
  id: i64,
  email: Option<&str>,
  code: Option<&str>,
  tag: &str,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let col_li = vec![
    (ColId::new(1), OwnedDatum::Uint8(tenant)),
    (ColId::new(2), OwnedDatum::Int8(id)),
    (
      ColId::new(3),
      email.map_or(OwnedDatum::Null, |s| OwnedDatum::Text(s.into())),
    ),
    (
      ColId::new(4),
      code.map_or(OwnedDatum::Null, |s| OwnedDatum::Text(s.into())),
    ),
    (ColId::new(5), OwnedDatum::Text(tag.into())),
  ];
  Ok(encode_spi_row(&col_li)?)
}

fn handle_i64(id: i64) -> Handle {
  Handle::from_i64(id)
}

struct RowPut<'a>(u64, i64, Option<&'a str>, Option<&'a str>, &'a str, PutMode);

async fn put_row<T: RelTxn>(txn: &mut T, shard: &ShardKey, row_put: RowPut<'_>) -> TestResult {
  let RowPut(tenant, id, email, code, tag, mode) = row_put;
  let row = build_row(tenant, id, email, code, tag)?;
  txn
    .put(
      TBL_ID,
      shard,
      RowBytes::new(handle_i64(id).as_slice(), &row),
      mode,
    )
    .await?;
  Ok(())
}

#[path = "rv26_rel_index_test/range.rs"]
mod range;
#[path = "rv26_rel_index_test/restart.rs"]
mod restart;
