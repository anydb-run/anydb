//! Hardening tests for `KvRelEngine`: multi-page cursor scan, auto-id, `static_put`, and corrupt row rejection.

use std::{cell::RefCell, error, rc::Rc};

use anydb_catalog::{AUTOID_KIND_COLUMN, autoid_key};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_rel::conformance;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ScanStop, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{
  ColumnMeta, Handle, HandleLayout, IndexMeta, KeyBuilder, PutMode, RelAutoId, RelCatalog, RelErr,
  RelIndex, RelKey, RelResult, RelRow, RelScan, RelTable, RelTxn, RowBatch, RowBuilder, RowBytes,
  RowKeyAad, RowRange, ShardKey, TableKind, TableMeta, encode_spi_row_with_aad, static_get,
  static_put, static_row_aad_key,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DeadlineMs, DecodedRow, Epoch, IndexId, KeyspaceId, OrgId, OwnedDatum,
  SchemaId, SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::{DecodedKey, KvRelEngine, decode_kv_key};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct KvCounters {
  row_get_cnt: usize,
  idx_get_cnt: usize,
  scan_into_cnt: usize,
}

#[derive(Clone)]
struct PagedCountingKv {
  inner: MemKvStore,
  page_row_cap: usize,
  batch_max_byte: Option<usize>,
  counters: Rc<RefCell<KvCounters>>,
}

impl PagedCountingKv {
  fn new(page_row_cap: usize, batch_max_byte: Option<usize>) -> Self {
    Self {
      inner: MemKvStore::new(),
      page_row_cap,
      batch_max_byte,
      counters: Rc::new(RefCell::new(KvCounters::default())),
    }
  }

  fn reset_counters(&self) {
    *self.counters.borrow_mut() = KvCounters::default();
  }

  fn counters(&self) -> (usize, usize, usize) {
    let c = self.counters.borrow();
    (c.row_get_cnt, c.idx_get_cnt, c.scan_into_cnt)
  }
}

struct PagedCountingTxn {
  inner: MemKvTxn,
  page_row_cap: usize,
  batch_max_byte: Option<usize>,
  counters: Rc<RefCell<KvCounters>>,
}

fn count_key_read(counters: &Rc<RefCell<KvCounters>>, key: &[u8]) {
  let mut c = counters.borrow_mut();
  match decode_kv_key(key) {
    Ok(Some(DecodedKey::Index { .. } | DecodedKey::Fts { .. })) => c.idx_get_cnt += 1,
    Ok(Some(DecodedKey::Row { .. })) => c.row_get_cnt += 1,
    Ok(None) | Err(_)
      if key.windows(2).any(|w| w == b"i\x00") || key.contains(&b'i') && key.len() > 20 =>
    {
      c.idx_get_cnt += 1;
    }
    Ok(None) | Err(_) => c.row_get_cnt += 1,
  }
}

impl KvTxn for PagedCountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    count_key_read(&self.counters, key);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    for &key in key_li {
      count_key_read(&self.counters, key);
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
    self.counters.borrow_mut().scan_into_cnt += 1;
    out.clear();
    if range.limit == 0 {
      return Ok(ScanStatus::Exhausted);
    }
    let fetch_cap = range.limit.min(self.page_row_cap);
    let mut page_range = range.clone();
    page_range.limit = fetch_cap;
    let mut tmp = match self.batch_max_byte {
      Some(cap) => KvBatch::with_max_byte(cap),
      None => KvBatch::new(),
    };
    let inner_status = self
      .inner
      .scan_into(&page_range, &mut tmp, deadline)
      .await?;
    for (k, v) in tmp.iter() {
      match out.try_push_pair(k, v) {
        Ok(()) => {}
        Err(KvBatchPushErr::BatchFull) => return Ok(ScanStatus::More(ScanStop::BatchFull)),
        Err(KvBatchPushErr::RowTooLarge) => {
          return if out.is_empty() {
            Err(KvErr::RowTooLarge)
          } else {
            Ok(ScanStatus::More(ScanStop::BatchFull))
          };
        }
      }
    }
    if out.len() >= range.limit {
      return Ok(inner_status);
    }
    match inner_status {
      ScanStatus::More(_) => Ok(ScanStatus::More(ScanStop::BatchFull)),
      ScanStatus::Exhausted => Ok(ScanStatus::Exhausted),
    }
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

impl KvStore for PagedCountingKv {
  type Txn = PagedCountingTxn;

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
    Ok(PagedCountingTxn {
      inner,
      page_row_cap: self.page_row_cap,
      batch_max_byte: self.batch_max_byte,
      counters: Rc::clone(&self.counters),
    })
  }
}

const TBL_ID: TableId = TableId::new(4020);
const IDX_EMAIL: IndexId = IndexId::new(1);
const IDX_TAG: IndexId = IndexId::new(2);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);

fn test_table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TBL_ID,
    name: "acct".into(),
    kind: TableKind::Static,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "email", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "tag", SqlType::Text),
    ],
    index_li: vec![
      IndexMeta::new(IDX_EMAIL, "idx_email", vec![ColId::new(2)]).with_unique(true),
      IndexMeta::new(IDX_TAG, "idx_tag", vec![ColId::new(3)]),
    ],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn encode_acct_row(
  shard: &ShardKey,
  handle: &[u8],
  tenant_id: i64,
  email: &str,
  tag: &str,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let kv_key = static_row_aad_key(TBL_ID, shard.as_slice(), handle)?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  Ok(encode_spi_row_with_aad(
    &[
      (ColId::new(1), OwnedDatum::Int8(tenant_id)),
      (ColId::new(2), OwnedDatum::Text(email.into())),
      (ColId::new(3), OwnedDatum::Text(tag.into())),
    ],
    aad,
  )?)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AcctKey {
  tenant_id: i64,
  id: i64,
}

impl RelKey for AcctKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_i64_be(self.id);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    let arr: [u8; 8] = bytes
      .try_into()
      .map_err(|_| RelErr::TypeMismatch(Box::from("bad handle")))?;
    Ok(Self {
      tenant_id: 0,
      id: (u64::from_be_bytes(arr) ^ (1u64 << 63)) as i64,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id as u64)
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AcctRow {
  tenant_id: i64,
  id: i64,
  email: String,
  tag: String,
}

impl RelRow for AcctRow {
  const TABLE: TableId = TBL_ID;
  type Key = AcctKey;

  fn key(&self) -> Self::Key {
    AcctKey {
      tenant_id: self.tenant_id,
      id: self.id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.start_row(3);
    let res = (|| -> RelResult<()> {
      out.push_col(ColId::new(1), Datum::Int8(self.tenant_id))?;
      out.push_col(ColId::new(2), Datum::Text(&self.email))?;
      out.push_col(ColId::new(3), Datum::Text(&self.tag))?;
      Ok(())
    })();
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    let Some(Datum::Int8(tenant_id)) = row.get(ColId::new(1)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing tenant")));
    };
    let Some(Datum::Text(email)) = row.get(ColId::new(2)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing email")));
    };
    let Some(Datum::Text(tag)) = row.get(ColId::new(3)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing tag")));
    };
    Ok(Self {
      tenant_id,
      id: 0,
      email: email.to_owned(),
      tag: tag.to_owned(),
    })
  }
}

#[test]
fn if26_multi_page_cursor_scan_forward_reverse_snapshot_and_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = PagedCountingKv::new(2, None);
    let engine = KvRelEngine::new(kv.clone());
    engine.register_table(test_table_meta());
    let shard = ShardKey::from_u64(1);

    // Seed 7 rows sharing a common prefix.
    let handles: Vec<Handle> = [
      b"pfx-01".as_slice(),
      b"pfx-010".as_slice(),
      b"pfx-02".as_slice(),
      b"pfx-03".as_slice(),
      b"pfx-04".as_slice(),
      b"pfx-05".as_slice(),
      b"pfx-06".as_slice(),
    ]
    .into_iter()
    .map(Handle::new)
    .collect();

    let mut w = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    for (idx, h) in handles.iter().enumerate() {
      let row = encode_acct_row(
        &shard,
        h.as_slice(),
        1,
        &format!("u{idx}@ex.io"),
        &format!("tag-{idx}"),
      )?;
      w.put(
        TBL_ID,
        &shard,
        RowBytes::new(h.as_slice(), &row),
        PutMode::Insert,
      )
      .await?;
    }
    w.commit().await?;

    let mut expected_fwd: Vec<Vec<u8>> = handles.iter().map(|h| h.to_vec()).collect();
    expected_fwd.sort();
    let expected_rev: Vec<Vec<u8>> = expected_fwd.iter().cloned().rev().collect();

    let rtxn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;

    // Limit 0 never issues scan_into.
    kv.reset_counters();
    let mut zero_scan = rtxn
      .scan(
        TBL_ID,
        &RowRange::forward(shard.clone(), Vec::new(), Vec::new(), 0),
      )
      .await?;
    let mut batch = RowBatch::new();
    assert_eq!(zero_scan.next_batch(&mut batch, 3).await?, 0);
    assert_eq!(kv.counters().2, 0);

    // Cross-validate forward & reverse, range limit 5 & 7, output batch size 1 & 3.
    for reverse in [false, true] {
      for row_limit in [5usize, 7usize] {
        for out_batch_sz in [1usize, 3usize] {
          let range = if reverse {
            RowRange::reverse(shard.clone(), Vec::new(), Vec::new(), row_limit)
          } else {
            RowRange::forward(shard.clone(), Vec::new(), Vec::new(), row_limit)
          };
          let mut scan = rtxn.scan(TBL_ID, &range).await?;
          let mut got = Vec::new();
          loop {
            let n = scan.next_batch(&mut batch, out_batch_sz).await?;
            if n == 0 {
              break;
            }
            assert!(n <= out_batch_sz);
            for raw in batch.iter() {
              got.push(raw.handle.to_vec());
            }
          }
          let exp = if reverse {
            &expected_rev
          } else {
            &expected_fwd
          };
          assert_eq!(got, exp[..row_limit]);
        }
      }
    }

    // Concurrent insert & delete do not change rtxn's snapshot across pages.
    let mut snap_scan = rtxn
      .scan(
        TBL_ID,
        &RowRange::forward(shard.clone(), Vec::new(), Vec::new(), 7),
      )
      .await?;
    assert_eq!(snap_scan.next_batch(&mut batch, 2).await?, 2);
    let mut mut_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let new_row = encode_acct_row(&shard, b"pfx-07", 1, "new@ex.io", "tag-new")?;
    mut_txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(b"pfx-07", &new_row),
        PutMode::Insert,
      )
      .await?;
    mut_txn.delete(TBL_ID, &shard, &handles[6]).await?;
    mut_txn.commit().await?;

    let mut snap_got: Vec<Vec<u8>> = batch.iter().map(|r| r.handle.to_vec()).collect();
    while snap_scan.next_batch(&mut batch, 3).await? > 0 {
      for raw in batch.iter() {
        snap_got.push(raw.handle.to_vec());
      }
    }
    assert_eq!(snap_got, expected_fwd);
    rtxn.rollback().await?;

    // First row exceeding KvBatch max_byte returns RowTooLarge error.
    let tiny_kv = PagedCountingKv::new(2, Some(8));
    let tiny_eng = KvRelEngine::new(tiny_kv);
    tiny_eng.register_table(test_table_meta());
    let mut tw = tiny_eng
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let row = encode_acct_row(&shard, b"h1", 1, "tiny@ex.io", "tag")?;
    tw.put(TBL_ID, &shard, RowBytes::new(b"h1", &row), PutMode::Insert)
      .await?;
    tw.commit().await?;
    let tr = tiny_eng
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let mut tscan = tr.scan(TBL_ID, &RowRange::all_in_shard(shard, 10)).await?;
    let err = tscan
      .next_batch(&mut batch, 4)
      .await
      .expect_err("oversized first row must fail");
    assert_eq!(err, RelErr::RowTooLarge);
    tr.rollback().await?;
    Ok(())
  }))
}

#[test]
fn if68_if71_if28_single_pk_read_corrupt_rejection_and_autoid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = PagedCountingKv::new(16, None);
    let engine = KvRelEngine::new(kv.clone());
    engine.register_table(test_table_meta());
    let shard = ShardKey::from_u64(1);

    // IF68: static_put issues at most 1 primary-key get for missing and existing keys.
    let row1 = AcctRow {
      tenant_id: 1,
      id: 10,
      email: "a@ex.io".into(),
      tag: "t1".into(),
    };
    let row1_upd = AcctRow {
      tenant_id: 1,
      id: 10,
      email: "b@ex.io".into(),
      tag: "t2".into(),
    };
    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    kv.reset_counters();
    static_put(&mut txn, &row1).await?;
    assert_eq!(kv.counters().0, 1, "missing static_put must read PK once");

    kv.reset_counters();
    static_put(&mut txn, &row1_upd).await?;
    assert_eq!(kv.counters().0, 1, "existing static_put must read PK once");
    let loaded = static_get::<AcctRow, _>(&txn, &row1.key())
      .await?
      .expect("row present");
    assert_eq!(loaded.email, "b@ex.io");
    assert!(
      RelIndex::lookup(&txn, TBL_ID, &shard, IDX_EMAIL, &[Datum::Text("a@ex.io")],)
        .await?
        .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(&txn, TBL_ID, &shard, IDX_EMAIL, &[Datum::Text("b@ex.io")],).await?,
      vec![row1.key().to_handle()]
    );
    txn.commit().await?;

    // IF71: shared corrupt static row assertions on real KvRelEngine.
    let h1 = row1.key().to_handle();
    let h2 = Handle::from_i64(20);
    let upd_handle = row1_upd.key().to_handle();
    let valid_raw = encode_acct_row(
      &shard,
      upd_handle.as_slice(),
      row1_upd.tenant_id,
      &row1_upd.email,
      &row1_upd.tag,
    )?;
    let mut ctxn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    conformance::verify_rel_corrupt_static_row_write(
      &mut ctxn,
      &conformance::CorruptRowTarget {
        table: TBL_ID,
        unique_idx: IDX_EMAIL,
        non_unique_idx: IDX_TAG,
        shard: &shard,
        existing_handle: &h1,
        existing_unique: Datum::Text("b@ex.io"),
        existing_tag: Datum::Text("t2"),
        missing_handle: &h2,
        expected_val: &valid_raw,
      },
    )
    .await
    .map_err(String::from)?;
    ctxn.rollback().await?;

    let tbl = engine.table_handle(TBL_ID)?;
    let bad_handle = Handle::from_i64(77);
    let bad_key = tbl.row_key(&shard, &bad_handle)?;
    let fence = kv.shard_fence(bad_key.as_slice())?;
    let mut raw_kv = kv.begin(None).await?;
    raw_kv.put(bad_key.into_vec(), conformance::CORRUPT_ROW_BYTES.to_vec())?;
    raw_kv.commit(&[fence], None).await?;
    let mut btxn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    conformance::verify_rel_corrupt_existing_row(
      &mut btxn,
      TBL_ID,
      &shard,
      &bad_handle,
      &valid_raw,
    )
    .await
    .map_err(String::from)?;
    btxn.rollback().await?;

    // IF28: real allocator i64::MAX + 1 exhausted leaves watermark unchanged.
    let autoid_kv_key = autoid_key(1, DB_ID.get(), AUTOID_KIND_COLUMN, TBL_ID.get(), 1);
    let autoid_fence = kv.shard_fence(&autoid_kv_key)?;
    let mut seed_kv = kv.begin(None).await?;
    seed_kv.put(autoid_kv_key, i64::MAX.to_be_bytes().to_vec())?;
    seed_kv.commit(&[autoid_fence], None).await?;
    let z = engine.fetch_range(TBL_ID, ColId::new(1), 0).await?;
    assert_eq!((z.start(), z.end(), z.len()), (i64::MAX, i64::MAX, 0));
    assert_eq!(
      engine.fetch_range(TBL_ID, ColId::new(1), 1).await,
      Err(RelErr::AutoIdExhausted)
    );
    assert_eq!(engine.fetch_range(TBL_ID, ColId::new(1), 0).await?, z);
    Ok(())
  }))
}

#[test]
fn sy1_13_bounded_lookup_catalog_indexes_and_durable_autoid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let engine = KvRelEngine::new(kv.clone());
    let mut meta_a = test_table_meta();
    engine.register_table(meta_a.clone());

    // Re-registering the same table_id with a new name and db updates lookup indexes cleanly.
    meta_a.name = "acct_renamed".into();
    let db_2 = DatabaseId::new(20);
    meta_a.db_id = db_2;
    engine.register_table(meta_a);
    assert!(
      RelCatalog::lookup(&engine, DB_ID, "public", "acct")
        .await?
        .is_none()
    );
    assert!(engine.list_table(DB_ID).await?.is_empty());
    let found = RelCatalog::lookup(&engine, db_2, "public", "acct_renamed")
      .await?
      .ok_or("renamed table must be indexed under new db")?;
    assert_eq!(found.table_id, TBL_ID);
    assert_eq!(engine.list_table(db_2).await?.len(), 1);

    // Bounded shard lookup caps handle materialization and reports `has_more`.
    let shard = ShardKey::from_u64(1);
    let mut w = engine
      .begin(TenantId::ROOT, db_2, SCHEMA_ID, TBL_ID)
      .await?;
    for id in 1..=4_i64 {
      let h = Handle::from_i64(id);
      let row = encode_acct_row(
        &shard,
        h.as_slice(),
        1,
        &format!("e{id}@ex.io"),
        "shared-tag",
      )?;
      w.put(
        TBL_ID,
        &shard,
        RowBytes::new(h.as_slice(), &row),
        PutMode::Insert,
      )
      .await?;
    }
    w.commit().await?;

    let r = engine
      .begin(TenantId::ROOT, db_2, SCHEMA_ID, TBL_ID)
      .await?;
    let (zero_hits, zero_more) = r
      .lookup_in_shard_bounded((TBL_ID, IDX_TAG), &shard, &[Datum::Text("shared-tag")], 0)
      .await?;
    assert!(zero_hits.is_empty());
    assert!(zero_more);

    let (page_hits, page_more) = r
      .lookup_in_shard_bounded((TBL_ID, IDX_TAG), &shard, &[Datum::Text("shared-tag")], 2)
      .await?;
    assert_eq!(page_hits.len(), 2);
    assert!(page_more);

    let (all_hits, all_more) = r
      .lookup_in_shard_bounded((TBL_ID, IDX_TAG), &shard, &[Datum::Text("shared-tag")], 4)
      .await?;
    assert_eq!(all_hits.len(), 4);
    assert!(!all_more);
    r.rollback().await?;

    // AutoID watermarks persist durably in KV across fresh KvRelEngine instances.
    let txn1 = engine
      .begin(TenantId::ROOT, db_2, SCHEMA_ID, TBL_ID)
      .await?;
    let r1 = engine.fetch_range(TBL_ID, ColId::new(1), 5).await?;
    assert_eq!((r1.start(), r1.end()), (1, 6));
    txn1.rollback().await?;
    assert_eq!(
      engine.fetch_range(TBL_ID, ColId::new(1), 0).await?.start(),
      r1.end()
    );

    let restarted = KvRelEngine::new(kv);
    let mut restart_meta = test_table_meta();
    restart_meta.db_id = db_2;
    restarted.register_table(restart_meta);
    let r2 = restarted.fetch_range(TBL_ID, ColId::new(1), 4).await?;
    assert_eq!((r2.start(), r2.end()), (6, 10));

    Ok(())
  }))
}
