//! Regression tests for `RV26_02` (unique index range bounds, nullable-unique merge,
//! and bounded scan limits) and `RV26_03` (stateless restarted lookup without shard fanout).

use core::cell::Cell;
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, IndexRange, PutMode, RelIndex, RelTxn,
  RowBytes, ShardKey, TableKind, TableMeta,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DeadlineMs, Epoch, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer,
  SqlType, TableId, TenantId,
};
use anydb_store::{KvRelEngine, encode_spi_row, try_encode_spi_key_col};
use hio::MockRuntime;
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
}

impl KvTxn for TelemetryTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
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
    colocation_group: None,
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

#[test]
fn rv26_02_unique_range_bounds_and_nullable_merge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv);
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);
    let mut txn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for (id, email, code) in [
      (1_i64, Some("a@x.io"), Some("c1")),
      (2_i64, Some("b@x.io"), Some("c2")),
      (3_i64, Some("c@x.io"), Some("c3")),
      (4_i64, Some("d@x.io"), None),
      (5_i64, None, Some("c5")),
      (6_i64, None, Some("c6")),
    ] {
      let row = build_row(7, id, email, code, "t")?;
      txn
        .put(
          TBL_ID,
          &shard,
          RowBytes::new(handle_i64(id).as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }
    txn.commit().await?;

    let rtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    let half_open = IndexRange::forward(
      shard.clone(),
      encode_text_key("b@x.io"),
      encode_text_key("d@x.io"),
      16,
    );
    assert_eq!(
      RelIndex::range(&engine, &rtxn, TBL_ID, IDX_EMAIL, &half_open).await?,
      vec![handle_i64(2), handle_i64(3)]
    );

    let open_end = IndexRange::forward(shard.clone(), encode_text_key("b@x.io"), Vec::new(), 16);
    assert_eq!(
      RelIndex::range(&engine, &rtxn, TBL_ID, IDX_EMAIL, &open_end).await?,
      vec![handle_i64(2), handle_i64(3), handle_i64(4)]
    );

    let rev_open = IndexRange::reverse(shard.clone(), encode_text_key("b@x.io"), Vec::new(), 16);
    assert_eq!(
      RelIndex::range(&engine, &rtxn, TBL_ID, IDX_EMAIL, &rev_open).await?,
      vec![handle_i64(4), handle_i64(3), handle_i64(2)]
    );

    let full_email = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 4);
    assert_eq!(
      RelIndex::range(&engine, &rtxn, TBL_ID, IDX_EMAIL, &full_email).await?,
      vec![handle_i64(5), handle_i64(6), handle_i64(1), handle_i64(2)]
    );

    let rev_full_email = IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), 3);
    assert_eq!(
      RelIndex::range(&engine, &rtxn, TBL_ID, IDX_EMAIL, &rev_full_email).await?,
      vec![handle_i64(4), handle_i64(3), handle_i64(2)]
    );

    // `IDX_CODE` has `null_not_distinct = true`: NULL lives under `b'u'` and must appear in range.
    let code_full = IndexRange::forward(shard, Vec::new(), Vec::new(), 10);
    assert_eq!(
      RelIndex::range(&engine, &rtxn, TBL_ID, IDX_CODE, &code_full).await?,
      vec![
        handle_i64(4),
        handle_i64(1),
        handle_i64(2),
        handle_i64(3),
        handle_i64(5),
        handle_i64(6),
      ]
    );
    rtxn.rollback().await?;
    Ok(())
  })
}

#[test]
fn rv26_02_range_limit_bounds_kv_scan_over_ten_thousand_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv.clone());
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(9).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(9);
    let mut wtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for id in 0..10_000_i64 {
      let email = format!("user-{id:05}@ex.io");
      let code = format!("c-{id:05}");
      let row = build_row(9, id, Some(&email), Some(&code), "hot")?;
      wtxn
        .put(
          TBL_ID,
          &shard,
          RowBytes::new(handle_i64(id).as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }
    wtxn.commit().await?;

    let mut rtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    kv.reset();
    let zero_range = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 0);
    assert!(
      RelIndex::range(&engine, &rtxn, TBL_ID, IDX_EMAIL, &zero_range)
        .await?
        .is_empty()
    );
    assert_eq!(kv.stats().scan_cnt, 0);

    kv.reset();
    let bounded_code = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 5);
    let code_hits = RelIndex::range(&engine, &rtxn, TBL_ID, IDX_CODE, &bounded_code).await?;
    assert_eq!(code_hits, (0..5_i64).map(handle_i64).collect::<Vec<_>>());
    let stats = kv.stats();
    assert_eq!(stats.scan_cnt, 1);
    assert_eq!(stats.scanned_rows, 5);
    assert_eq!(stats.max_scan_limit, 5);

    kv.reset();
    let rev_email = IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), 5);
    let email_hits = RelIndex::range(&engine, &rtxn, TBL_ID, IDX_EMAIL, &rev_email).await?;
    assert_eq!(
      email_hits,
      (9_995..10_000_i64)
        .rev()
        .map(handle_i64)
        .collect::<Vec<_>>()
    );
    let stats = kv.stats();
    assert!(stats.max_scan_limit <= 5);
    assert!(stats.scanned_rows <= 5);

    // Stage an uncommitted delete of the smallest key and check overlay merge still returns 5 rows.
    rtxn.delete(TBL_ID, &shard, &handle_i64(0)).await?;
    let after_del = RelIndex::range(&engine, &rtxn, TBL_ID, IDX_CODE, &bounded_code).await?;
    assert_eq!(after_del, (1..6_i64).map(handle_i64).collect::<Vec<_>>());
    rtxn.rollback().await?;
    Ok(())
  })
}

#[test]
fn rv26_03_restarted_lookup_and_paged_non_unique_avoid_fanout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv.clone());
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    // Populate 200 tenants on initial node instance.
    let mut wtxn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    for t in 1..=200_u64 {
      let shard = ShardKey::from_u64(t);
      let email = format!("owner-{t}@ex.io");
      let code = format!("code-{t}");
      let row = build_row(t, t as i64, Some(&email), Some(&code), "dup")?;
      wtxn
        .put(
          TBL_ID,
          &shard,
          RowBytes::new(handle_i64(t as i64).as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }
    wtxn.commit().await?;

    // Also insert 1,100 matching non-unique `tag = "dup"` rows inside tenant 42 to test bounded pagination.
    let mut bulk = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let shard42 = ShardKey::from_u64(42);
    for seq in 10_000..11_100_i64 {
      let email = format!("t42-{seq}@ex.io");
      let code = format!("c42-{seq}");
      let row = build_row(42, seq, Some(&email), Some(&code), "dup")?;
      bulk
        .put(
          TBL_ID,
          &shard42,
          RowBytes::new(handle_i64(seq).as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }
    bulk.commit().await?;

    // Simulate process restart with a fresh engine instance holding empty runtime state.
    let restarted = KvRelEngine::new(kv.clone());
    restarted.register_database(db_meta());
    restarted.register_table(table_meta());

    let tenant42 = TenantId::new(42).ok_or("non-zero tenant")?;
    let rtxn = restarted.begin(tenant42, DB_ID, SCHEMA_ID, TBL_ID).await?;

    kv.reset();
    let email_hits = RelIndex::lookup(
      &restarted,
      &rtxn,
      TBL_ID,
      IDX_EMAIL,
      &[Datum::Text("owner-42@ex.io")],
    )
    .await?;
    assert_eq!(email_hits, vec![handle_i64(42)]);
    assert_eq!(kv.stats().get_cnt, 1);
    assert_eq!(kv.stats().scan_cnt, 0);

    kv.reset();
    let explicit_hits = restarted
      .lookup_in_shard(
        &rtxn,
        TBL_ID,
        &shard42,
        IDX_EMAIL,
        &[Datum::Text("owner-99@ex.io")],
      )
      .await?;
    assert!(explicit_hits.is_empty());
    assert_eq!(kv.stats().get_cnt, 1);

    // Paged non-unique lookup in shard 42 returns 1,101 rows with bounded <= 1,024 scan pages.
    kv.reset();
    let tag_hits = restarted
      .lookup_in_shard(&rtxn, TBL_ID, &shard42, IDX_TAG, &[Datum::Text("dup")])
      .await?;
    assert_eq!(tag_hits.len(), 1_101);
    assert_eq!(kv.stats().scan_cnt, 2);
    assert_eq!(kv.stats().max_scan_limit, 1_024);
    rtxn.rollback().await?;

    // `TenantId::ROOT` can still resolve shard when leading indexed column matches `shard_by`.
    let root_txn = restarted
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    kv.reset();
    let shard_key_hits = RelIndex::lookup(
      &restarted,
      &root_txn,
      TBL_ID,
      IDX_SHARD_TAG,
      &[Datum::Uint8(42), Datum::Text("dup")],
    )
    .await?;
    assert_eq!(shard_key_hits.len(), 1_101);
    assert_eq!(kv.stats().max_scan_limit, 1_024);

    // `TenantId::ROOT` (tenant 1) only inspects shard 1 in 1 KV get without cross-tenant fanout.
    kv.reset();
    let own_root_hits = RelIndex::lookup(
      &restarted,
      &root_txn,
      TBL_ID,
      IDX_EMAIL,
      &[Datum::Text("owner-1@ex.io")],
    )
    .await?;
    assert_eq!(own_root_hits, vec![handle_i64(1)]);
    assert_eq!(kv.stats().get_cnt, 1);
    assert_eq!(kv.stats().scan_cnt, 0);

    kv.reset();
    let cross_tenant_hits = RelIndex::lookup(
      &restarted,
      &root_txn,
      TBL_ID,
      IDX_EMAIL,
      &[Datum::Text("owner-42@ex.io")],
    )
    .await?;
    assert!(cross_tenant_hits.is_empty());
    assert_eq!(kv.stats().get_cnt, 1);
    assert_eq!(kv.stats().scan_cnt, 0);
    root_txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn rv36_04_large_overlay_scan_merged_preserves_order_and_avoids_quadratic_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv);
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);

    // Seed committed rows in target range ("t_01".."t_99") and unique index `IDX_EMAIL`.
    let mut seed = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for (id, tag, email) in [
      (10_i64, "t_01", "u10@ex.io"),
      (20_i64, "t_02", "u20@ex.io"),
      (30_i64, "t_03", "u30@ex.io"),
      (40_i64, "t_04", "u40@ex.io"),
      (50_i64, "t_05", "u50@ex.io"),
    ] {
      let code = format!("c_{id}");
      let row = build_row(7, id, Some(email), Some(&code), tag)?;
      seed
        .put(
          TBL_ID,
          &shard,
          RowBytes::new(handle_i64(id).as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }
    seed.commit().await?;

    // Open a transaction with 10,000+ unrelated overlay entries (2,500 rows x 4+ keys)
    // plus targeted puts, overwrites, and deletes in the scanned range.
    let mut txn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for i in 0..2_500_i64 {
      let bulk_tag = format!("z_bulk_{i:05}");
      let bulk_email = format!("z_bulk_{i:05}@ex.io");
      let bulk_code = format!("c_bulk_{i:05}");
      let row = build_row(
        7,
        100_000 + i,
        Some(&bulk_email),
        Some(&bulk_code),
        &bulk_tag,
      )?;
      txn
        .put(
          TBL_ID,
          &shard,
          RowBytes::new(handle_i64(100_000 + i).as_slice(), &row),
          PutMode::Insert,
        )
        .await?;
    }

    // Delete committed t_02 (20), insert t_01b (15) and t_03b (35),
    // and update committed id=30 email from "u30@ex.io" -> "u30_new@ex.io" while inserting "u30@ex.io" -> 330.
    txn.delete(TBL_ID, &shard, &handle_i64(20)).await?;
    let row15 = build_row(7, 15, Some("u15@ex.io"), Some("c_15"), "t_01b")?;
    txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(handle_i64(15).as_slice(), &row15),
        PutMode::Insert,
      )
      .await?;
    let row35 = build_row(7, 35, Some("u35_b@ex.io"), Some("c_35"), "t_03b")?;
    txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(handle_i64(35).as_slice(), &row35),
        PutMode::Insert,
      )
      .await?;
    let row30_upd = build_row(7, 30, Some("u99_new@ex.io"), Some("c_30"), "t_03")?;
    txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(handle_i64(30).as_slice(), &row30_upd),
        PutMode::Upsert,
      )
      .await?;
    let row330 = build_row(7, 330, Some("u30@ex.io"), Some("c_330"), "a_outside")?;
    txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(handle_i64(330).as_slice(), &row330),
        PutMode::Insert,
      )
      .await?;

    // Verify exact forward, reverse, limit, overwrite, and empty/inverted range semantics.
    let fwd = RelIndex::range(
      &engine,
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_00"),
        end: encode_text_key("t_99"),
        reverse: false,
        limit: 16,
      },
    )
    .await?;
    assert_eq!(
      fwd,
      vec![
        handle_i64(10),
        handle_i64(15),
        handle_i64(30),
        handle_i64(35),
        handle_i64(40),
        handle_i64(50),
      ]
    );

    let fwd_lim = RelIndex::range(
      &engine,
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_00"),
        end: encode_text_key("t_99"),
        reverse: false,
        limit: 2,
      },
    )
    .await?;
    assert_eq!(fwd_lim, vec![handle_i64(10), handle_i64(15)]);

    let rev_lim = RelIndex::range(
      &engine,
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_00"),
        end: encode_text_key("t_99"),
        reverse: true,
        limit: 3,
      },
    )
    .await?;
    assert_eq!(
      rev_lim,
      vec![handle_i64(50), handle_i64(40), handle_i64(35)]
    );

    let email_overwrite = RelIndex::range(
      &engine,
      &txn,
      TBL_ID,
      IDX_EMAIL,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("u25@ex.io"),
        end: encode_text_key("u35@ex.io"),
        reverse: false,
        limit: 8,
      },
    )
    .await?;
    assert_eq!(email_overwrite, vec![handle_i64(330)]);

    // Inverted bounds (start > end) must return Err(InvalidRange) cleanly without BTreeMap::range panicking.
    let inverted = RelIndex::range(
      &engine,
      &txn,
      TBL_ID,
      IDX_TAG,
      &IndexRange {
        shard: shard.clone(),
        start: encode_text_key("t_99"),
        end: encode_text_key("t_00"),
        reverse: false,
        limit: 8,
      },
    )
    .await;
    assert!(inverted.is_err());

    // Measure 1,000 range lookups on unrelated empty/small bands with 10,000 overlay entries.
    let start_key = encode_text_key("t_00");
    let end_key = encode_text_key("t_99");
    let empty_start = encode_text_key("c_00");
    let empty_end = encode_text_key("d_00");
    let started = Instant::now();
    for i in 0..1_000_usize {
      let (s, e, expected_len) = if i % 2 == 0 {
        (start_key.clone(), end_key.clone(), 6)
      } else {
        (empty_start.clone(), empty_end.clone(), 0)
      };
      let res = RelIndex::range(
        &engine,
        &txn,
        TBL_ID,
        IDX_TAG,
        &IndexRange {
          shard: shard.clone(),
          start: s,
          end: e,
          reverse: i % 4 == 0,
          limit: 16,
        },
      )
      .await?;
      assert_eq!(res.len(), expected_len);
    }
    let elapsed = started.elapsed();
    assert!(
      elapsed < Duration::from_millis(500),
      "1,000 range scans with 10,000 unrelated overlay entries degraded to {elapsed:?}"
    );
    txn.rollback().await?;
    Ok(())
  })
}
