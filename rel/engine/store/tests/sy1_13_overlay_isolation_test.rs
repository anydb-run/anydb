//! Regression tests for `SY1_13`:
//! - Concurrent `KvRelTxn` instances sharing the exact same `start_ts` must isolate
//!   uncommitted index reads through their own KV transaction.
//! - Rolling back, dropping, or committing one transaction must never remove or corrupt
//!   another active transaction's overlay at the same `start_ts`.
//! - `KvRelTxn` row reads see uncommitted row writes via `kv_txn` without mirroring row
//!   payloads into an engine-wide write map.
//! - `KvRelCatalogTemplate::instantiate` shares catalog metadata copy-on-write across engines.

use std::{cell::Cell, error::Error, rc::Rc};

use anydb_catalog::{AUTOID_KIND_COLUMN, autoid_key};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_rel::MemRelEngine;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, IndexRange, PutMode, RESOURCE_SCHEMA,
  RelAutoId, RelCatalog, RelIndex, RelRow, RelTxn, ResourceRow, RowBytes, ShardKey, TENANT_SCHEMA,
  TRIGGER_RULE_SCHEMA, TableKind, TableMeta, TriggerRuleRecord, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DeadlineMs, Epoch, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer,
  SqlType, TableId, TenantId,
};
use anydb_store::{KvRelCatalogTemplate, KvRelEngine, encode_spi_row};
use hio::{MockRuntime, spawn_local, yield_now};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};

type TestResult = Result<(), Box<dyn Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const TBL_ID: TableId = TableId::new(6200);
const IDX_EMAIL: IndexId = IndexId::new(1);
const IDX_TAG: IndexId = IndexId::new(2);

fn db_meta() -> DatabaseMeta {
  DatabaseMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    name: "sy1_13".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  }
}

fn table_meta() -> TableMeta {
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
      ColumnMeta::new(ColId::new(4), "tag", SqlType::Text),
    ],
    index_li: vec![
      IndexMeta::new(IDX_EMAIL, "idx_email", vec![ColId::new(3)]).with_unique(true),
      IndexMeta::new(IDX_TAG, "idx_tag", vec![ColId::new(4)]),
    ],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn encode_text_key(val: &str) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut buf = Vec::new();
  try_encode_spi_key_col(&[Datum::Text(val)], &mut buf)?;
  Ok(buf)
}

fn handle_i64(id: i64) -> Handle {
  Handle::from_i64(id)
}

async fn put_row<T: RelTxn>(
  txn: &mut T,
  shard: &ShardKey,
  tenant: u64,
  id: i64,
  cols: (&str, &str),
  mode: PutMode,
) -> TestResult {
  let (email, tag) = cols;
  let row = encode_spi_row(&[
    (ColId::new(1), OwnedDatum::Uint8(tenant)),
    (ColId::new(2), OwnedDatum::Int8(id)),
    (ColId::new(3), OwnedDatum::Text(email.into())),
    (ColId::new(4), OwnedDatum::Text(tag.into())),
  ])?;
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

async fn put_ins<T: RelTxn>(
  txn: &mut T,
  shard: &ShardKey,
  id: i64,
  email: &str,
  tag: &str,
) -> TestResult {
  put_row(txn, shard, 7, id, (email, tag), PutMode::Insert).await
}

async fn lookup_txt<T: RelIndex>(
  txn: &T,
  shard: &ShardKey,
  idx: IndexId,
  val: &str,
) -> Result<Vec<Handle>, Box<dyn Error>> {
  Ok(txn.lookup(TBL_ID, shard, idx, &[Datum::Text(val)]).await?)
}

async fn has_row<T: RelTxn>(txn: &T, shard: &ShardKey, id: i64) -> Result<bool, Box<dyn Error>> {
  Ok(
    txn
      .get(TBL_ID, shard, &handle_i64(id), &[])
      .await?
      .is_some(),
  )
}

async fn check_index<T: RelIndex>(txn: &T, expected: Option<i64>) -> Result<usize, Box<dyn Error>> {
  let shard = ShardKey::from_u64(7);
  let range = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10);
  let handles: Vec<_> = expected.into_iter().map(handle_i64).collect();
  for (idx, key) in [(IDX_EMAIL, "same@ex.io"), (IDX_TAG, "shared")] {
    assert_eq!(
      txn.lookup(TBL_ID, &shard, idx, &[Datum::Text(key)]).await?,
      handles
    );
    assert_eq!(txn.range(TBL_ID, idx, &range).await?, handles);
  }
  Ok(handles.len())
}

async fn check_isolation<T: RelIndex>(
  mut first: T,
  mut sibling: T,
  mut other: T,
  allocator: &impl RelAutoId,
) -> Result<i64, Box<dyn Error>> {
  assert_eq!(first.start_ts(), sibling.start_ts());
  assert_eq!(first.start_ts(), other.start_ts());
  let shard = ShardKey::from_u64(7);
  let cols = ("same@ex.io", "shared");
  put_row(&mut first, &shard, 7, 11, cols, PutMode::Insert).await?;
  check_index(&sibling, None).await?;
  check_index(&other, None).await?;
  put_row(&mut sibling, &shard, 7, 12, cols, PutMode::Insert).await?;
  put_row(&mut other, &shard, 7, 13, cols, PutMode::Insert).await?;
  check_index(&first, Some(11)).await?;
  check_index(&sibling, Some(12)).await?;
  check_index(&other, Some(13)).await?;
  let col = ColId::new(1);
  let slot = allocator.fetch_range(TBL_ID, col, 2).await?;
  first.rollback().await?;
  let next = allocator.fetch_range(TBL_ID, col, 0).await?;
  assert!(next.is_empty());
  assert_eq!(next.start(), slot.end());
  assert_eq!(
    allocator.fetch_range(TBL_ID, col, 3).await?.start(),
    slot.end()
  );
  check_index(&sibling, Some(12)).await?;
  drop(other);
  sibling.commit().await?;
  Ok(slot.end())
}

#[test]
fn if244_if251_identical_snapshots_bind_each_index_to_its_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    macro_rules! verify {
      ($a:expr, $b:expr) => {{
        let (a, b) = ($a, $b);
        a.register_table(table_meta());
        b.register_table(table_meta());
        let ts = HlcTs::new(42, 0);
        a.kv().set_clock(ts);
        let first = a.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
        a.kv().set_clock(ts);
        let sibling = a.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
        b.kv().set_clock(ts);
        let other = b.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
        let alloc_end = check_isolation(first, sibling, other, &a).await?;
        let committed = a.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
        let committed_cnt = check_index(&committed, Some(12)).await?;
        committed.rollback().await?;
        let discarded = b.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
        let discarded_cnt = check_index(&discarded, None).await?;
        discarded.rollback().await?;
        (alloc_end, committed_cnt, discarded_cnt)
      }};
    }
    assert_eq!(
      verify!(
        KvRelEngine::new(MemKvStore::new()),
        KvRelEngine::new(MemKvStore::new())
      ),
      (3, 1, 0)
    );
    assert_eq!(verify!(MemRelEngine::new(), MemRelEngine::new()), (3, 1, 0));
    Ok(())
  }))
}

#[test]
fn sy1_13_same_start_ts_overlays_stay_strictly_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = KvRelEngine::new(MemKvStore::new());
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);

    // 1. Force identical KV snapshots before staging distinct writes.
    engine.kv().set_clock(HlcTs::new(42, 0));
    let mut txn_a = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    engine.kv().set_clock(HlcTs::new(42, 0));
    let mut txn_b = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert_eq!(txn_a.start_ts(), txn_b.start_ts());

    put_ins(&mut txn_a, &shard, 1, "alice@ex.io", "shared").await?;
    put_ins(&mut txn_b, &shard, 2, "bob@ex.io", "shared").await?;

    // Index lookups and range scans only observe each transaction's own uncommitted writes.
    assert_eq!(
      lookup_txt(&txn_a, &shard, IDX_EMAIL, "alice@ex.io").await?,
      vec![handle_i64(1)]
    );
    assert!(
      lookup_txt(&txn_a, &shard, IDX_EMAIL, "bob@ex.io")
        .await?
        .is_empty()
    );
    assert_eq!(
      lookup_txt(&txn_b, &shard, IDX_EMAIL, "bob@ex.io").await?,
      vec![handle_i64(2)]
    );
    assert!(
      lookup_txt(&txn_b, &shard, IDX_EMAIL, "alice@ex.io")
        .await?
        .is_empty()
    );
    assert_eq!(
      lookup_txt(&txn_a, &shard, IDX_TAG, "shared").await?,
      vec![handle_i64(1)]
    );
    assert_eq!(
      lookup_txt(&txn_b, &shard, IDX_TAG, "shared").await?,
      vec![handle_i64(2)]
    );

    let full_email_range = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10);
    assert_eq!(
      RelIndex::range(&txn_a, TBL_ID, IDX_EMAIL, &full_email_range).await?,
      vec![handle_i64(1)]
    );
    assert_eq!(
      RelIndex::range(&txn_b, TBL_ID, IDX_EMAIL, &full_email_range).await?,
      vec![handle_i64(2)]
    );

    // 2. Rolling back `txn_a` must leave `txn_b`'s same-`start_ts` overlay completely intact.
    txn_a.rollback().await?;
    assert_eq!(
      lookup_txt(&txn_b, &shard, IDX_EMAIL, "bob@ex.io").await?,
      vec![handle_i64(2)]
    );
    assert_eq!(
      RelIndex::range(&txn_b, TBL_ID, IDX_EMAIL, &full_email_range).await?,
      vec![handle_i64(2)]
    );
    txn_b.commit().await?;

    // Verify committed visibility: id=2 exists, id=1 was discarded.
    let rtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert!(!has_row(&rtxn, &shard, 1).await?);
    assert!(has_row(&rtxn, &shard, 2).await?);
    rtxn.rollback().await?;

    // 3. Dropping `txn_c` without commit/rollback must not disturb active `txn_d` at the same `start_ts`.
    engine.kv().set_clock(HlcTs::new(52, 0));
    let mut txn_c = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    engine.kv().set_clock(HlcTs::new(52, 0));
    let mut txn_d = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert_eq!(txn_c.start_ts(), txn_d.start_ts());
    put_ins(&mut txn_c, &shard, 3, "carol@ex.io", "t3").await?;
    put_ins(&mut txn_d, &shard, 4, "dave@ex.io", "t4").await?;
    drop(txn_c);
    assert_eq!(
      lookup_txt(&txn_d, &shard, IDX_EMAIL, "dave@ex.io").await?,
      vec![handle_i64(4)]
    );
    txn_d.commit().await?;

    // 4. Committing `txn_e` while `txn_f` stays active at the same `start_ts` preserves `txn_f`'s overlay.
    engine.kv().set_clock(HlcTs::new(62, 0));
    let mut txn_e = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    engine.kv().set_clock(HlcTs::new(62, 0));
    let mut txn_f = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert_eq!(txn_e.start_ts(), txn_f.start_ts());
    put_ins(&mut txn_e, &shard, 5, "erin@ex.io", "t5").await?;
    put_ins(&mut txn_f, &shard, 6, "frank@ex.io", "t6").await?;
    txn_e.commit().await?;

    let frank_bound = encode_text_key("frank@ex.io")?;
    let frank_range = IndexRange::forward(shard.clone(), frank_bound, Vec::new(), 4);
    assert_eq!(
      lookup_txt(&txn_f, &shard, IDX_EMAIL, "frank@ex.io").await?,
      vec![handle_i64(6)]
    );
    assert_eq!(
      RelIndex::range(&txn_f, TBL_ID, IDX_EMAIL, &frank_range).await?,
      vec![handle_i64(6)]
    );

    // Uncommitted row payload reads/deletes go straight through `kv_txn` without overlay payload mirroring.
    put_ins(&mut txn_f, &shard, 7, "grace@ex.io", "t7").await?;
    assert!(has_row(&txn_f, &shard, 7).await?);
    txn_f.delete(TBL_ID, &shard, &handle_i64(7)).await?;
    assert!(!has_row(&txn_f, &shard, 7).await?);
    txn_f.rollback().await?;

    Ok(())
  }))
}

#[test]
fn sy1_13_catalog_template_shares_meta_cow() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let tmpl = KvRelCatalogTemplate::from_static_tables(&[
      (&TENANT_SCHEMA, TENANT_SCHEMA.to_table_meta()),
      (&RESOURCE_SCHEMA, RESOURCE_SCHEMA.to_table_meta()),
    ]);
    let eng_1 = tmpl.instantiate(MemKvStore::new());
    let eng_2 = tmpl.instantiate(MemKvStore::new());

    assert!(eng_1.static_schema(TENANT_SCHEMA.table_id).is_some());
    assert!(eng_2.static_schema(RESOURCE_SCHEMA.table_id).is_some());
    assert!(eng_1.table_handle(TENANT_SCHEMA.table_id).is_ok());
    assert!(eng_2.table_handle(RESOURCE_SCHEMA.table_id).is_ok());

    eng_1.register_database(db_meta());
    eng_1.register_table(table_meta());

    assert!(eng_1.table_meta(DB_ID, TBL_ID).await.is_ok());
    assert!(eng_2.table_meta(DB_ID, TBL_ID).await.is_err());
    Ok(())
  }))
}

#[derive(Default, Clone, Copy)]
struct AutoIdRaceStats {
  yield_gets: usize,
  cas_retries: usize,
  inject_key_locked: bool,
  injected_locked: usize,
}

#[derive(Clone)]
struct YieldingKvStore {
  inner: MemKvStore,
  stats: Rc<Cell<AutoIdRaceStats>>,
}

impl YieldingKvStore {
  fn new(inject_key_locked: bool) -> Self {
    Self {
      inner: MemKvStore::new(),
      stats: Rc::new(Cell::new(AutoIdRaceStats {
        yield_gets: 0,
        cas_retries: 0,
        inject_key_locked,
        injected_locked: 0,
      })),
    }
  }
}

struct YieldingKvTxn {
  inner: MemKvTxn,
  stats: Rc<Cell<AutoIdRaceStats>>,
}

impl KvTxn for YieldingKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    let mut s = self.stats.get();
    s.yield_gets += 1;
    self.stats.set(s);
    // Yield so concurrent `fetch_range` tasks observe the same initial watermark.
    yield_now().await;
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
    let mut s = self.stats.get();
    if s.inject_key_locked {
      s.inject_key_locked = false;
      s.injected_locked += 1;
      s.cas_retries += 1;
      self.stats.set(s);
      self.inner.rollback().await?;
      return Err(KvErr::KeyLocked);
    }
    match self.inner.commit(fence_li, deadline).await {
      Ok(res) => Ok(res),
      Err(err) => {
        if matches!(
          err,
          KvErr::Conflict | KvErr::AlreadyExists | KvErr::KeyNotFound | KvErr::KeyLocked
        ) {
          let mut st = self.stats.get();
          st.cas_retries += 1;
          self.stats.set(st);
        }
        Err(err)
      }
    }
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for YieldingKvStore {
  type Txn = YieldingKvTxn;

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
    Ok(YieldingKvTxn {
      inner: self.inner.begin(deadline).await?,
      stats: Rc::clone(&self.stats),
    })
  }
}

#[test]
fn sy1_13_concurrent_same_ts_commit_rollback_three_rounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);
    let range = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 16);

    for round in 0..3_i64 {
      let engine = KvRelEngine::new(MemKvStore::new());
      engine.register_database(db_meta());
      engine.register_table(table_meta());

      let ts = HlcTs::new(100 + round as u64, 0);
      engine.kv().set_clock(ts);
      let mut txn_commit = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
      engine.kv().set_clock(ts);
      let mut txn_rollback = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
      assert_eq!(txn_commit.start_ts(), txn_rollback.start_ts());

      let keep_id = round * 10 + 1;
      let drop_id = round * 10 + 2;
      let keep_email = format!("keep-{round}@ex.io");
      let drop_email = format!("drop-{round}@ex.io");

      put_ins(&mut txn_commit, &shard, keep_id, &keep_email, "tag-shared").await?;
      put_ins(
        &mut txn_rollback,
        &shard,
        drop_id,
        &drop_email,
        "tag-shared",
      )
      .await?;

      assert_eq!(
        lookup_txt(&txn_commit, &shard, IDX_TAG, "tag-shared").await?,
        vec![handle_i64(keep_id)]
      );
      assert_eq!(
        lookup_txt(&txn_rollback, &shard, IDX_TAG, "tag-shared").await?,
        vec![handle_i64(drop_id)]
      );
      assert!(has_row(&txn_commit, &shard, keep_id).await?);
      assert!(!has_row(&txn_commit, &shard, drop_id).await?);
      assert!(has_row(&txn_rollback, &shard, drop_id).await?);
      assert!(!has_row(&txn_rollback, &shard, keep_id).await?);

      if round % 2 == 0 {
        txn_rollback.rollback().await?;
        assert_eq!(
          RelIndex::range(&txn_commit, TBL_ID, IDX_EMAIL, &range).await?,
          vec![handle_i64(keep_id)]
        );
        assert!(has_row(&txn_commit, &shard, keep_id).await?);
        assert!(!has_row(&txn_commit, &shard, drop_id).await?);
        txn_commit.commit().await?;
      } else {
        txn_commit.commit().await?;
        assert_eq!(
          RelIndex::range(&txn_rollback, TBL_ID, IDX_EMAIL, &range).await?,
          vec![handle_i64(drop_id)]
        );
        assert!(has_row(&txn_rollback, &shard, drop_id).await?);
        assert!(!has_row(&txn_rollback, &shard, keep_id).await?);
        txn_rollback.rollback().await?;
      }

      let verify = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
      assert!(has_row(&verify, &shard, keep_id).await?);
      assert!(!has_row(&verify, &shard, drop_id).await?);
      assert_eq!(
        lookup_txt(&verify, &shard, IDX_EMAIL, &keep_email).await?,
        vec![handle_i64(keep_id)]
      );
      assert!(
        lookup_txt(&verify, &shard, IDX_EMAIL, &drop_email)
          .await?
          .is_empty()
      );
      assert_eq!(
        lookup_txt(&verify, &shard, IDX_TAG, "tag-shared").await?,
        vec![handle_i64(keep_id)]
      );
      verify.rollback().await?;
    }
    Ok(())
  }))
}

#[test]
fn sy1_13_concurrent_notify_autoid_cas_and_key_domain_three_rounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 3 rounds: concurrent notification registration (`ResourceRow` + `TriggerRuleRecord`)
    // > 8 racers contending concurrently to verify CAS retries, `KeyLocked`, `SYS_AUTOID` domain, and uniqueness.
    const RACERS: usize = 12;
    const RULE_BUDGET: u32 = 3;

    for round in 0..3_usize {
      let kv = YieldingKvStore::new(round == 0);
      let engine = KvRelEngine::with_static_tables(
        kv.clone(),
        &[
          (&RESOURCE_SCHEMA, RESOURCE_SCHEMA.to_table_meta()),
          (&TRIGGER_RULE_SCHEMA, TRIGGER_RULE_SCHEMA.to_table_meta()),
        ],
      );

      let mut res_tasks = Vec::with_capacity(RACERS);
      let mut rule_tasks = Vec::with_capacity(RACERS);
      for _ in 0..RACERS {
        let eng_res = engine.clone();
        res_tasks.push(spawn_local(async move {
          eng_res
            .fetch_range(ResourceRow::TABLE, ColId::new(1), 1)
            .await
        }));
        let eng_rule = engine.clone();
        rule_tasks.push(spawn_local(async move {
          eng_rule
            .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), RULE_BUDGET)
            .await
        }));
      }

      let mut seen_res = HashSet::new();
      for task in res_tasks {
        let range = task.await??;
        assert_eq!(range.len(), 1);
        assert!(
          seen_res.insert(range.start()),
          "duplicate resource id in round {round}"
        );
      }
      assert_eq!(seen_res.len(), RACERS);
      let mut res_id_li: Vec<i64> = seen_res.into_iter().collect();
      res_id_li.sort_unstable();
      assert!(
        res_id_li.into_iter().eq(1..=RACERS as i64),
        "round {round} resource ids diverged from deterministic domain"
      );

      let mut seen_rules = HashSet::new();
      for task in rule_tasks {
        let range = task.await??;
        assert_eq!(range.len(), u64::from(RULE_BUDGET));
        for id in range.start()..range.end() {
          assert!(seen_rules.insert(id), "duplicate rule id in round {round}");
        }
      }
      assert_eq!(seen_rules.len(), RACERS * RULE_BUDGET as usize);
      let rule_total = (RACERS * RULE_BUDGET as usize) as i64;
      let mut rule_id_li: Vec<i64> = seen_rules.into_iter().collect();
      rule_id_li.sort_unstable();
      assert!(
        rule_id_li.into_iter().eq(1..=rule_total),
        "round {round} rule ids diverged from deterministic domain"
      );

      let stats = kv.stats.get();
      assert!(stats.yield_gets >= RACERS * 2);
      assert!(
        stats.cas_retries > 0,
        "round {round} must enter CAS retry path under concurrent load"
      );
      assert_eq!(stats.injected_locked, usize::from(round == 0));

      // Verify exact `SYS_AUTOID` key domain watermarks match observed next start.
      let res_wm = engine
        .fetch_range(ResourceRow::TABLE, ColId::new(1), 0)
        .await?;
      let rule_wm = engine
        .fetch_range(TriggerRuleRecord::TABLE, ColId::new(1), 0)
        .await?;
      assert_eq!(res_wm.start(), RACERS as i64 + 1);
      assert_eq!(rule_wm.start(), rule_total + 1);

      let res_key = autoid_key(0, 0, AUTOID_KIND_COLUMN, ResourceRow::TABLE.get(), 1);
      let rule_key = autoid_key(0, 0, AUTOID_KIND_COLUMN, TriggerRuleRecord::TABLE.get(), 1);
      assert_ne!(res_key, rule_key);
      let raw_res = kv
        .get(&res_key, None, None)
        .await?
        .ok_or("missing resource autoid key")?;
      let raw_rule = kv
        .get(&rule_key, None, None)
        .await?
        .ok_or("missing rule autoid key")?;
      assert_eq!(raw_res, res_wm.start().to_be_bytes());
      assert_eq!(raw_rule, rule_wm.start().to_be_bytes());
    }
    Ok(())
  }))
}
