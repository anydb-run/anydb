//! Regression tests for `SY1_13`:
//! - Concurrent `KvRelTxn` instances sharing the exact same `start_ts` must isolate
//!   uncommitted index overlays by monotonic `txn_id` rather than colliding on `start_ts`.
//! - Rolling back, dropping, or committing one transaction must never remove or corrupt
//!   another active transaction's overlay at the same `start_ts`.
//! - `KvRelTxn` row reads see uncommitted row writes via `kv_txn` without mirroring row
//!   payloads into `overlay_map`.
//! - `KvRelCatalogTemplate::instantiate` shares catalog metadata copy-on-write across engines.

use std::error::Error;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, Handle, HandleLayout, IndexMeta, IndexRange, PutMode, RESOURCE_SCHEMA,
  RelCatalog, RelIndex, RelTxn, RowBytes, ShardKey, TENANT_SCHEMA, TableKind, TableMeta,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DeadlineMs, Epoch, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer,
  SqlType, TableId, TenantId,
};
use anydb_store::{KvRelCatalogTemplate, KvRelEngine, encode_spi_row, try_encode_spi_key_col};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const TBL_ID: TableId = TableId::new(6200);
const IDX_EMAIL: IndexId = IndexId::new(1);
const IDX_TAG: IndexId = IndexId::new(2);

/// Wrapper around [`MemKvStore`] forcing every [`KvTxn::start_ts`] to return the exact
/// same timestamp so concurrent transactions deterministically share `start_ts`.
#[derive(Clone)]
struct FixedStartTsKv {
  inner: MemKvStore,
  fixed_ts: HlcTs,
}

impl FixedStartTsKv {
  fn new(fixed_ts: HlcTs) -> Self {
    Self {
      inner: MemKvStore::new(),
      fixed_ts,
    }
  }
}

struct FixedStartTsTxn {
  inner: MemKvTxn,
  fixed_ts: HlcTs,
}

impl KvTxn for FixedStartTsTxn {
  fn start_ts(&self) -> HlcTs {
    self.fixed_ts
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

impl KvStore for FixedStartTsKv {
  type Txn = FixedStartTsTxn;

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
    let inner = self.inner.begin(deadline).await?;
    Ok(FixedStartTsTxn {
      inner,
      fixed_ts: self.fixed_ts,
    })
  }
}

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

#[test]
fn sy1_13_same_start_ts_overlays_stay_strictly_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = KvRelEngine::new(FixedStartTsKv::new(HlcTs::new(42, 0)));
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);

    // 1. Two concurrent transactions share identical `start_ts` yet receive distinct `txn_id`s.
    let mut txn_a = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    let mut txn_b = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert_eq!(txn_a.start_ts(), txn_b.start_ts());
    assert_ne!(txn_a.txn_id(), txn_b.txn_id());

    put_row(
      &mut txn_a,
      &shard,
      7,
      1,
      ("alice@ex.io", "shared"),
      PutMode::Insert,
    )
    .await?;
    put_row(
      &mut txn_b,
      &shard,
      7,
      2,
      ("bob@ex.io", "shared"),
      PutMode::Insert,
    )
    .await?;

    // Index lookups and range scans only observe each transaction's own uncommitted writes.
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &txn_a,
        TBL_ID,
        &shard,
        IDX_EMAIL,
        &[Datum::Text("alice@ex.io")]
      )
      .await?,
      vec![handle_i64(1)]
    );
    assert!(
      RelIndex::lookup(
        &engine,
        &txn_a,
        TBL_ID,
        &shard,
        IDX_EMAIL,
        &[Datum::Text("bob@ex.io")]
      )
      .await?
      .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &txn_b,
        TBL_ID,
        &shard,
        IDX_EMAIL,
        &[Datum::Text("bob@ex.io")]
      )
      .await?,
      vec![handle_i64(2)]
    );
    assert!(
      RelIndex::lookup(
        &engine,
        &txn_b,
        TBL_ID,
        &shard,
        IDX_EMAIL,
        &[Datum::Text("alice@ex.io")]
      )
      .await?
      .is_empty()
    );
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &txn_a,
        TBL_ID,
        &shard,
        IDX_TAG,
        &[Datum::Text("shared")]
      )
      .await?,
      vec![handle_i64(1)]
    );
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &txn_b,
        TBL_ID,
        &shard,
        IDX_TAG,
        &[Datum::Text("shared")]
      )
      .await?,
      vec![handle_i64(2)]
    );

    let full_email_range = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 10);
    assert_eq!(
      RelIndex::range(&engine, &txn_a, TBL_ID, IDX_EMAIL, &full_email_range).await?,
      vec![handle_i64(1)]
    );
    assert_eq!(
      RelIndex::range(&engine, &txn_b, TBL_ID, IDX_EMAIL, &full_email_range).await?,
      vec![handle_i64(2)]
    );

    // 2. Rolling back `txn_a` must leave `txn_b`'s same-`start_ts` overlay completely intact.
    txn_a.rollback().await?;
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &txn_b,
        TBL_ID,
        &shard,
        IDX_EMAIL,
        &[Datum::Text("bob@ex.io")]
      )
      .await?,
      vec![handle_i64(2)]
    );
    assert_eq!(
      RelIndex::range(&engine, &txn_b, TBL_ID, IDX_EMAIL, &full_email_range).await?,
      vec![handle_i64(2)]
    );
    txn_b.commit().await?;

    // Verify committed visibility: id=2 exists, id=1 was discarded.
    let rtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert!(
      rtxn
        .get(TBL_ID, &shard, &handle_i64(1), &[])
        .await?
        .is_none()
    );
    assert!(
      rtxn
        .get(TBL_ID, &shard, &handle_i64(2), &[])
        .await?
        .is_some()
    );
    rtxn.rollback().await?;

    // 3. Dropping `txn_c` without commit/rollback must not disturb active `txn_d` at the same `start_ts`.
    let mut txn_c = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    let mut txn_d = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert_eq!(txn_c.start_ts(), txn_d.start_ts());
    put_row(
      &mut txn_c,
      &shard,
      7,
      3,
      ("carol@ex.io", "t3"),
      PutMode::Insert,
    )
    .await?;
    put_row(
      &mut txn_d,
      &shard,
      7,
      4,
      ("dave@ex.io", "t4"),
      PutMode::Insert,
    )
    .await?;
    drop(txn_c);
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &txn_d,
        TBL_ID,
        &shard,
        IDX_EMAIL,
        &[Datum::Text("dave@ex.io")]
      )
      .await?,
      vec![handle_i64(4)]
    );
    txn_d.commit().await?;

    // 4. Committing `txn_e` while `txn_f` stays active at the same `start_ts` preserves `txn_f`'s overlay.
    let mut txn_e = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    let mut txn_f = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    assert_eq!(txn_e.start_ts(), txn_f.start_ts());
    put_row(
      &mut txn_e,
      &shard,
      7,
      5,
      ("erin@ex.io", "t5"),
      PutMode::Insert,
    )
    .await?;
    put_row(
      &mut txn_f,
      &shard,
      7,
      6,
      ("frank@ex.io", "t6"),
      PutMode::Insert,
    )
    .await?;
    txn_e.commit().await?;

    let frank_bound = encode_text_key("frank@ex.io")?;
    let frank_range = IndexRange::forward(shard.clone(), frank_bound, Vec::new(), 4);
    assert_eq!(
      RelIndex::lookup(
        &engine,
        &txn_f,
        TBL_ID,
        &shard,
        IDX_EMAIL,
        &[Datum::Text("frank@ex.io")]
      )
      .await?,
      vec![handle_i64(6)]
    );
    assert_eq!(
      RelIndex::range(&engine, &txn_f, TBL_ID, IDX_EMAIL, &frank_range).await?,
      vec![handle_i64(6)]
    );

    // Uncommitted row payload reads/deletes go straight through `kv_txn` without overlay payload mirroring.
    put_row(
      &mut txn_f,
      &shard,
      7,
      7,
      ("grace@ex.io", "t7"),
      PutMode::Insert,
    )
    .await?;
    assert!(
      txn_f
        .get(TBL_ID, &shard, &handle_i64(7), &[])
        .await?
        .is_some()
    );
    txn_f.delete(TBL_ID, &shard, &handle_i64(7)).await?;
    assert!(
      txn_f
        .get(TBL_ID, &shard, &handle_i64(7), &[])
        .await?
        .is_none()
    );
    txn_f.rollback().await?;

    Ok(())
  })
}

#[test]
fn sy1_13_catalog_template_shares_meta_cow() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })
}
