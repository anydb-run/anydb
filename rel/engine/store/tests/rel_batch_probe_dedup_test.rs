//! Regression tests for batched unique-index probes in `IndexScratch::put`
//! and key deduplication in `SqlTxn::batch_get_slices`.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId as BaseColId, DatabaseId as BaseDbId, OrgId as BaseOrgId, RoleId, SchemaId as BaseSchemaId,
  TableId as BaseTableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta as CatColMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta as CatTableMeta,
};
use anydb_index::Handle as BaseHandle;
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{
  ColumnMeta, Handle, HandleLayout, IndexMeta, PutMode, RelErr, RelIndex, RelTable, RelTxn,
  RowBytes, ShardKey, TableKind, TableMeta,
};
use anydb_spi_type::{
  ColId, DatabaseId, Datum, DeadlineMs, Epoch, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer,
  SqlType, TableId, TenantId,
};
use anydb_store::{
  IsolationLevel, KvRelEngine, KvRelTable, SqlTxn, SqlTxnCfg, TableStore, encode_spi_row,
};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const TBL_ID: TableId = TableId::new(7100);
const IDX_EMAIL: IndexId = IndexId::new(1);
const IDX_CODE: IndexId = IndexId::new(2);
const IDX_SSN: IndexId = IndexId::new(3);
const IDX_TAG: IndexId = IndexId::new(4);

#[derive(Default)]
struct KvProbeStats {
  get_cnt: usize,
  batch_get_calls: Vec<Vec<Vec<u8>>>,
}

#[derive(Clone)]
struct CountingKv {
  inner: MemKvStore,
  stats: Rc<RefCell<KvProbeStats>>,
}

impl CountingKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      stats: Rc::new(RefCell::new(KvProbeStats::default())),
    }
  }

  fn reset(&self) {
    *self.stats.borrow_mut() = KvProbeStats::default();
  }

  fn get_cnt(&self) -> usize {
    self.stats.borrow().get_cnt
  }

  fn batch_calls(&self) -> Vec<Vec<Vec<u8>>> {
    self.stats.borrow().batch_get_calls.clone()
  }
}

struct CountingTxn {
  inner: MemKvTxn,
  stats: Rc<RefCell<KvProbeStats>>,
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.stats.borrow_mut().get_cnt += 1;
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .stats
      .borrow_mut()
      .batch_get_calls
      .push(key_li.iter().map(|k| k.to_vec()).collect());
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

impl KvStore for CountingKv {
  type Txn = CountingTxn;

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
    self.stats.borrow_mut().get_cnt += 1;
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
    self
      .stats
      .borrow_mut()
      .batch_get_calls
      .push(key_li.iter().map(|k| k.to_vec()).collect());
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
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
      stats: Rc::clone(&self.stats),
    })
  }
}

fn multi_unique_table_meta() -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TBL_ID,
    name: "users".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(2)),
    shard_by: vec![ColId::new(1)],
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Uint8),
      ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "email", SqlType::Text),
      ColumnMeta::new(ColId::new(4), "code", SqlType::Text),
      ColumnMeta::new(ColId::new(5), "ssn", SqlType::Text),
      ColumnMeta::new(ColId::new(6), "tag", SqlType::Text),
    ],
    index_li: vec![
      IndexMeta::new(IDX_EMAIL, "idx_email", vec![ColId::new(3)]).with_unique(true),
      IndexMeta::new(IDX_CODE, "idx_code", vec![ColId::new(4)]).with_unique(true),
      IndexMeta::new(IDX_SSN, "idx_ssn", vec![ColId::new(5)]).with_unique(true),
      IndexMeta::new(IDX_TAG, "idx_tag", vec![ColId::new(6)]),
    ],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn encode_user_row(
  tenant: u64,
  id: i64,
  email: Option<&str>,
  code: Option<&str>,
  ssn: Option<&str>,
  tag: &str,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let opt_text = |v: Option<&str>| v.map_or(OwnedDatum::Null, |s| OwnedDatum::Text(s.into()));
  Ok(encode_spi_row(&[
    (ColId::new(1), OwnedDatum::Uint8(tenant)),
    (ColId::new(2), OwnedDatum::Int8(id)),
    (ColId::new(3), opt_text(email)),
    (ColId::new(4), opt_text(code)),
    (ColId::new(5), opt_text(ssn)),
    (ColId::new(6), OwnedDatum::Text(tag.into())),
  ])?)
}

fn row_store_meta() -> CatTableMeta {
  CatTableMeta {
    org_id: BaseOrgId::new(1),
    db_id: BaseDbId::new(2),
    schema_id: BaseSchemaId::new(3),
    table_id: BaseTableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      CatColMeta::new(BaseColId::new(1), "id", SqlType::Int8),
      CatColMeta::new(BaseColId::new(2), "name", SqlType::Text),
    ],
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
fn rel_txn_put_batches_multi_unique_probes_and_fast_paths_no_unique() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = CountingKv::new();
    let meta = multi_unique_table_meta();
    let tbl = KvRelTable::new(meta.clone());
    let engine = KvRelEngine::new(kv.clone());
    engine.register_table(meta.clone());

    let shard = ShardKey::from_u64(1);
    let h1 = Handle::from_i64(1);
    let h2 = Handle::from_i64(2);
    let h3 = Handle::from_i64(3);
    let h4 = Handle::from_i64(4);
    let h5 = Handle::from_i64(5);

    // 1. Multi-unique-index insert issues 1 batched read in deterministic key order.
    let mut txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let r1 = encode_user_row(1, 1, Some("a@x.io"), Some("c1"), Some("s1"), "t1")?;
    kv.reset();
    txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(h1.as_slice(), &r1),
        PutMode::Insert,
      )
      .await?;
    assert_eq!(
      kv.get_cnt(),
      0,
      "multi-unique put must not issue serial gets"
    );
    let expected_keys = vec![
      tbl.row_key(&shard, &h1)?.into_vec(),
      tbl
        .index_key(&shard, IDX_EMAIL, &[Datum::Text("a@x.io")])?
        .into_vec(),
      tbl
        .index_key(&shard, IDX_CODE, &[Datum::Text("c1")])?
        .into_vec(),
      tbl
        .index_key(&shard, IDX_SSN, &[Datum::Text("s1")])?
        .into_vec(),
    ];
    assert_eq!(kv.batch_calls(), vec![expected_keys]);

    // 2. When no unique probes apply (nullable unique columns are NULL), single-get fast path runs.
    let r2 = encode_user_row(1, 2, None, None, None, "t2")?;
    kv.reset();
    txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(h2.as_slice(), &r2),
        PutMode::Insert,
      )
      .await?;
    assert_eq!(
      kv.get_cnt(),
      1,
      "no-probe put must use single get fast path"
    );
    assert!(kv.batch_calls().is_empty());
    txn.commit().await?;

    // 3. Seed row 5, then test single and multi unique-violation detection.
    let mut w5 = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let r5 = encode_user_row(1, 5, Some("e5@x.io"), Some("c5"), Some("s5"), "t5")?;
    w5.put(
      TBL_ID,
      &shard,
      RowBytes::new(h5.as_slice(), &r5),
      PutMode::Insert,
    )
    .await?;
    w5.commit().await?;

    let mut probe_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let r3_dup_code = encode_user_row(1, 3, Some("u3@x.io"), Some("c1"), Some("s3"), "t3")?;
    kv.reset();
    let err = probe_txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(h3.as_slice(), &r3_dup_code),
        PutMode::Insert,
      )
      .await
      .expect_err("duplicate IDX_CODE must fail");
    assert_eq!(err, RelErr::UniqueViolation { index: IDX_CODE });
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(kv.batch_calls().len(), 1);

    // Colliding on both IDX_EMAIL and IDX_SSN reports IDX_EMAIL first in index_li order.
    let r4_dup_both = encode_user_row(1, 4, Some("a@x.io"), Some("c4"), Some("s5"), "t4")?;
    kv.reset();
    let err = probe_txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(h4.as_slice(), &r4_dup_both),
        PutMode::Insert,
      )
      .await
      .expect_err("multi collision must fail deterministically");
    assert_eq!(err, RelErr::UniqueViolation { index: IDX_EMAIL });
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(kv.batch_calls().len(), 1);

    // Update colliding on IDX_CODE fails without deleting row 1's existing index keys.
    let r1_bad_upd = encode_user_row(1, 1, Some("a-upd@x.io"), Some("c5"), Some("s1"), "t1")?;
    kv.reset();
    let err = probe_txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(h1.as_slice(), &r1_bad_upd),
        PutMode::Update,
      )
      .await
      .expect_err("colliding update must fail");
    assert_eq!(err, RelErr::UniqueViolation { index: IDX_CODE });
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(kv.batch_calls().len(), 1);
    probe_txn.rollback().await?;

    // Valid update batches reads, cleans old index entries, and installs new ones.
    let mut upd_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let r1_ok_upd = encode_user_row(1, 1, Some("a2@x.io"), Some("c1-new"), Some("s1-new"), "t1")?;
    kv.reset();
    upd_txn
      .put(
        TBL_ID,
        &shard,
        RowBytes::new(h1.as_slice(), &r1_ok_upd),
        PutMode::Update,
      )
      .await?;
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(kv.batch_calls().len(), 1);
    upd_txn.commit().await?;

    let verify = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    assert!(
      verify
        .lookup(TBL_ID, &shard, IDX_EMAIL, &[Datum::Text("a@x.io")])
        .await?
        .is_empty()
    );
    assert_eq!(
      verify
        .lookup(TBL_ID, &shard, IDX_EMAIL, &[Datum::Text("a2@x.io")])
        .await?,
      vec![h1.clone()]
    );
    assert!(
      verify
        .lookup(TBL_ID, &shard, IDX_CODE, &[Datum::Text("c1")])
        .await?
        .is_empty()
    );
    assert_eq!(
      verify
        .lookup(TBL_ID, &shard, IDX_CODE, &[Datum::Text("c1-new")])
        .await?,
      vec![h1.clone()]
    );
    verify.rollback().await?;

    // 4. `KvRelTable::put_sql` also batches probes through `SqlTxn::batch_get_slices`.
    let mut sql_tbl = KvRelTable::new(meta);
    let mut sql_txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let r6 = encode_user_row(1, 6, Some("e6@x.io"), Some("c6"), Some("s6"), "t6")?;
    let h6 = Handle::from_i64(6);
    kv.reset();
    sql_tbl
      .put_sql(
        &mut sql_txn,
        &shard,
        RowBytes::new(h6.as_slice(), &r6),
        PutMode::Insert,
      )
      .await?;
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(kv.batch_calls().len(), 1);
    assert_eq!(kv.batch_calls()[0].len(), 4);

    let h7 = Handle::from_i64(7);
    let r7_dup = encode_user_row(1, 7, Some("e7@x.io"), Some("c5"), Some("s7"), "t7")?;
    kv.reset();
    let err = sql_tbl
      .put_sql(
        &mut sql_txn,
        &shard,
        RowBytes::new(h7.as_slice(), &r7_dup),
        PutMode::Insert,
      )
      .await
      .expect_err("put_sql must detect unique violation");
    assert_eq!(err, RelErr::UniqueViolation { index: IDX_CODE });
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(kv.batch_calls().len(), 1);
    sql_txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn batch_get_slices_deduplicates_keys_and_aligns_results() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = CountingKv::new();
    let store = TableStore::new(row_store_meta(), BaseColId::new(1))?;
    let k1 = store.row_key(&BaseHandle::Int(1));
    let k2 = store.row_key(&BaseHandle::Int(2));
    let k_flushed = store.row_key(&BaseHandle::Int(3));
    let k_absent = store.row_key(&BaseHandle::Int(4));
    let k_ovl = store.row_key(&BaseHandle::Int(5));
    let k_del = store.row_key(&BaseHandle::Int(6));

    let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed.put(&k1, b"val-1")?;
    seed.put(&k2, b"val-2")?;
    seed.put(&k_flushed, b"val-3-old")?;
    seed.put(&k_del, b"val-del-old")?;
    seed.commit().await?;

    // Serializable: duplicates across committed, absent, overlay, flushed, and tombstone keys.
    let ssi_cfg = SqlTxnCfg::new().with_isolation(IsolationLevel::Serializable);
    let mut txn = SqlTxn::begin(kv.clone(), ssi_cfg).await?;
    txn.put(&k_flushed, b"val-3-flushed")?;
    txn.flush_chunk().await?;
    txn.put(&k_ovl, b"val-5-ovl")?;
    txn.delete(&k_del)?;

    let req: [&[u8]; 13] = [
      &k1, &k2, &k1, &k_absent, &k2, &k_absent, &k_ovl, &k_ovl, &k_flushed, &k_flushed, &k_del,
      &k_del, &k1,
    ];
    kv.reset();
    let got = txn.meter_reads().batch_get_slices(&req).await?;
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(
      kv.batch_calls(),
      vec![vec![k1.clone(), k2.clone(), k_absent.clone()]],
      "each unique missing key must be fetched once in deterministic order"
    );
    let expected = vec![
      Some(b"val-1".to_vec()),
      Some(b"val-2".to_vec()),
      Some(b"val-1".to_vec()),
      None,
      Some(b"val-2".to_vec()),
      None,
      Some(b"val-5-ovl".to_vec()),
      Some(b"val-5-ovl".to_vec()),
      Some(b"val-3-flushed".to_vec()),
      Some(b"val-3-flushed".to_vec()),
      None,
      None,
      Some(b"val-1".to_vec()),
    ];
    assert_eq!(got, expected);

    // Duplicate committed keys charge metered read usage once per unique row.
    let usage = txn.usage_pending();
    let expected_byte = u64::try_from(k1.len() + b"val-1".len() + k2.len() + b"val-2".len())?;
    assert_eq!((usage.read_row_cnt, usage.read_byte), (2, expected_byte));

    // All-overlay duplicate batch and empty batch do not hit KV.
    kv.reset();
    assert_eq!(
      txn.batch_get_slices(&[&k_ovl, &k_ovl]).await?,
      vec![Some(b"val-5-ovl".to_vec()), Some(b"val-5-ovl".to_vec())]
    );
    assert!(txn.batch_get_slices(&[]).await?.is_empty());
    assert_eq!(kv.get_cnt(), 0);
    assert!(kv.batch_calls().is_empty());
    txn.commit().await?;

    // ReadCommitted path also deduplicates keys sent to `KvStore::batch_get`.
    let rc_cfg = SqlTxnCfg::new().with_isolation(IsolationLevel::ReadCommitted);
    let mut rc = SqlTxn::begin(kv.clone(), rc_cfg).await?;
    kv.reset();
    let rc_got = rc
      .batch_get_slices(&[&k2, &k1, &k2, &k_absent, &k1])
      .await?;
    assert_eq!(kv.get_cnt(), 0);
    assert_eq!(
      kv.batch_calls(),
      vec![vec![k2.clone(), k1.clone(), k_absent.clone()]]
    );
    assert_eq!(
      rc_got,
      vec![
        Some(b"val-2".to_vec()),
        Some(b"val-1".to_vec()),
        Some(b"val-2".to_vec()),
        None,
        Some(b"val-1".to_vec()),
      ]
    );
    rc.rollback().await?;
    Ok(())
  }))
}
