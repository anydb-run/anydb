//! Covering index scan execution tests: zero base-table reads, `r5s2` overlay merge,
//! duplicate keys across pages, reverse, residual, limit/reset and SSI epoch tracking.

use core::{future::Future, num::NonZeroU32};
use std::{cell::Cell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  ExecContext, ExecutorMeta, IndexLookUpExec, PhysExec, Predicate, Result as ExecResult,
  ScalarExpr, ScanExec,
};
use anydb_index::{Handle, LOCAL_INCLUDE_TAG, index_prefix};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{CommitRes, KvBatch, KvResult, ScanStatus, ShardFence, VersionedVal};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_plan::opt::index::{CoveringCheck, build_covering_scan_plan};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore};
use anydb_tuple::{KeyDatum, encode_key, encode_value};
use hio::MockRuntime;
use hio_sync::Mutex;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct ReadCounter {
  base_get_key_cnt: Cell<usize>,
  base_scan_cnt: Cell<usize>,
  index_scan_cnt: Cell<usize>,
}

impl ReadCounter {
  fn reset(&self) {
    self.base_get_key_cnt.set(0);
    self.base_scan_cnt.set(0);
    self.index_scan_cnt.set(0);
  }
}

fn is_index_key(key: &[u8]) -> bool {
  key.windows(2).any(|win| win == b"_i")
}

fn is_base_key(key: &[u8]) -> bool {
  key.windows(2).any(|win| win == b"_r") && !is_index_key(key)
}

struct CountingTxn {
  inner: ScopedMemKvTxn,
  counter: Rc<ReadCounter>,
}

impl anydb_spi_kv::KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Option<Vec<u8>>> {
    if is_base_key(key) {
      self
        .counter
        .base_get_key_cnt
        .set(self.counter.base_get_key_cnt.get().saturating_add(1));
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<Option<Vec<u8>>>> {
    let base_cnt = key_li.iter().filter(|key| is_base_key(key)).count();
    self
      .counter
      .base_get_key_cnt
      .set(self.counter.base_get_key_cnt.get().saturating_add(base_cnt));
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(
    &self,
    range: &anydb_spi_kv::KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<anydb_spi_kv::KvPair>> {
    if is_index_key(&range.start) {
      self
        .counter
        .index_scan_cnt
        .set(self.counter.index_scan_cnt.get().saturating_add(1));
    } else if is_base_key(&range.start) {
      self
        .counter
        .base_scan_cnt
        .set(self.counter.base_scan_cnt.get().saturating_add(1));
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &anydb_spi_kv::KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<ScanStatus> {
    if is_index_key(&range.start) {
      self
        .counter
        .index_scan_cnt
        .set(self.counter.index_scan_cnt.get().saturating_add(1));
    } else if is_base_key(&range.start) {
      self
        .counter
        .base_scan_cnt
        .set(self.counter.base_scan_cnt.get().saturating_add(1));
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> anydb_spi_kv::KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(
    &mut self,
    key: Vec<u8>,
    val: Vec<u8>,
    cond: anydb_spi_kv::WriteCond,
  ) -> anydb_spi_kv::KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> anydb_spi_kv::KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(
    &mut self,
    key: Vec<u8>,
    cond: anydb_spi_kv::WriteCond,
  ) -> anydb_spi_kv::KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: anydb_spi_kv::LockMode,
    wait: anydb_spi_kv::LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fence_li, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

#[derive(Clone)]
struct CountingStore {
  inner: ScopedMemKvStore,
  counter: Rc<ReadCounter>,
}

impl anydb_spi_kv::KvStore for CountingStore {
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
  ) -> anydb_spi_kv::KvResult<Option<Vec<u8>>> {
    if is_base_key(key) {
      self
        .counter
        .base_get_key_cnt
        .set(self.counter.base_get_key_cnt.get().saturating_add(1));
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Option<VersionedVal>> {
    if is_base_key(key) {
      self
        .counter
        .base_get_key_cnt
        .set(self.counter.base_get_key_cnt.get().saturating_add(1));
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<Option<Vec<u8>>>> {
    let base_cnt = key_li.iter().filter(|key| is_base_key(key)).count();
    self
      .counter
      .base_get_key_cnt
      .set(self.counter.base_get_key_cnt.get().saturating_add(base_cnt));
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &anydb_spi_kv::KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<Vec<anydb_spi_kv::KvPair>> {
    if is_index_key(&range.start) {
      self
        .counter
        .index_scan_cnt
        .set(self.counter.index_scan_cnt.get().saturating_add(1));
    } else if is_base_key(&range.start) {
      self
        .counter
        .base_scan_cnt
        .set(self.counter.base_scan_cnt.get().saturating_add(1));
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &anydb_spi_kv::KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> anydb_spi_kv::KvResult<ScanStatus> {
    if is_index_key(&range.start) {
      self
        .counter
        .index_scan_cnt
        .set(self.counter.index_scan_cnt.get().saturating_add(1));
    } else if is_base_key(&range.start) {
      self
        .counter
        .base_scan_cnt
        .set(self.counter.base_scan_cnt.get().saturating_add(1));
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[anydb_spi_kv::WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> anydb_spi_kv::KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingTxn {
      inner,
      counter: Rc::clone(&self.counter),
    })
  }
}

fn table_meta(include_col_li: Vec<ColId>) -> TableMeta {
  let mut idx = IndexMeta::new(
    IndexId::new(1),
    "idx_k",
    FIRST_USER_OID + 2,
    vec![ColId::new(2)],
  );
  idx.include_col_li = include_col_li;
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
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
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "k", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "x", SqlType::Int4),
      ColumnMeta::new(ColId::new(4), "body", SqlType::Text),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "t_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![idx],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(
  cluster: &MockKvCluster,
  counter: &Rc<ReadCounter>,
) -> Result<SqlTxn<CountingStore>, Box<dyn error::Error>> {
  let store = CountingStore {
    inner: cluster.scoped_by_name("anydb")?,
    counter: Rc::clone(counter),
  };
  let mut txn = SqlTxn::begin(store, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn collect_rows(exec: &mut PhysExec<CountingStore>) -> ExecResult<Vec<Vec<OwnedDatum>>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, CountingStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn local_covering_scan_reads_zero_base_rows_across_sizes_and_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let counter = Rc::new(ReadCounter::default());
    let meta = table_meta(vec![ColId::new(3)]);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut txn = begin(&cluster, &counter).await?;
    for id in 0..257_i64 {
      // Duplicate keys span multiple index pages (`k = id / 4`).
      let k = id / 4;
      let x = i32::try_from(id * 10)?;
      let body = format!("payload-{id:04}");
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Int8(k)),
          (ColId::new(3), OwnedDatum::Int4(x)),
          (ColId::new(4), OwnedDatum::Text(body.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let idx = meta.index_li[0].clone();
    let reader = Rc::new(Mutex::new(begin(&cluster, &counter).await?));

    // 1. Key-only projection -> zero base reads.
    counter.reset();
    let key_proj = vec![ColId::new(2)];
    let key_cov = build_covering_scan_plan(&CoveringCheck {
      table: &meta,
      index: &idx,
      projection_li: &key_proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("expected key-only covering plan")?;
    let mut exec_key = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&reader),
        idx.clone(),
        key_proj,
        vec![SqlType::Int8],
      )?
      .with_covering(key_cov),
    )));
    assert_eq!(exec_key.name(), "IndexOnly");
    let rows_key = collect_rows(&mut exec_key).await?;
    assert_eq!(rows_key.len(), 257);
    assert_eq!(counter.base_get_key_cnt.get(), 0);
    assert_eq!(counter.base_scan_cnt.get(), 0);

    // 2. Key + Include + reverse + residual + limit + reset -> zero base reads.
    counter.reset();
    let cov_proj = vec![ColId::new(2), ColId::new(3)];
    let cov_plan = build_covering_scan_plan(&CoveringCheck {
      table: &meta,
      index: &idx,
      projection_li: &cov_proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("expected covering plan")?;
    let mut exec_cov = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&reader),
        idx.clone(),
        cov_proj,
        vec![SqlType::Int8, SqlType::Int4],
      )?
      .with_reverse(true)
      .with_residual(Predicate::Eq(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(64)),
      ))
      .with_limit(1)
      .with_covering(cov_plan),
    )));
    let rows_cov = collect_rows(&mut exec_cov).await?;
    assert_eq!(
      rows_cov,
      vec![vec![OwnedDatum::Int8(64), OwnedDatum::Int4(2560)]]
    );
    exec_cov.reset()?;
    let rows_cov_reopen = collect_rows(&mut exec_cov).await?;
    assert_eq!(rows_cov_reopen, rows_cov);
    assert_eq!(counter.base_get_key_cnt.get(), 0);
    assert_eq!(counter.base_scan_cnt.get(), 0);

    // 3. Non-covering projection (`body`) -> falls back to base-table lookup.
    counter.reset();
    let full_proj = vec![ColId::new(2), ColId::new(3), ColId::new(4)];
    assert!(
      build_covering_scan_plan(&CoveringCheck {
        table: &meta,
        index: &idx,
        projection_li: &full_proj,
        used_slot_li: None,
        sys_col_li: &[],
        has_lock: false,
      })
      .is_none()
    );
    let mut exec_lookup = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        store,
        reader,
        idx,
        full_proj,
        vec![SqlType::Int8, SqlType::Int4, SqlType::Text],
      )?
      .with_limit(5),
    )));
    assert_eq!(exec_lookup.name(), "IndexLookUp");
    let rows_lookup = collect_rows(&mut exec_lookup).await?;
    assert_eq!(rows_lookup.len(), 5);
    assert!(counter.base_get_key_cnt.get() > 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn covering_scan_merges_overlay_without_base_lookup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let counter = Rc::new(ReadCounter::default());
    let meta = table_meta(Vec::new());
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut writer = begin(&cluster, &counter).await?;
    for id in 1..=10_i64 {
      let k = id * 10;
      store.insert(
        &mut writer,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Int8(k)),
          (ColId::new(3), OwnedDatum::Int4(1)),
          (ColId::new(4), OwnedDatum::Text("b".into())),
        ],
      )?;
    }
    writer.commit().await?;

    let reader = Rc::new(Mutex::new(begin(&cluster, &counter).await?));
    let proj = vec![ColId::new(2)];
    let cov_plan = build_covering_scan_plan(&CoveringCheck {
      table: &meta,
      index: &idx,
      projection_li: &proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("covering plan")?;
    let clean_exec = IndexLookUpExec::from_index(
      TableStore::new(meta.clone(), ColId::new(1))?,
      reader,
      idx.clone(),
      proj.clone(),
      vec![SqlType::Int8],
    )?
    .with_covering(cov_plan.clone());
    counter.reset();
    let mut phys_clean = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(clean_exec)));
    let clean_rows = collect_rows(&mut phys_clean).await?;
    assert_eq!(clean_rows.len(), 10);
    assert_eq!(counter.base_get_key_cnt.get(), 0);
    assert!(counter.index_scan_cnt.get() > 0);

    // Transaction with local writes/deletes merges in order with zero base reads.
    let mut txn = begin(&cluster, &counter).await?;
    store
      .update(
        &mut txn,
        &Handle::Int(2),
        &[
          (ColId::new(1), OwnedDatum::Int8(2)),
          (ColId::new(2), OwnedDatum::Int8(105)),
          (ColId::new(3), OwnedDatum::Int4(1)),
          (ColId::new(4), OwnedDatum::Text("b".into())),
        ],
      )
      .await?;
    assert!(store.delete(&mut txn, &Handle::Int(5)).await?);
    store.insert(
      &mut txn,
      &Handle::Int(11),
      &[
        (ColId::new(1), OwnedDatum::Int8(11)),
        (ColId::new(2), OwnedDatum::Int8(55)),
        (ColId::new(3), OwnedDatum::Int4(1)),
        (ColId::new(4), OwnedDatum::Text("b".into())),
      ],
    )?;

    counter.reset();
    let mut merge_exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        store,
        Rc::new(Mutex::new(txn)),
        idx,
        proj,
        vec![SqlType::Int8],
      )?
      .with_covering(cov_plan),
    )));
    let got: Vec<i64> = collect_rows(&mut merge_exec)
      .await?
      .into_iter()
      .filter_map(|row| match row.first() {
        Some(OwnedDatum::Int8(v)) => Some(*v),
        _ => None,
      })
      .collect();
    assert_eq!(got, vec![10, 30, 40, 55, 60, 70, 80, 90, 100, 105]);
    assert_eq!(counter.base_get_key_cnt.get(), 0);
    assert_eq!(counter.base_scan_cnt.get(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn empty_serializable_covering_scan_tracks_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let counter = Rc::new(ReadCounter::default());
    let meta = table_meta(Vec::new());
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let serial = || {
      SqlTxnCfg::new()
        .optimistic()
        .with_isolation(IsolationLevel::Serializable)
    };
    let reader = SqlTxn::begin(
      CountingStore {
        inner: cluster.scoped_by_name("anydb")?,
        counter: Rc::clone(&counter),
      },
      serial(),
    )
    .await?;
    let reader_rc = Rc::new(Mutex::new(reader));
    let proj = vec![ColId::new(2)];
    let cov_plan = build_covering_scan_plan(&CoveringCheck {
      table: &meta,
      index: &idx,
      projection_li: &proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("covering plan")?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
      IndexLookUpExec::from_index(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&reader_rc),
        idx,
        proj,
        vec![SqlType::Int8],
      )?
      .with_covering(cov_plan),
    )));
    assert!(collect_rows(&mut exec).await?.is_empty());

    let mut writer = SqlTxn::begin(
      CountingStore {
        inner: cluster.scoped_by_name("anydb")?,
        counter,
      },
      serial(),
    )
    .await?;
    writer.set_write_xid(FIRST_NORMAL_TXID)?;
    store.insert(
      &mut writer,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Int8(7)),
        (ColId::new(3), OwnedDatum::Int4(1)),
        (ColId::new(4), OwnedDatum::Text("x".into())),
      ],
    )?;
    writer.commit().await?;

    let err = reader_rc
      .lock()
      .await
      .commit()
      .await
      .err()
      .ok_or("expected serialization conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn covering_scan_rejects_out_of_range_date_and_bool() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let counter = Rc::new(ReadCounter::default());
    let mut meta = table_meta(vec![ColId::new(3)]);
    meta.column_li[1] = ColumnMeta::new(ColId::new(2), "k", SqlType::Bool);
    meta.column_li[2] = ColumnMeta::new(ColId::new(3), "x", SqlType::Date);
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let proj = vec![ColId::new(2), ColId::new(3)];
    let cov_plan = build_covering_scan_plan(&CoveringCheck {
      table: &meta,
      index: &idx,
      projection_li: &proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("covering plan")?;

    let put_raw =
      |txn: &mut SqlTxn<CountingStore>, id: i64, bool_wire: i64, date_wire: i64| -> TestResult {
        let mut col_raw = Vec::new();
        encode_key(&KeyDatum::Int(bool_wire), &mut col_raw)?;
        let mut tail = Vec::new();
        Handle::Int(id).write_index_tail(&mut tail);
        let mut key = index_prefix(meta.phys_table_id, idx.index_id)?;
        key.extend_from_slice(&col_raw);
        key.extend_from_slice(&tail);
        let mut val = vec![LOCAL_INCLUDE_TAG];
        encode_value(&KeyDatum::Int(date_wire), &mut val)?;
        txn.put(&key, &val)?;
        Ok(())
      };
    let scan_once = |txn: SqlTxn<CountingStore>| {
      let meta = meta.clone();
      let idx = idx.clone();
      let proj = proj.clone();
      let cov_plan = cov_plan.clone();
      async move {
        let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
          IndexLookUpExec::from_index(
            TableStore::new(meta, ColId::new(1))?,
            Rc::new(Mutex::new(txn)),
            idx,
            proj,
            vec![SqlType::Bool, SqlType::Date],
          )?
          .with_covering(cov_plan),
        )));
        collect_rows(&mut exec).await
      }
    };

    // Valid round-trip for bool (0, 1) and date (extremes + interior).
    let mut writer = begin(&cluster, &counter).await?;
    let valid_date_li = [i32::MIN, i32::MIN + 1, 0, i32::MAX - 1, i32::MAX];
    for (i, &day) in valid_date_li.iter().enumerate() {
      let id = i64::try_from(i)?;
      let flag = i % 2 == 1;
      store.insert(
        &mut writer,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Bool(flag)),
          (ColId::new(3), OwnedDatum::Date(day)),
          (ColId::new(4), OwnedDatum::Text("ok".into())),
        ],
      )?;
    }
    writer.commit().await?;
    let got = scan_once(begin(&cluster, &counter).await?).await?;
    assert_eq!(got.len(), valid_date_li.len());

    // Invalid date wires on a covering INCLUDE column must be rejected.
    let bad_date_li = [
      i64::from(i32::MIN),
      i64::from(i32::MAX),
      i64::from(i32::MIN) - 1,
      i64::from(i32::MAX) + 1,
      i64::MIN + 1,
      i64::MAX - 1,
    ];
    for (i, &bad) in bad_date_li.iter().enumerate() {
      let c = MockKvCluster::new();
      let mut txn = begin(&c, &counter).await?;
      put_raw(&mut txn, i64::try_from(i)? + 100, 0, bad)?;
      assert!(scan_once(txn).await.is_err(), "date wire {bad}");
    }

    // Invalid bool wires on a covering key column must be rejected.
    for (i, &bad) in [-1_i64, 2, i64::MIN, i64::MAX].iter().enumerate() {
      let c = MockKvCluster::new();
      let mut txn = begin(&c, &counter).await?;
      put_raw(&mut txn, i64::try_from(i)? + 200, bad, 0)?;
      assert!(scan_once(txn).await.is_err(), "bool wire {bad}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
