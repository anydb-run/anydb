//! Targeted tests for `r22p7` (probe-side `TableScanExec` runtime filter
//! pushdown) and `r22p8` (synchronous pure-column `HashJoinExec` probe fast
//! path with direct integer hashing and buffered row emission).

use core::future::Future;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hlc_clock::HlcTs;

use super::*;

pub(super) struct RecordingTxn {
  inner: ScopedMemKvTxn,
  scan_cnt: Rc<RefCell<usize>>,
}

impl KvTxn for RecordingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, deadline)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    *self.scan_cnt.borrow_mut() += 1;
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    *self.scan_cnt.borrow_mut() += 1;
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

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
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
pub(super) struct RecordingKvStore {
  inner: ScopedMemKvStore,
  pub(super) scan_cnt: Rc<RefCell<usize>>,
}

impl RecordingKvStore {
  pub(super) fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      scan_cnt: Rc::new(RefCell::new(0)),
    }
  }
}

impl KvStore for RecordingKvStore {
  type Txn = RecordingTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, read_ts, deadline)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    *self.scan_cnt.borrow_mut() += 1;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    *self.scan_cnt.borrow_mut() += 1;
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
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

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(RecordingTxn {
      inner,
      scan_cnt: Rc::clone(&self.scan_cnt),
    })
  }
}

pub(super) fn rf_meta(phys_table_id: i64, col_li: Vec<ColumnMeta>) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "rf_probe".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: col_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

pub(super) fn rec_ctx() -> ExecContext<PgDialect, NoSysView, RecordingKvStore> {
  ExecContext::new_in(TimeoutBudget::empty())
}

pub(super) fn rec_values(
  ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
) -> Box<PhysExec<RecordingKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect_rec(exec: &mut PhysExec<RecordingKvStore>) -> Result<Vec<DataRow>, Error> {
  let mut ctx = rec_ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn sort_rows(rows: &mut [DataRow]) {
  rows.sort_by(|left, right| {
    for (a, b) in left.iter().zip(right) {
      let ord = cmp_datum(a, b);
      if ord != Ordering::Equal {
        return ord;
      }
    }
    left.len().cmp(&right.len())
  });
}

async fn seed_two_col(
  cluster: &MockKvCluster,
  meta: TableMeta,
  rows: impl IntoIterator<Item = (i64, OwnedDatum, OwnedDatum)>,
) -> Result<TableStore, Box<dyn error::Error>> {
  let store = TableStore::new(meta, ColId::new(1))?;
  let kv = cluster.scoped_by_name("anydb")?;
  let mut txn = SqlTxn::begin(kv, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for (handle_id, c1, c2) in rows {
    store.insert(
      &mut txn,
      &Handle::Int(handle_id),
      &[(ColId::new(1), c1), (ColId::new(2), c2)],
    )?;
  }
  txn.commit().await?;
  Ok(store)
}

async fn seed_one_col(
  cluster: &MockKvCluster,
  meta: TableMeta,
  rows: impl IntoIterator<Item = (i64, OwnedDatum)>,
) -> Result<TableStore, Box<dyn error::Error>> {
  let store = TableStore::new(meta, ColId::new(1))?;
  let kv = cluster.scoped_by_name("anydb")?;
  let mut txn = SqlTxn::begin(kv, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  for (handle_id, c1) in rows {
    store.insert(&mut txn, &Handle::Int(handle_id), &[(ColId::new(1), c1)])?;
  }
  txn.commit().await?;
  Ok(store)
}

fn clone_store(store: &TableStore) -> Result<TableStore, Error> {
  TableStore::new(store.meta().clone(), ColId::new(1)).map_err(Error::from)
}

async fn probe_scan(
  client: RecordingKvStore,
  store: TableStore,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
) -> Result<Box<PhysExec<RecordingKvStore>>, Error> {
  let txn = Rc::new(Mutex::new(
    SqlTxn::begin(client, SqlTxnCfg::new())
      .await
      .map_err(Error::from)?,
  ));
  Ok(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
    TableScanExec::new(store, txn, projection, out_ty),
  )))))
}

#[test]
fn r22p7_selective_int_join_injects_in_and_range_filters() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let meta = rf_meta(
      4096,
      vec![
        ColumnMeta::new(ColId::new(1), "k", SqlType::Int8),
        ColumnMeta::new(ColId::new(2), "v", SqlType::Int8),
      ],
    );
    let store = seed_two_col(
      &cluster,
      meta,
      (1..=100_i64).map(|id| (id, OwnedDatum::Int8(id), OwnedDatum::Int8(id * 10))),
    )
    .await?;

    // 1. Small build set -> exact subset.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let build = rec_values(
      vec![SqlType::Int8, SqlType::Int8],
      vec![int(&[5, 50]), int(&[42, 420]), int(&[99, 990])],
    );
    let probe = probe_scan(
      client,
      clone_store(&store)?,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8; 2],
    )
    .await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 4],
    )));
    let mut rows = collect_rec(&mut join).await?;
    rows.sort_by_key(|row| match row[0] {
      OwnedDatum::Int8(val) => val,
      _ => -1,
    });
    assert_eq!(rows.len(), 3);

    // 2. Single distinct build key -> Semi join.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let build = rec_values(vec![SqlType::Int8], vec![int(&[77]), int(&[77])]);
    let probe = probe_scan(
      client,
      clone_store(&store)?,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8; 2],
    )
    .await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Semi,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows, vec![int(&[77, 770])]);

    // 3. > 256 distinct build keys -> Range fallback.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let build_rows: Vec<DataRow> = (1..=300_i64).map(|val| int(&[val])).collect();
    let build = rec_values(vec![SqlType::Int8], build_rows);
    let probe = probe_scan(
      client,
      store,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8; 2],
    )
    .await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 3],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows.len(), 100);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r22p7_date_key_and_outer_anti_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let date_meta = rf_meta(
      4097,
      vec![ColumnMeta::new(ColId::new(1), "d", SqlType::Date)],
    );
    let date_store = seed_one_col(
      &cluster,
      date_meta,
      [100_i32, 200, 300]
        .into_iter()
        .map(|day| (i64::from(day), OwnedDatum::Date(day))),
    )
    .await?;

    // Date equi-join matches exactly.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let build = rec_values(vec![SqlType::Date], vec![vec![OwnedDatum::Date(200)]]);
    let probe = probe_scan(client, date_store, vec![ColId::new(1)], vec![SqlType::Date]).await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Date, SqlType::Date],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Date(200), OwnedDatum::Date(200)]]
    );

    // Preserved outer join sides and anti joins preserve unmatched probe rows.
    let int_meta = rf_meta(
      4098,
      vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    );
    let int_store = seed_one_col(
      &cluster,
      int_meta,
      [1_i64, 2, 3].into_iter().map(|v| (v, OwnedDatum::Int8(v))),
    )
    .await?;
    for (kind, build_rows, out_width, expected_len) in [
      (JoinKind::Left, vec![int(&[2])], 2, 3),
      (JoinKind::Full, vec![int(&[2]), int(&[9])], 2, 4),
      (JoinKind::Anti, vec![int(&[2])], 1, 2),
      (JoinKind::AntiNullAware, vec![int(&[2])], 1, 2),
      (
        JoinKind::AntiNullAware,
        vec![int(&[2]), vec![OwnedDatum::Null]],
        1,
        0,
      ),
    ] {
      let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
      let scan_cnt = Rc::clone(&client.scan_cnt);
      let build = rec_values(vec![SqlType::Int8], build_rows);
      let probe = probe_scan(
        client,
        clone_store(&int_store)?,
        vec![ColId::new(1)],
        vec![SqlType::Int8],
      )
      .await?;
      let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        build,
        probe,
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; out_width],
      )));
      let rows = collect_rec(&mut join).await?;
      assert_eq!(rows.len(), expected_len, "kind={kind:?}");
      assert!(*scan_cnt.borrow() >= 1);
    }

    // Right join pushes filter AND still preserves unmatched build rows.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let build = rec_values(
      vec![SqlType::Int8],
      vec![int(&[2]), int(&[9]), vec![OwnedDatum::Null]],
    );
    let probe = probe_scan(
      client,
      clone_store(&int_store)?,
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    )
    .await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows.len(), 3);

    // All-NULL build side injects AlwaysFalse -> zero scans, while Right preserves NULL row.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let scan_cnt = Rc::clone(&client.scan_cnt);
    let build = rec_values(vec![SqlType::Int8], vec![vec![OwnedDatum::Null]]);
    let probe = probe_scan(
      client,
      clone_store(&int_store)?,
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    )
    .await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows, vec![vec![OwnedDatum::Null, OwnedDatum::Null]]);
    assert_eq!(
      *scan_cnt.borrow(),
      0,
      "AlwaysFalse must skip probe KV scans"
    );

    // Limit-capped probe scan refuses injection and runs normally.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let txn = Rc::new(Mutex::new(SqlTxn::begin(client, SqlTxnCfg::new()).await?));
    let limited_probe = Box::new(PhysExec::Limit(LimitExec::new(
      Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
        TableScanExec::new(int_store, txn, vec![ColId::new(1)], vec![SqlType::Int8]),
      )))),
      vec![SqlType::Int8],
      2,
      0,
    )));
    let build = rec_values(vec![SqlType::Int8], vec![int(&[3])]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      limited_probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 2],
    )));
    assert!(collect_rec(&mut join).await?.is_empty());

    // Projection wrapping scan maps probe_col cleanly.
    let proj_meta = rf_meta(
      4099,
      vec![
        ColumnMeta::new(ColId::new(1), "a", SqlType::Int8),
        ColumnMeta::new(ColId::new(2), "b", SqlType::Int8),
      ],
    );
    let proj_store = seed_two_col(
      &cluster,
      proj_meta,
      [
        (1, OwnedDatum::Int8(10), OwnedDatum::Int8(1)),
        (2, OwnedDatum::Int8(20), OwnedDatum::Int8(2)),
      ],
    )
    .await?;
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let raw_scan = probe_scan(
      client,
      proj_store,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .await?;
    let proj_probe = Box::new(PhysExec::Project(ProjectExec::new(
      raw_scan,
      vec![ScalarExpr::Col(1)],
      vec![SqlType::Int8],
    )));
    let build = rec_values(vec![SqlType::Int8], vec![int(&[2])]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      proj_probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows, vec![int(&[2, 2])]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r22p7_reset_clears_injected_runtime_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let meta = rf_meta(
      4100,
      vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    );
    let store = seed_one_col(
      &cluster,
      meta,
      [1_i64, 2].into_iter().map(|v| (v, OwnedDatum::Int8(v))),
    )
    .await?;
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let probe = probe_scan(client, store, vec![ColId::new(1)], vec![SqlType::Int8]).await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], vec![int(&[1])]),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 2],
    )));
    let mut ctx = rec_ctx();
    let mut first = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      first.extend(chunk.row_iter());
    }
    assert_eq!(first, vec![int(&[1, 1])]);
    if let PhysExec::HashJoin(hj) = &mut join {
      hj.reset()?;
    }
    let mut second = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      second.extend(chunk.row_iter());
    }
    assert_eq!(second, vec![int(&[1, 1])]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r23p2_runtime_filter_row_and_span_gates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let int_meta = rf_meta(
      4101,
      vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    );
    let int_store = seed_one_col(
      &cluster,
      int_meta,
      (1..=5_i64).map(|id| (id, OwnedDatum::Int8(id))),
    )
    .await?;
    let date_meta = rf_meta(
      4102,
      vec![ColumnMeta::new(ColId::new(1), "d", SqlType::Date)],
    );
    let date_store = seed_one_col(&cluster, date_meta, [(100_i64, OwnedDatum::Date(100))]).await?;

    let run = |ty: SqlType, rows: Vec<DataRow>, store: TableStore| {
      let cluster = cluster.clone();
      async move {
        let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
        let probe = probe_scan(client, store, vec![ColId::new(1)], vec![ty]).await?;
        let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
          rec_values(vec![ty], rows),
          probe,
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          JoinKind::Inner,
          vec![ty, ty],
        )));
        collect_rec(&mut join).await
      }
    };
    assert!(
      run(
        SqlType::Int8,
        vec![int(&[99]); 65_537],
        clone_store(&int_store)?
      )
      .await?
      .is_empty()
    );
    let wide: Vec<DataRow> = (1..=257_i64).map(|i| int(&[i * 5_000])).collect();
    assert!(
      run(SqlType::Int8, wide, clone_store(&int_store)?)
        .await?
        .is_empty()
    );
    let inset_57: Vec<DataRow> = (1..=57_i64).map(|v| int(&[v])).collect();
    assert_eq!(
      run(SqlType::Int8, inset_57, clone_store(&int_store)?)
        .await?
        .len(),
      5
    );
    let inset_200: Vec<DataRow> = (1..=200_i64).map(|v| int(&[v])).collect();
    assert_eq!(run(SqlType::Int8, inset_200, int_store).await?.len(), 5);
    let dates: Vec<DataRow> = (100..=356_i32).map(|d| vec![OwnedDatum::Date(d)]).collect();
    assert_eq!(run(SqlType::Date, dates, date_store).await?.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r22p8_sync_col_probe_matches_fallback_across_shapes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1. Single-column exact integer (including values above 2^53, duplicates, NULLs).
    let big_a = (1_i64 << 53) + 1;
    let big_b = (1_i64 << 53) + 2;
    let build_rows = vec![
      int(&[big_a, 10]),
      int(&[big_a, 11]),
      int(&[5, 20]),
      vec![OwnedDatum::Null, OwnedDatum::Int8(30)],
    ];
    let probe_rows = vec![
      int(&[big_a, 1]),
      int(&[big_b, 2]),
      int(&[5, 3]),
      int(&[5, 4]),
      vec![OwnedDatum::Null, OwnedDatum::Int8(5)],
    ];
    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
      JoinKind::Semi,
      JoinKind::Anti,
    ] {
      let width = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        2
      } else {
        4
      };
      let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
        value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; width],
      )));
      let mut fallback = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
          value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          vec![SqlType::Int8; width],
        )
        .with_residual(Predicate::always(true)),
      ));
      let mut fast_rows = collect(&mut fast).await?;
      let mut fallback_rows = collect(&mut fallback).await?;
      sort_rows(&mut fast_rows);
      sort_rows(&mut fallback_rows);
      assert_eq!(fast_rows, fallback_rows, "single-int mismatch for {kind:?}");
    }

    // 2. Multi-column pure-column equi-join (Int8 + Text) with build projection.
    let mc_ty = vec![SqlType::Int8, SqlType::Text, SqlType::Int8];
    let mc_build = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Int8(100),
      ],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Int8(101),
      ],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("b".into()),
        OwnedDatum::Int8(102),
      ],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null, OwnedDatum::Int8(103)],
    ];
    let mc_probe = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Int8(10),
      ],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("c".into()),
        OwnedDatum::Int8(20),
      ],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null, OwnedDatum::Int8(30)],
    ];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
    ];
    let mut fast = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(mc_ty.clone(), mc_build.clone()),
        value_exec(mc_ty.clone(), mc_probe.clone()),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Full,
        out_ty.clone(),
      )
      .with_build_output_col_li(vec![2]),
    ));
    let mut fallback = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(mc_ty.clone(), mc_build),
        value_exec(mc_ty, mc_probe),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Full,
        out_ty,
      )
      .with_build_output_col_li(vec![2])
      .with_residual(Predicate::always(true)),
    ));
    let mut fast_rows = collect(&mut fast).await?;
    let mut fallback_rows = collect(&mut fallback).await?;
    sort_rows(&mut fast_rows);
    sort_rows(&mut fallback_rows);
    assert_eq!(fast_rows, fallback_rows);

    // 3. Sparse-selection probe batch via FilterExec matches fallback identically.
    let sparse_probe_fast = Box::new(PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
      Predicate::Ne(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(big_b)),
      ),
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let sparse_probe_fb = Box::new(PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows),
      Predicate::Ne(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(big_b)),
      ),
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
      sparse_probe_fast,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Left,
      vec![SqlType::Int8; 4],
    )));
    let mut fallback = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows),
        sparse_probe_fb,
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Left,
        vec![SqlType::Int8; 4],
      )
      .with_residual(Predicate::always(true)),
    ));
    let mut fast_rows = collect(&mut fast).await?;
    let mut fallback_rows = collect(&mut fallback).await?;
    sort_rows(&mut fast_rows);
    sort_rows(&mut fallback_rows);
    assert_eq!(fast_rows, fallback_rows);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

include!("r22p7_r22p8_hash_join_agg_rf.rs");
