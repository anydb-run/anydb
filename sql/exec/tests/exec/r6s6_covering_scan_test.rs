//! Covering index scan execution tests: zero base-table reads, `r5s2` overlay merge,
//! duplicate keys across pages, reverse, residual, limit/reset and SSI epoch tracking.

use core::num::NonZeroU32;
use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType,
  TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  ExecContext, ExecutorMeta, IndexLookUpExec, PhysExec, Predicate, Result as ExecResult,
  ScalarExpr, ScanExec,
};
use anydb_index::{Handle, IndexSpec, LOCAL_INCLUDE_TAG, Row, index_prefix};
use anydb_kv::{
  CoprBatch, CoprClient, CoprReq, CoprValue, DestroyReq, ExecNode, GetReq, KeyspaceCodec, KvClient,
  KvIdentity, KvResult, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_plan::opt::index::{CoveringCheck, build_covering_scan_plan};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore};
use anydb_tuple::{KeyDatum, encode_key, encode_value};
use hio::{MockRuntime, sync::Mutex};

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct ReadCounter {
  base_get_key_cnt: Cell<usize>,
  base_scan_cnt: Cell<usize>,
  index_scan_cnt: Cell<usize>,
  copr_cnt: Cell<usize>,
}

impl ReadCounter {
  fn reset(&self) {
    self.base_get_key_cnt.set(0);
    self.base_scan_cnt.set(0);
    self.index_scan_cnt.set(0);
    self.copr_cnt.set(0);
  }
}

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  counter: Rc<ReadCounter>,
}

impl CountingClient {
  fn is_index_key(key: &[u8]) -> bool {
    key.windows(2).any(|win| win == b"_i")
  }
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let base_cnt = req
      .key_li
      .iter()
      .filter(|key| key.starts_with(b"t") && !Self::is_index_key(key))
      .count();
    self
      .counter
      .base_get_key_cnt
      .set(self.counter.base_get_key_cnt.get().saturating_add(base_cnt));
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if Self::is_index_key(&req.begin) {
      self
        .counter
        .index_scan_cnt
        .set(self.counter.index_scan_cnt.get().saturating_add(1));
    } else if req.begin.starts_with(b"t") {
      self
        .counter
        .base_scan_cnt
        .set(self.counter.base_scan_cnt.get().saturating_add(1));
    }
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if Self::is_index_key(&req.begin) {
      self
        .counter
        .index_scan_cnt
        .set(self.counter.index_scan_cnt.get().saturating_add(1));
    } else if req.begin.starts_with(b"t") {
      self
        .counter
        .base_scan_cnt
        .set(self.counter.base_scan_cnt.get().saturating_add(1));
    }
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self
      .counter
      .copr_cnt
      .set(self.counter.copr_cnt.get().saturating_add(1));
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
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
    phys_table_id: 1024,
    scope_id: None,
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
  cluster: &MockCluster,
  counter: &Rc<ReadCounter>,
) -> Result<SqlTxn<CountingClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let client = CountingClient {
    inner: MockTiKvClient::new(cluster.clone(), codec),
    counter: Rc::clone(counter),
  };
  let mut txn = SqlTxn::begin(client, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn collect_rows(exec: &mut PhysExec<CountingClient>) -> ExecResult<Vec<Vec<OwnedDatum>>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, CountingClient>::new_in(TimeoutBudget::empty());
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
    let cluster = MockCluster::new();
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
      scan_scope_id: None,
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
      scan_scope_id: None,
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
        scan_scope_id: None,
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
fn dag_covering_scan_merges_r5s2_overlay_without_base_lookup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let counter = Rc::new(ReadCounter::default());
    let meta = table_meta(Vec::new());
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    // Commit committed rows and seed mock coprocessor index snapshot.
    let mut writer = begin(&cluster, &counter).await?;
    let spec = IndexSpec::from_meta(
      meta.org_id,
      meta.phys_table_id,
      meta.scope_id,
      &idx,
      None,
      None,
    )?;
    let mut copr_row_li = Vec::new();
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
      let idx_row = Row::new()
        .with_field(ColId::new(1), OwnedDatum::Int8(id))
        .with_field(ColId::new(2), OwnedDatum::Int8(k));
      let entry = spec.entry(&idx_row, &Handle::Int(id))?.ok_or("entry")?;
      copr_row_li.push(CoprRow::new(
        entry.key,
        vec![CoprValue::Int(k), CoprValue::Int(id)],
      ));
    }
    writer.commit().await?;
    cluster.seed_table(1024, copr_row_li);

    let codec = cluster.codec("anydb")?;
    let copr_client = Rc::new(CoprClient::new(CountingClient {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      counter: Rc::clone(&counter),
    }));

    // Clean snapshot DAG covering plan omits handle column (-1).
    let reader = Rc::new(Mutex::new(begin(&cluster, &counter).await?));
    let proj = vec![ColId::new(2)];
    let cov_plan = build_covering_scan_plan(&CoveringCheck {
      table: &meta,
      index: &idx,
      scan_scope_id: None,
      projection_li: &proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("covering plan")?;
    let mut clean_exec = IndexLookUpExec::from_index(
      TableStore::new(meta.clone(), ColId::new(1))?,
      reader,
      idx.clone(),
      proj.clone(),
      vec![SqlType::Int8],
    )?
    .with_copr(Rc::clone(&copr_client))
    .with_covering(cov_plan.clone());
    let dag = clean_exec.dag_plan()?.ok_or("dag plan")?;
    if let ExecNode::IndexScan { column_li, .. } = &dag.root {
      assert_eq!(column_li.len(), 1);
      assert!(!column_li[0].pk_handle);
    } else {
      return Err("expected IndexScan".into());
    }
    counter.reset();
    let mut phys_clean = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(clean_exec)));
    let clean_rows = collect_rows(&mut phys_clean).await?;
    assert_eq!(clean_rows.len(), 10);
    assert_eq!(counter.base_get_key_cnt.get(), 0);
    assert!(counter.copr_cnt.get() > 0);

    // Transaction with local_add_li + local_del_li merges in order with zero base reads.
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
      .with_copr(copr_client)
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
    let cluster = MockCluster::new();
    let counter = Rc::new(ReadCounter::default());
    let meta = table_meta(Vec::new());
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let codec = cluster.codec("anydb")?;
    let serial = || {
      SqlTxnCfg::new()
        .optimistic()
        .with_isolation(IsolationLevel::Serializable)
    };
    let reader = SqlTxn::begin(
      CountingClient {
        inner: MockTiKvClient::new(cluster.clone(), codec.clone()),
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
      scan_scope_id: None,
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
      CountingClient {
        inner: MockTiKvClient::new(cluster, codec),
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
    let cluster = MockCluster::new();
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
      scan_scope_id: None,
      projection_li: &proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("covering plan")?;

    let put_raw = |txn: &mut SqlTxn<CountingClient>,
                   id: i64,
                   bool_wire: i64,
                   date_wire: i64|
     -> TestResult {
      let mut col_raw = Vec::new();
      encode_key(&KeyDatum::Int(bool_wire), &mut col_raw)?;
      let mut tail = Vec::new();
      Handle::Int(id).write_index_tail(&mut tail);
      let mut key = index_prefix(meta.phys_table_id, idx.index_id, None)?;
      key.extend_from_slice(&col_raw);
      key.extend_from_slice(&tail);
      let mut val = vec![LOCAL_INCLUDE_TAG];
      encode_value(&KeyDatum::Int(date_wire), &mut val)?;
      txn.put(&key, &val)?;
      Ok(())
    };
    let scan_once = |txn: SqlTxn<CountingClient>| {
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
      let c = MockCluster::new();
      let mut txn = begin(&c, &counter).await?;
      put_raw(&mut txn, i64::try_from(i)? + 100, 0, bad)?;
      assert!(scan_once(txn).await.is_err(), "date wire {bad}");
    }

    // Invalid bool wires on a covering key column must be rejected.
    for (i, &bad) in [-1_i64, 2, i64::MIN, i64::MAX].iter().enumerate() {
      let c = MockCluster::new();
      let mut txn = begin(&c, &counter).await?;
      put_raw(&mut txn, i64::try_from(i)? + 200, bad, 0)?;
      assert!(scan_once(txn).await.is_err(), "bool wire {bad}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
