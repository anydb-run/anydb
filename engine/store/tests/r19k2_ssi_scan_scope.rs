//! r19k2 + r19k3 regressions: explicit descriptor-backed SSI scan scopes,
//! pre-read rejection of un-scoped user-table scans, cross-domain epoch
//! decomposition, boundary cases and cross-region lock release.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, ColId, IndexId, OwnedDatum, ScopeId, TimeoutBudget, strinc};
use anydb_catalog::{FIRST_USER_OID, IndexMeta, TableMeta};
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{
  Error, IsolationLevel, ScanScope, SqlTxn, SqlTxnCfg, SsiInterval, TableStore, index_scope_range,
  row_prefix, row_scope_range, ssi_full_table_interval_li, ssi_range_bounds, ssi_range_interval_li,
  ssi_write_key,
};
use anydb_tuple::{
  INDEX_PREFIX_SEP, KeyDatum, TABLE_PREFIX, encode_i64, encode_key, encode_scope_datum,
  push_index_prefix,
};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, row_a, table_meta};

const PHYS_TABLE: i64 = 1024;
const IDX_ID: i64 = 7;

/// Counting wrapper verifying rejected scans issue zero storage RPCs.
#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  scan_cnt: Rc<Cell<u64>>,
}

type ValueLi = Vec<Option<Vec<u8>>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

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

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    self.inner.scan_reverse(req).await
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
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_prefix(start, end, max_region, budget)
      .await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn ssi_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

fn indexed_meta(scope: Option<u64>) -> TableMeta {
  let mut meta = table_meta(scope);
  meta.index_li.push(IndexMeta::new(
    IndexId::new(IDX_ID as u64),
    "idx_name",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  meta
}

fn row_val(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn key_in_any(key: &[u8], interval_li: &[SsiInterval]) -> bool {
  interval_li
    .iter()
    .any(|(b, e)| key >= b.as_slice() && key < e.as_slice())
}

fn idx_key_prefix(table_id: i64, index_id: i64) -> Vec<u8> {
  let mut out = Vec::new();
  push_index_prefix(&mut out, table_id, index_id);
  out
}

#[test]
fn r19k2_direct_user_table_scans_rejected_before_any_storage_read() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let scan_cnt = Rc::new(Cell::new(0_u64));
    let client = CountingClient {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      scan_cnt: Rc::clone(&scan_cnt),
    };

    let full_row = row_scope_range(PHYS_TABLE, None).to_kv_bounds();
    let scope8 = row_prefix(PHYS_TABLE, Some(ScopeId::new(8)));
    let scope10 = row_prefix(PHYS_TABLE, Some(ScopeId::new(10)));
    let mut sys_table_begin = vec![TABLE_PREFIX];
    sys_table_begin.extend_from_slice(&encode_i64(PHYS_TABLE - 1));
    let mut cross_table_end = vec![TABLE_PREFIX];
    cross_table_end.extend_from_slice(&encode_i64(PHYS_TABLE + 1));

    let rejected_li: Vec<SsiInterval> = vec![
      // Mode 1: full row prefix scan.
      full_row.clone(),
      // Mode 2: cross-scope [scope 8, scope 10).
      (scope8.clone(), scope10.clone()),
      // Unbounded empty range.
      (Vec::new(), Vec::new()),
      // Cross-boundary range starting at a system table into user table 1024.
      (sys_table_begin.clone(), cross_table_end),
      // Byte range spanning the `t` table marker.
      (b"t".to_vec(), b"u".to_vec()),
    ];

    for (begin_key, end_key) in rejected_li {
      let mut txn = SqlTxn::begin(client.clone(), ssi_cfg()).await?;
      let err = txn
        .scan(&begin_key, &end_key, 16)
        .await
        .err()
        .ok_or("expected pre-read rejection")?;
      assert!(matches!(err, Error::Unsupported(_)));
      assert_eq!(scan_cnt.get(), 0, "rejected scan must issue zero RPCs");
      txn.rollback().await?;
    }

    // Reverse scan over user table is also rejected before reading.
    let mut rev_txn = SqlTxn::begin(client.clone(), ssi_cfg()).await?;
    let err = rev_txn
      .scan_reverse(&scope8, &scope10, 16)
      .await
      .err()
      .ok_or("expected reverse pre-read rejection")?;
    assert!(matches!(err, Error::Unsupported(_)));
    assert_eq!(scan_cnt.get(), 0);
    rev_txn.rollback().await?;

    // Single-scope descriptor that does not cover `[scope 8, scope 10)` or full
    // row prefix is rejected before any storage read.
    let scope9_target = ScanScope::Table {
      phys_table_id: PHYS_TABLE,
      scope_id: Some(ScopeId::new(9)),
    };
    for (begin_key, end_key) in [(&scope8, &scope10), (&full_row.0, &full_row.1)] {
      let mut txn = SqlTxn::begin(client.clone(), ssi_cfg()).await?;
      let err = txn
        .scan_in_scope(scope9_target, (begin_key, end_key), 16, false)
        .await
        .err()
        .ok_or("expected out-of-scope rejection")?;
      assert!(matches!(err, Error::Unsupported(_)));
      assert_eq!(scan_cnt.get(), 0);
      txn.rollback().await?;
    }

    // System table scan strictly below FIRST_USER_PHYS_TABLE_ID succeeds.
    let sys_end = strinc(&sys_table_begin).ok_or("missing system end")?;
    let mut sys_txn = SqlTxn::begin(client, ssi_cfg()).await?;
    assert!(sys_txn.scan(&sys_table_begin, &sys_end, 16).await?.is_empty());
    assert_eq!(scan_cnt.get(), 1);
    sys_txn.commit().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r19k2_full_table_and_cross_scope_histories_never_both_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store9 = TableStore::new(table_meta(Some(9)), ColId::new(1))?;
    let store7 = TableStore::new(table_meta(Some(7)), ColId::new(1))?;
    let store10 = TableStore::new(table_meta(Some(10)), ColId::new(1))?;
    let full_table = ScanScope::FullTable {
      phys_table_id: PHYS_TABLE,
    };

    let full_row = row_scope_range(PHYS_TABLE, None).to_kv_bounds();
    let cross_begin = row_prefix(PHYS_TABLE, Some(ScopeId::new(8)));
    let cross_end = row_prefix(PHYS_TABLE, Some(ScopeId::new(10)));

    for (mode_name, begin_key, end_key) in [
      ("mode1_full_row_prefix", full_row.0, full_row.1),
      ("mode2_cross_scope_8_to_10", cross_begin.clone(), cross_end.clone()),
    ] {
      let cluster = MockCluster::new();
      let mut t1 = begin(&cluster, ssi_cfg()).await?;
      let mut t2 = begin(&cluster, ssi_cfg()).await?;
      assert!(
        t1.scan_in_scope(full_table, (&begin_key, &end_key), 16, false)
          .await?
          .is_empty(),
        "{mode_name}: t1 must read empty"
      );
      assert!(
        t2.scan_in_scope(full_table, (&begin_key, &end_key), 16, false)
          .await?
          .is_empty(),
        "{mode_name}: t2 must read empty"
      );
      store9.insert(&mut t1, &Handle::Int(1), &row_a())?;
      store9.insert(&mut t2, &Handle::Int(2), &row_a())?;
      t1.commit().await?;
      let err = t2
        .commit()
        .await
        .err()
        .ok_or("both mutually exclusive transactions committed")?;
      assert_eq!(err.sqlstate(), "40001", "{mode_name} must abort t2");
    }

    // Disjoint adjacent scopes 7 and 10 do not conflict with [scope 8, scope 10).
    let mut reader = begin(&cluster, ssi_cfg()).await?;
    let _ = reader
      .scan_in_scope(full_table, (&cross_begin, &cross_end), 16, false)
      .await?;
    let mut w7 = begin(&cluster, ssi_cfg()).await?;
    store7.insert(&mut w7, &Handle::Int(70), &row_a())?;
    w7.commit().await?;
    let mut w10 = begin(&cluster, ssi_cfg()).await?;
    store10.insert(&mut w10, &Handle::Int(100), &row_a())?;
    w10.commit().await?;
    reader.commit().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r19k3_cross_index_and_row_range_covers_all_domains_without_false_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(indexed_meta(None), ColId::new(1))?;
    let idx = store.meta().index_li[0].clone();

    let mut idx_lo = store.index_range(&idx)?.to_kv_bounds().0;
    encode_key(&KeyDatum::Bytea(b"m".as_slice().into()), &mut idx_lo)?;
    let mut idx_before = store.index_range(&idx)?.to_kv_bounds().0;
    encode_key(&KeyDatum::Bytea(b"a".as_slice().into()), &mut idx_before)?;
    let row_hi = store.row_key(&Handle::Int(20));
    let row_inside = store.row_key(&Handle::Int(10));
    let row_outside = store.row_key(&Handle::Int(25));
    let mut raw_gap = vec![TABLE_PREFIX];
    raw_gap.extend_from_slice(&encode_i64(PHYS_TABLE));
    raw_gap.extend_from_slice(b"_m_gap");

    // Exact decomposition covers index >= idx_lo, raw gap, and row < row_hi.
    let interval_li = ssi_range_interval_li(PHYS_TABLE, None, &idx_lo, &row_hi);
    assert!(key_in_any(&ssi_write_key(PHYS_TABLE, None, &idx_lo), &interval_li));
    assert!(key_in_any(
      &ssi_write_key(PHYS_TABLE, None, &row_inside),
      &interval_li
    ));
    assert!(key_in_any(&ssi_write_key(PHYS_TABLE, None, &raw_gap), &interval_li));
    assert!(!key_in_any(
      &ssi_write_key(PHYS_TABLE, None, &idx_before),
      &interval_li
    ));
    assert!(!key_in_any(
      &ssi_write_key(PHYS_TABLE, None, &row_outside),
      &interval_li
    ));

    // Single-interval public helper stays sound on cross-domain ranges.
    let single = vec![ssi_range_bounds(PHYS_TABLE, None, &idx_lo, &row_hi)];
    assert!(key_in_any(&ssi_write_key(PHYS_TABLE, None, &idx_lo), &single));
    assert!(key_in_any(
      &ssi_write_key(PHYS_TABLE, None, &row_inside),
      &single
    ));
    assert!(key_in_any(&ssi_write_key(PHYS_TABLE, None, &raw_gap), &single));

    let mode_b = ScanScope::Table {
      phys_table_id: PHYS_TABLE,
      scope_id: None,
    };

    // Row write inside the cross-domain span must abort the reader with 40001.
    let mut reader = begin(&cluster, ssi_cfg()).await?;
    let _ = reader
      .scan_in_scope(mode_b, (&idx_lo, &row_hi), 64, false)
      .await?;
    let mut writer_row = begin(&cluster, ssi_cfg()).await?;
    store.insert(&mut writer_row, &Handle::Int(10), &row_val(10, "a_low_idx"))?;
    writer_row.commit().await?;
    assert_eq!(
      reader
        .commit()
        .await
        .err()
        .ok_or("expected row phantom conflict")?
        .sqlstate(),
      "40001"
    );

    // Adjacent disjoint write (index < idx_lo and row >= row_hi) commits cleanly.
    let mut disjoint_reader = begin(&cluster, ssi_cfg()).await?;
    let _ = disjoint_reader
      .scan_in_scope(mode_b, (&idx_lo, &row_hi), 64, false)
      .await?;
    let mut disjoint_writer = begin(&cluster, ssi_cfg()).await?;
    store.insert(&mut disjoint_writer, &Handle::Int(25), &row_val(25, "a_outside"))?;
    disjoint_writer.commit().await?;
    disjoint_reader.commit().await?;

    // Raw-gap write strictly between `_j` and `_r` must abort the reader.
    let mut raw_reader = begin(&cluster, ssi_cfg()).await?;
    let _ = raw_reader
      .scan_in_scope(mode_b, (&idx_lo, &row_hi), 64, false)
      .await?;
    let mut raw_writer = begin(&cluster, ssi_cfg()).await?;
    raw_writer.put(&raw_gap, b"v")?;
    raw_writer.note_table_write(PHYS_TABLE, None, &raw_gap);
    raw_writer.commit().await?;
    assert_eq!(
      raw_reader
        .commit()
        .await
        .err()
        .ok_or("expected raw-gap conflict")?
        .sqlstate(),
      "40001"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r19k2_property_every_writable_key_in_range_falls_in_interval_union() {
  let scope8 = ScopeId::new(8);
  let scope9 = ScopeId::new(9);
  let scope10 = ScopeId::new(10);
  let max_scope = ScopeId::new(u64::MAX);
  let idx_base = idx_key_prefix(PHYS_TABLE, IDX_ID);
  let mut idx_lo = idx_base.clone();
  idx_lo.extend_from_slice(&[0x01, 0x10]);
  let mut row_hi = row_prefix(PHYS_TABLE, None);
  row_hi.extend_from_slice(&encode_scope_datum(10));
  row_hi.extend_from_slice(&[0x20]);
  let mut row_lo_partial = row_prefix(PHYS_TABLE, Some(scope8));
  row_lo_partial.extend_from_slice(&[0x50]);

  let max_row_range = row_scope_range(PHYS_TABLE, Some(max_scope)).to_kv_bounds();
  let full_row_range = row_scope_range(PHYS_TABLE, None).to_kv_bounds();

  let case_li = [
    (full_row_range.0, full_row_range.1),
    (
      row_prefix(PHYS_TABLE, Some(scope8)),
      row_prefix(PHYS_TABLE, Some(scope10)),
    ),
    (row_lo_partial, row_hi.clone()),
    (idx_lo.clone(), row_hi),
    (max_row_range.0, max_row_range.1),
  ];

  // Candidate writable keys spanning Mode B and Mode A across `_i`, `_r`, `_x`.
  type ScopedKey = (Option<ScopeId>, Vec<u8>);
  let mut key_li: Vec<ScopedKey> = Vec::new();
  for scope in [None, Some(scope8), Some(scope9), Some(scope10), Some(max_scope)] {
    for suffix in [&[0x01_u8][..], &[0x20][..], &[0x50][..], &[0xff][..]] {
      let mut rk = row_prefix(PHYS_TABLE, scope);
      rk.extend_from_slice(suffix);
      key_li.push((scope, rk));
      let mut ik = index_scope_range(PHYS_TABLE, IDX_ID, scope).to_kv_bounds().0;
      ik.extend_from_slice(suffix);
      key_li.push((scope, ik));
    }
  }
  let mut raw_between = vec![TABLE_PREFIX];
  raw_between.extend_from_slice(&encode_i64(PHYS_TABLE));
  raw_between.extend_from_slice(&[INDEX_PREFIX_SEP[0], INDEX_PREFIX_SEP[1] + 2, b'a']);
  key_li.push((None, raw_between.clone()));
  key_li.push((Some(scope9), raw_between));

  for (begin_key, end_key) in &case_li {
    let full_li = ssi_full_table_interval_li(PHYS_TABLE, begin_key, end_key);
    for (scope, key) in &key_li {
      if key.as_slice() >= begin_key.as_slice() && key.as_slice() < end_key.as_slice() {
        let epoch = ssi_write_key(PHYS_TABLE, *scope, key);
        assert!(
          key_in_any(&epoch, &full_li),
          "missing epoch for scope={scope:?} in full-table range"
        );
        if scope.is_none() {
          let unscoped_li = ssi_range_interval_li(PHYS_TABLE, None, begin_key, end_key);
          assert!(
            key_in_any(&epoch, &unscoped_li),
            "missing unscoped epoch in range"
          );
        }
      }
    }
  }
}

#[test]
fn r19k2_empty_reverse_limit_truncation_and_max_scope() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let max_scope = ScopeId::new(u64::MAX);
    let store8 = TableStore::new(table_meta(Some(8)), ColId::new(1))?;
    let store9 = TableStore::new(table_meta(Some(9)), ColId::new(1))?;
    let store_max = TableStore::new(table_meta(Some(u64::MAX)), ColId::new(1))?;
    let full_table = ScanScope::FullTable {
      phys_table_id: PHYS_TABLE,
    };

    let mut seed = begin(&cluster, ssi_cfg()).await?;
    for id in 1..=5_i64 {
      store8.insert(&mut seed, &Handle::Int(id), &row_a())?;
    }
    seed.commit().await?;

    let cross_begin = row_prefix(PHYS_TABLE, Some(ScopeId::new(8)));
    let cross_end = row_prefix(PHYS_TABLE, Some(ScopeId::new(10)));

    // Forward scan truncated inside scope 8 does not conflict with scope 9.
    let mut fwd = begin(&cluster, ssi_cfg()).await?;
    let page = fwd
      .scan_in_scope(full_table, (&cross_begin, &cross_end), 3, false)
      .await?;
    assert_eq!(page.len(), 3);
    let mut w9 = begin(&cluster, ssi_cfg()).await?;
    store9.insert(&mut w9, &Handle::Int(1), &row_a())?;
    w9.commit().await?;
    fwd.commit().await?;

    // Reverse scan over `[scope 8, scope 10)` truncated inside scope 9 detects
    // writes at or above the last returned key and ignores scope 8.
    let mut rev_seed = begin(&cluster, ssi_cfg()).await?;
    for id in 2..=5_i64 {
      store9.insert(&mut rev_seed, &Handle::Int(id), &row_a())?;
    }
    rev_seed.commit().await?;

    let mut rev = begin(&cluster, ssi_cfg()).await?;
    let rev_page = rev
      .scan_in_scope(full_table, (&cross_begin, &cross_end), 2, true)
      .await?;
    assert_eq!(rev_page.len(), 2);
    let mut w8 = begin(&cluster, ssi_cfg()).await?;
    store8.insert(&mut w8, &Handle::Int(99), &row_a())?;
    w8.commit().await?;
    rev.commit().await?;

    let mut rev_hit = begin(&cluster, ssi_cfg()).await?;
    let _ = rev_hit
      .scan_in_scope(full_table, (&cross_begin, &cross_end), 2, true)
      .await?;
    let mut w9_top = begin(&cluster, ssi_cfg()).await?;
    store9.insert(&mut w9_top, &Handle::Int(10), &row_a())?;
    w9_top.commit().await?;
    assert_eq!(
      rev_hit
        .commit()
        .await
        .err()
        .ok_or("expected reverse scan conflict")?
        .sqlstate(),
      "40001"
    );

    // Max scope (u64::MAX) scan detects concurrent insert into u64::MAX.
    let max_range = row_scope_range(PHYS_TABLE, Some(max_scope)).to_kv_bounds();
    let mut max_reader = begin(&cluster, ssi_cfg()).await?;
    assert!(
      max_reader
        .scan_in_scope(
          ScanScope::Table {
            phys_table_id: PHYS_TABLE,
            scope_id: Some(max_scope),
          },
          (&max_range.0, &max_range.1),
          16,
          false,
        )
        .await?
        .is_empty()
    );
    let mut max_writer = begin(&cluster, ssi_cfg()).await?;
    store_max.insert(&mut max_writer, &Handle::Int(1), &row_a())?;
    max_writer.commit().await?;
    assert_eq!(
      max_reader
        .commit()
        .await
        .err()
        .ok_or("expected max-scope conflict")?
        .sqlstate(),
      "40001"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r19k2_cross_region_commit_and_rollback_release_all_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store8 = TableStore::new(table_meta(Some(8)), ColId::new(1))?;
    let store9 = TableStore::new(table_meta(Some(9)), ColId::new(1))?;
    let split_key = row_prefix(PHYS_TABLE, Some(ScopeId::new(9)));
    assert!(cluster.split_region(&split_key).is_some());

    let full_table = ScanScope::FullTable {
      phys_table_id: PHYS_TABLE,
    };
    let begin_key = row_prefix(PHYS_TABLE, Some(ScopeId::new(8)));
    let end_key = row_prefix(PHYS_TABLE, Some(ScopeId::new(10)));

    // Cross-region commit leaves zero lingering locks.
    let mut txn_commit = begin(&cluster, ssi_cfg()).await?;
    let _ = txn_commit
      .scan_in_scope(full_table, (&begin_key, &end_key), 16, false)
      .await?;
    store8.insert(&mut txn_commit, &Handle::Int(1), &row_a())?;
    store9.insert(&mut txn_commit, &Handle::Int(2), &row_a())?;
    txn_commit.commit().await?;
    assert_eq!(cluster.lock_cnt(), 0, "commit must release all locks");

    // Cross-region rollback leaves zero lingering locks.
    let mut txn_rb = begin(&cluster, ssi_cfg().pessimistic()).await?;
    let _ = txn_rb
      .scan_in_scope(full_table, (&begin_key, &end_key), 16, false)
      .await?;
    store8.insert(&mut txn_rb, &Handle::Int(3), &row_a())?;
    store9.insert(&mut txn_rb, &Handle::Int(4), &row_a())?;
    let _ = store8
      .batch_get_for_update(&mut txn_rb, &[Handle::Int(1)], &store8.full_projection())
      .await?;
    let _ = store9
      .batch_get_for_update(&mut txn_rb, &[Handle::Int(2)], &store9.full_projection())
      .await?;
    assert!(cluster.lock_cnt() >= 2, "expected cross-region locks held");
    txn_rb.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0, "rollback must release all locks");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
