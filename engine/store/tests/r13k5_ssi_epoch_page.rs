//! Paged SSI epoch reclamation boundaries and failure recovery (`0_base_r13k5`).

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, ColId, OwnedDatum, ScopeId, TimeoutBudget};
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  ReadMode, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, ssi_write_key};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

const PHYS_TABLE: i64 = 1024;
const PAGE_KEYS: i64 = 256;
const ROW_PER_TXN: i64 = 130;

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn serializable_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

async fn seed_rows(
  cluster: &MockCluster,
  store: &TableStore,
  cfg: &SqlTxnCfg,
  row_cnt: i64,
) -> TestResult {
  let mut next = 1_i64;
  while next <= row_cnt {
    let batch_end = (next + ROW_PER_TXN - 1).min(row_cnt);
    let mut txn = begin(cluster, cfg.clone()).await?;
    for id in next..=batch_end {
      store.insert(&mut txn, &Handle::Int(id), &row(id, "v"))?;
    }
    txn.commit().await?;
    next = batch_end + 1;
  }
  Ok(())
}

fn epoch_key_li(store: &TableStore, scope_id: Option<ScopeId>, row_cnt: i64) -> Vec<Vec<u8>> {
  (1..=row_cnt)
    .map(|id| ssi_write_key(PHYS_TABLE, scope_id, &store.row_key(&Handle::Int(id))))
    .collect()
}

async fn raw_get(
  client: &MockTiKvClient,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let ts = client.tso().await?;
  let value_li = client
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?;
  Ok(value_li.into_iter().next().flatten())
}

/// Client wrapper that fails epoch watermark reads on demand.
#[derive(Clone)]
struct FailReadClient {
  inner: MockTiKvClient,
  fail_get: Rc<Cell<bool>>,
}

impl FailReadClient {
  fn new(cluster: &MockCluster) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      fail_get: Rc::new(Cell::new(false)),
    })
  }
}

impl KvIdentity for FailReadClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FailReadClient {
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

impl KvClient for FailReadClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.fail_get.get() {
      return Err(KvError::RegionError("injected epoch read failure"));
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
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

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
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

#[test]
fn r13k5_page_entry_reports_empty_ranges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let safe_ts = cluster.tso_one();
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &[])
        .await?,
      (0, None)
    );
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, Some(ScopeId::new(9)), Some(safe_ts), &[])
        .await?,
      (0, None)
    );
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, None, None, &[]).await?,
      (0, None)
    );
    Ok(())
  })
}

#[test]
fn r13k5_exact_page_sweep_reports_cursor_and_finishes_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_rows(&cluster, &store, &cfg, PAGE_KEYS).await?;
    let key_li = epoch_key_li(&store, None, PAGE_KEYS);
    let safe_ts = cluster.tso_one();
    let raw = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;

    let (deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &[])
      .await?;
    assert_eq!(deleted, PAGE_KEYS as usize);
    let cursor = next.ok_or("a full page must expose its next cursor")?;
    assert!(
      cursor.as_slice() > key_li[(PAGE_KEYS - 1) as usize].as_slice(),
      "cursor must advance past the last scanned key"
    );
    for key in &key_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }

    let (deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(deleted, 0);
    assert!(next.is_none());
    Ok(())
  })
}

#[test]
fn r13k5_cross_page_sweep_deletes_exact_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();
    let row_cnt = PAGE_KEYS + 4;
    seed_rows(&cluster, &store, &cfg, row_cnt).await?;
    let key_li = epoch_key_li(&store, None, row_cnt);
    let safe_ts = cluster.tso_one();
    let raw = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;

    let (first_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &[])
      .await?;
    assert_eq!(first_deleted, PAGE_KEYS as usize);
    assert!(
      raw_get(&raw, &key_li[(PAGE_KEYS - 1) as usize])
        .await?
        .is_none()
    );
    assert!(
      raw_get(&raw, &key_li[PAGE_KEYS as usize])
        .await?
        .is_some(),
      "the next page must stay intact until its cursor runs"
    );
    let cursor = next.ok_or("cross-page sweep must return a cursor")?;

    let (second_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(second_deleted, (row_cnt - PAGE_KEYS) as usize);
    assert!(next.is_none());
    for key in &key_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }
    Ok(())
  })
}

#[test]
fn r13k5_scoped_sweep_only_deletes_its_scope() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let scope_a = ScopeId::new(7);
    let scope_b = ScopeId::new(8);
    let store_a = TableStore::new(table_meta(Some(7)), ColId::new(1))?;
    let store_b = TableStore::new(table_meta(Some(8)), ColId::new(1))?;
    let cfg = serializable_cfg();
    let mut setup = begin(&cluster, cfg.clone()).await?;
    for id in 1..=3 {
      store_a.insert(&mut setup, &Handle::Int(id), &row(id, "a"))?;
    }
    for id in 1..=2 {
      store_b.insert(&mut setup, &Handle::Int(id), &row(id, "b"))?;
    }
    setup.commit().await?;
    let key_a_li = epoch_key_li(&store_a, Some(scope_a), 3);
    let key_b_li = epoch_key_li(&store_b, Some(scope_b), 2);
    let safe_ts = cluster.tso_one();
    let raw = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;

    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, Some(scope_a), Some(safe_ts), &[])
        .await?,
      (3, None)
    );
    for key in &key_a_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }
    for key in &key_b_li {
      assert!(
        raw_get(&raw, key).await?.is_some(),
        "another scope must stay intact"
      );
    }
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, Some(scope_a), Some(safe_ts), &[])
        .await?,
      (0, None)
    );
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, Some(scope_b), Some(safe_ts), &[])
        .await?,
      (2, None)
    );
    for key in &key_b_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }
    Ok(())
  })
}

#[test]
fn r13k5_second_page_read_failure_resumes_from_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();
    let row_cnt = PAGE_KEYS + 4;
    seed_rows(&cluster, &store, &cfg, row_cnt).await?;
    let key_li = epoch_key_li(&store, None, row_cnt);
    let safe_ts = cluster.tso_one();
    let raw = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let client = FailReadClient::new(&cluster)?;
    let fail_get = Rc::clone(&client.fail_get);
    let gc = SqlTxn::begin(client, SqlTxnCfg::new()).await?;

    let (first_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &[])
      .await?;
    assert_eq!(first_deleted, PAGE_KEYS as usize);
    let cursor = next.ok_or("first page must return its resume cursor")?;

    fail_get.set(true);
    let err = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &cursor)
      .await
      .err()
      .ok_or("expected injected read failure on the second page")?;
    assert!(matches!(
      err,
      Error::Kv(KvError::RegionError("injected epoch read failure"))
    ));
    for key in &key_li[PAGE_KEYS as usize..] {
      assert!(
        raw_get(&raw, key).await?.is_some(),
        "a failed page read must not delete its keys"
      );
    }

    fail_get.set(false);
    let (resumed_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(resumed_deleted, (row_cnt - PAGE_KEYS) as usize);
    assert!(next.is_none());
    for key in &key_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, None, Some(safe_ts), &[])
        .await?,
      (0, None)
    );
    Ok(())
  })
}
