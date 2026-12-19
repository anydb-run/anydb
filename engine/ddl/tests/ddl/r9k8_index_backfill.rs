//! r9k8: online index backfill pins one snapshot under a PD GC barrier and
//! drops entries whose main row changed or disappeared concurrently.

use core::cell::RefCell;
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, ColId, IndexId, OwnedDatum, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, IndexState, TableMeta};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, GinBackfillHost, GinPage, HnswBuildCall, HnswBuildTarget,
  SafePointReq,
};
use anydb_index::{Handle, KvHnsw, KvHnswIndex, Row, VectorMetric};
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
use anydb_store::TableStore;
use hio::MockRuntime;
use hio_sync::AbortToken;

use super::common::{
  RecordingPd, TestResult, abort_token, backend, begin, call, seed_parent, table_meta,
};

/// DML committed after the backfill scanned its first page.
enum HookAction {
  Btree(TableMeta),
  Gin(TableMeta),
  Hnsw(TableMeta),
}

struct HookState {
  row_prefix: Vec<u8>,
  action: Option<HookAction>,
  injected: bool,
  scan_ts_li: Vec<u64>,
  hook_err: Option<String>,
}

/// Backend wrapper that commits one concurrent DML batch after the first row
/// page is scanned and observes every backfill scan timestamp.
#[derive(Clone)]
struct HookBackend {
  inner: MockTiKvClient,
  cluster: MockCluster,
  state: Rc<RefCell<HookState>>,
}

impl HookBackend {
  fn new(
    inner: MockTiKvClient,
    cluster: MockCluster,
    row_prefix: Vec<u8>,
    action: HookAction,
  ) -> Self {
    Self {
      inner,
      cluster,
      state: Rc::new(RefCell::new(HookState {
        row_prefix,
        action: Some(action),
        injected: false,
        scan_ts_li: Vec::new(),
        hook_err: None,
      })),
    }
  }
}

impl KvIdentity for HookBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for HookBackend {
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

impl KvClient for HookBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let ts = req.ts;
    let hit = {
      let state = self.state.borrow();
      !state.row_prefix.is_empty() && req.begin.starts_with(&state.row_prefix)
    };
    let result = self.inner.scan(req).await;
    if hit && result.is_ok() {
      let action = {
        let mut state = self.state.borrow_mut();
        state.scan_ts_li.push(ts);
        if state.injected {
          None
        } else {
          state.injected = true;
          state.action.take()
        }
      };
      if let Some(action) = action
        && let Err(err) = run_hook(&self.cluster, action).await
      {
        self.state.borrow_mut().hook_err = Some(err.to_string());
      }
    }
    result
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

fn row_text(handle: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.to_owned().into())),
  ]
}

fn row_vector(handle: i64, vector: [f32; 3]) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text("row".into())),
    (ColId::new(3), OwnedDatum::Vector(vector.to_vec())),
  ]
}

async fn run_hook(cluster: &MockCluster, action: HookAction) -> TestResult {
  match action {
    HookAction::Btree(meta) => {
      let store = TableStore::new(meta, ColId::new(1))?;
      let mut txn = begin(cluster).await?;
      store
        .update(&mut txn, &Handle::Int(1), &row_text(1, "a2"))
        .await?;
      let _ = store.delete(&mut txn, &Handle::Int(2)).await?;
      txn.commit().await?;
    }
    HookAction::Gin(meta) => {
      let store = TableStore::new(meta, ColId::new(1))?;
      let mut txn = begin(cluster).await?;
      store
        .update(&mut txn, &Handle::Int(1), &row_text(1, "changed"))
        .await?;
      let _ = store.delete(&mut txn, &Handle::Int(2)).await?;
      txn.commit().await?;
    }
    HookAction::Hnsw(meta) => {
      let store = TableStore::new(meta, ColId::new(1))?;
      let mut txn = begin(cluster).await?;
      store
        .update(&mut txn, &Handle::Int(1), &row_vector(1, [9.0, 0.0, 0.0]))
        .await?;
      let _ = store.delete(&mut txn, &Handle::Int(2)).await?;
      txn.commit().await?;
    }
  }
  Ok(())
}

#[test]
fn r9k8_btree_backfill_merges_concurrent_update_and_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let seed_meta = table_meta(1, 200, 204_800, None);
    let store = TableStore::new(seed_meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for (handle, name) in [
      (1_i64, "a"),
      (2, "b"),
      (3, "c"),
      (4, "d"),
      (5, "e"),
      (6, "f"),
    ] {
      store.insert(&mut writer, &Handle::Int(handle), &row_text(handle, name))?;
    }
    writer.commit().await?;

    let index_id = IndexId::new(200);
    let mut index = IndexMeta::new(
      index_id,
      "idx_r9k8",
      FIRST_USER_OID + 200,
      vec![ColId::new(2)],
    );
    index.state = IndexState::WriteReorg;
    let mut meta = seed_meta.clone();
    meta.index_li.push(index.clone());
    let codec = cluster.codec("anydb")?;
    for handle in [3_i64, 5] {
      let split_key = codec.pack_key(&store.row_key(&Handle::Int(handle)));
      assert!(cluster.split_region(&split_key).is_some());
    }

    let hook = HookBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      HookAction::Btree(meta.clone()),
    );
    let executor = DdlExecutor::new(hook.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let pd = RecordingPd::new(&cluster);
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        1,
        SafePointReq {
          pd: &pd,
          req: call(&abort),
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 6);
    assert!(pd.armed(), "B-tree backfill never armed a GC barrier");
    assert!(
      pd.released(),
      "B-tree backfill never released its GC barrier"
    );
    {
      let state = hook.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(
        state.scan_ts_li.len() > 1,
        "the test must observe more than one snapshot page"
      );
      assert!(
        state.scan_ts_li.iter().all(|ts| *ts == state.scan_ts_li[0]),
        "every backfill page must read one snapshot timestamp: {:?}",
        state.scan_ts_li
      );
    }

    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let spec = read_store.prepare_backfill(&index_meta)?;
    let mut expected = Vec::new();
    for (handle, name) in [(1_i64, "a2"), (3, "c"), (4, "d"), (5, "e"), (6, "f")] {
      let row = Row::from_field_li(row_text(handle, name));
      if let Some(entry) = spec.entry(&row, &Handle::Int(handle))? {
        expected.push((entry.key, entry.value));
      }
    }
    expected.sort();
    let mut reader = begin(&cluster).await?;
    let mut actual = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 100, false)
      .await?;
    reader.rollback().await?;
    actual.sort();
    assert_eq!(actual, expected);
    Ok(())
  })
}

struct RecordingGin {
  handle_li: Rc<RefCell<Vec<i64>>>,
}

impl GinBackfillHost for RecordingGin {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_ddl::Result<usize> {
    for (key, _) in page.row_li {
      if let Handle::Int(handle) = page.store.decode_row_handle(key)? {
        self.handle_li.borrow_mut().push(handle);
      }
    }
    Ok(page.row_li.len())
  }
}

#[test]
fn r9k8_gin_backfill_drops_concurrently_updated_and_deleted_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 201, 205_824, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for (handle, name) in [(1_i64, "alpha"), (2, "beta"), (3, "gamma")] {
      store.insert(&mut writer, &Handle::Int(handle), &row_text(handle, name))?;
    }
    writer.commit().await?;

    let index_id = IndexId::new(201);
    let mut index = IndexMeta::new(
      index_id,
      "idx_r9k8_gin",
      FIRST_USER_OID + 201,
      vec![ColId::new(2)],
    );
    index.kind = IndexKind::Gin { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;
    let hook = HookBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      HookAction::Gin(meta.clone()),
    );
    let executor = DdlExecutor::new(hook.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let pd = RecordingPd::new(&cluster);
    let abort = abort_token();
    let handle_li = Rc::new(RefCell::new(Vec::new()));
    let mut gin = RecordingGin {
      handle_li: Rc::clone(&handle_li),
    };
    let report = executor
      .create_index_with_gin(
        &meta,
        index,
        ColId::new(1),
        1,
        SafePointReq {
          pd: &pd,
          req: anydb_ddl::IndexBuildReq {
            call: call(&abort),
            gin: &mut gin,
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 3);
    assert_eq!(*handle_li.borrow(), vec![3]);
    assert!(pd.armed(), "GIN backfill never armed a GC barrier");
    assert!(pd.released(), "GIN backfill never released its GC barrier");
    let state = hook.state.borrow();
    assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
    assert!(state.scan_ts_li.len() >= 3);
    assert!(state.scan_ts_li.iter().all(|ts| *ts == state.scan_ts_li[0]));
    Ok(())
  })
}

#[test]
fn r9k8_hnsw_backfill_drops_concurrently_updated_and_deleted_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 202, 206_848, None);
    meta
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "embedding", SqlType::Vector));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    for (handle, vector) in [
      (1_i64, [1.0, 0.0, 0.0]),
      (2, [0.0, 1.0, 0.0]),
      (3, [0.0, 0.0, 1.0]),
    ] {
      store.insert(
        &mut writer,
        &Handle::Int(handle),
        &row_vector(handle, vector),
      )?;
    }
    writer.commit().await?;

    let index_id = IndexId::new(202);
    let mut index = IndexMeta::new(
      index_id,
      "idx_r9k8_hnsw",
      FIRST_USER_OID + 202,
      vec![ColId::new(3)],
    );
    index.kind = IndexKind::Hnsw { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;
    let hook = HookBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      HookAction::Hnsw(meta.clone()),
    );
    let executor = DdlExecutor::new(hook.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let pd = RecordingPd::new(&cluster);
    let abort = abort_token();
    let report = executor
      .create_index_hnsw(
        &meta,
        index,
        ColId::new(1),
        1,
        SafePointReq {
          pd: &pd,
          req: HnswBuildCall {
            call: call(&abort),
            target: HnswBuildTarget {
              phys_table_id: meta.phys_table_id,
              scope_id: meta.scope_id,
            },
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 3);
    assert!(pd.armed(), "HNSW backfill never armed a GC barrier");
    assert!(pd.released(), "HNSW backfill never released its GC barrier");
    {
      let state = hook.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(state.scan_ts_li.len() >= 3);
      assert!(state.scan_ts_li.iter().all(|ts| *ts == state.scan_ts_li[0]));
    }
    let spec = KvHnsw {
      phys_table_id: report.meta.phys_table_id,
      index_id,
      scope_id: report.meta.scope_id,
    };
    let vector_index = KvHnswIndex::new(backend(&cluster)?, spec, VectorMetric::L2, 16)?;
    for handle in [1_i64, 2] {
      assert_eq!(
        vector_index
          .node_of_handle(&Handle::Int(handle), TimeoutBudget::empty())
          .await?,
        None,
        "a stale row must not bind a graph node"
      );
    }
    assert_eq!(
      vector_index
        .node_of_handle(&Handle::Int(3), TimeoutBudget::empty())
        .await?,
      Some(3)
    );
    let found = vector_index
      .search(&[0.0, 0.0, 1.0], 8, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      found.into_iter().map(|item| item.0).collect::<Vec<_>>(),
      vec![3]
    );
    Ok(())
  })
}
