//! r9k8: online index backfill pins one snapshot under a safe-point GC barrier
//! and drops entries whose main row changed or disappeared concurrently.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{ColId, IndexId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, TableMeta};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, GinBackfillHost, GinPage, HnswBuildCall, HnswBuildTarget,
  SafePointReq,
};
use anydb_index::{Handle, KvHnsw, KvHnswIndex, Row, VectorMetric};
use anydb_spi_kv::{KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, WriteItem};
use anydb_spi_rel::IndexState;
use anydb_spi_type::{DeadlineMs, Epoch, SqlType};
use anydb_store::TableStore;
use hio::Runtime;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;

use super::common::{
  RecordingSafePoint, TestCluster, TestResult, TestStore, TestTxn, abort_token, backend, begin,
  call, seed_parent, table_meta,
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
  scan_ts_li: Vec<Option<HlcTs>>,
  hook_err: Option<String>,
}

/// Backend wrapper that commits one concurrent DML batch after the first row
/// page is scanned and observes every backfill scan timestamp.
#[derive(Clone)]
struct HookBackend {
  inner: TestStore,
  cluster: TestCluster,
  state: Rc<RefCell<HookState>>,
}

impl HookBackend {
  fn new(inner: TestStore, cluster: TestCluster, row_prefix: Vec<u8>, action: HookAction) -> Self {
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

impl KvStore for HookBackend {
  type Txn = TestTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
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
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    let hit = {
      let state = self.state.borrow();
      !state.row_prefix.is_empty() && range.start.starts_with(&state.row_prefix)
    };
    let result = self.inner.scan(range, read_ts, deadline).await;
    if hit && result.is_ok() {
      let action = {
        let mut state = self.state.borrow_mut();
        state.scan_ts_li.push(read_ts);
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

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let hit = {
      let state = self.state.borrow();
      !state.row_prefix.is_empty() && range.start.starts_with(&state.row_prefix)
    };
    let result = self.inner.scan_into(range, read_ts, out, deadline).await;
    if hit && result.is_ok() {
      let action = {
        let mut state = self.state.borrow_mut();
        state.scan_ts_li.push(read_ts);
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

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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
    self.inner.begin(deadline).await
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

async fn run_hook(cluster: &TestCluster, action: HookAction) -> TestResult {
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
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let seed_meta = table_meta(1, 200, 204_800);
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
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        1,
        SafePointReq {
          safe_point: &safe_point,
          req: call(&abort),
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 6);
    assert!(
      safe_point.armed(),
      "B-tree backfill never armed a GC barrier"
    );
    assert!(
      safe_point.released(),
      "B-tree backfill never released its GC barrier"
    );
    {
      let state = hook.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(
        state.scan_ts_li.len() > 1,
        "the test must observe more than one snapshot page"
      );
      let first_ts = state.scan_ts_li[0].expect("first backfill page must capture snapshot ts");
      assert!(
        state.scan_ts_li.iter().all(|ts| *ts == Some(first_ts)),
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
  }))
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
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 201, 205_824);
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
    let safe_point = RecordingSafePoint::new(&cluster);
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
          safe_point: &safe_point,
          req: anydb_ddl::IndexBuildReq {
            call: call(&abort),
            gin: &mut gin,
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 3);
    assert_eq!(*handle_li.borrow(), vec![3]);
    assert!(safe_point.armed(), "GIN backfill never armed a GC barrier");
    assert!(
      safe_point.released(),
      "GIN backfill never released its GC barrier"
    );
    let state = hook.state.borrow();
    assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
    assert!(state.scan_ts_li.len() >= 3);
    let first_ts = state.scan_ts_li[0].expect("first GIN page must capture snapshot ts");
    assert!(state.scan_ts_li.iter().all(|ts| *ts == Some(first_ts)));
    Ok(())
  }))
}

#[test]
fn r9k8_hnsw_backfill_drops_concurrently_updated_and_deleted_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 202, 206_848);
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
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let report = executor
      .create_index_hnsw(
        &meta,
        index,
        ColId::new(1),
        1,
        SafePointReq {
          safe_point: &safe_point,
          req: HnswBuildCall {
            call: call(&abort),
            target: HnswBuildTarget {
              phys_table_id: meta.phys_table_id,
            },
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 3);
    assert!(safe_point.armed(), "HNSW backfill never armed a GC barrier");
    assert!(
      safe_point.released(),
      "HNSW backfill never released its GC barrier"
    );
    {
      let state = hook.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(state.scan_ts_li.len() >= 3);
      let first_ts = state.scan_ts_li[0].expect("first HNSW page must capture snapshot ts");
      assert!(state.scan_ts_li.iter().all(|ts| *ts == Some(first_ts)));
    }
    let spec = KvHnsw {
      phys_table_id: report.meta.phys_table_id,
      index_id,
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
  }))
}
