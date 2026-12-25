//! Cancellation and safe-point regression tests for online DDL.
//!
//! The first test proves that cancelling a shard acquisition after the local
//! busy marker was inserted does not pin the shard for the process lifetime.
//! The remaining tests prove that column, GIN and HNSW backfills arm and release
//! a safe-point GC barrier on the success path.

use core::{cell::Cell, future};
use std::{rc::Rc, time::Duration};

use anydb_base::{ColId, IndexId, LeaseOwnerId, OwnedDatum, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, IndexState};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlQueue, GinBackfillHost, GinPage, HnswBuildCall,
  HnswBuildTarget, SafePointReq,
};
use anydb_index::Handle;
use anydb_spi_kv::{KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::TableStore;
use hio::MockRuntime;
use hio_exec::timeout;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;

use super::common::{
  RecordingSafePoint, TestCluster, TestResult, TestStore, TestTxn, abort_token, backend, begin,
  call, row_a, seed_parent, table_meta,
};

/// Mode of the injectable begin gate.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BeginMode {
  Hang,
  Ready,
}

/// Store whose `begin` can stay pending to model a cancelled acquisition.
#[derive(Clone)]
struct GatedBegin {
  inner: TestStore,
  mode: Rc<Cell<BeginMode>>,
}

impl KvStore for GatedBegin {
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
    match self.mode.get() {
      BeginMode::Hang => future::pending().await,
      BeginMode::Ready => self.inner.begin(deadline).await,
    }
  }
}

/// GIN host that accepts every page without writing a text index.
struct CountingGin {
  applied: usize,
}

impl GinBackfillHost for CountingGin {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_ddl::Result<usize> {
    self.applied = self.applied.saturating_add(page.row_li.len());
    Ok(page.row_li.len())
  }
}

#[test]
fn cancelled_shard_lease_leaves_the_shard_releasable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let mode = Rc::new(Cell::new(BeginMode::Hang));
    let client = GatedBegin {
      inner: backend(&cluster)?,
      mode: Rc::clone(&mode),
    };
    let queue = DdlQueue::new(
      client,
      8,
      LeaseOwnerId::generate().map_err(|err| err.to_string())?,
      anydb_ddl::DEFAULT_DDL_LEASE_MS,
    )?;
    let shard = 3_u16;
    let budget = TimeoutBudget::empty();
    // The acquisition blocks in its first transaction begin after marking the
    // shard busy; dropping the timed-out future must clear that marker.
    let Err(timed_out) = timeout(Duration::from_millis(10), queue.try_lease(shard, budget)).await
    else {
      return Err("held begin future must time out".into());
    };
    assert_eq!(timed_out.to_string(), "deadline has elapsed");
    assert!(
      !queue.is_busy(shard),
      "a cancelled acquisition pinned the shard"
    );
    mode.set(BeginMode::Ready);
    let lease = queue
      .try_lease(shard, budget)
      .await?
      .ok_or("the shard stayed busy after cancellation")?;
    assert!(queue.is_busy(shard));
    drop(lease);
    assert!(!queue.is_busy(shard));
    Ok(())
  })
}

#[test]
fn column_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 40, 4_096);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    let mut next = meta.clone();
    next
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&next, TimeoutBudget::empty()).await?;
    let job = anydb_ddl::BackfillJob {
      job_id: None,
      mode: anydb_ddl::AddColumnMode::VolatileBackfill,
      table: next,
      column: ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4),
      handle_col: ColId::new(1),
      cursor: Vec::new(),
      applied_n: 0,
    };
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let scanned = executor
      .run_backfill_safe_point(&safe_point, &job, 8, call(&abort), |_| {
        Ok(OwnedDatum::Int4(7))
      })
      .await?;
    assert_eq!(scanned, 1);
    assert!(safe_point.armed(), "the backfill never armed a GC barrier");
    assert!(
      safe_point.released(),
      "the backfill never released its GC barrier"
    );
    Ok(())
  })
}

#[test]
fn gin_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 41, 4_097);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut index = IndexMeta::new(
      IndexId::new(21),
      "idx_gin",
      FIRST_USER_OID + 60,
      vec![ColId::new(2)],
    );
    index.kind = IndexKind::Gin { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let mut gin = CountingGin { applied: 0 };
    let report = executor
      .create_index_with_gin(
        &meta,
        index,
        ColId::new(1),
        8,
        SafePointReq {
          safe_point: &safe_point,
          req: anydb_ddl::IndexBuildReq {
            call: call(&abort),
            gin: &mut gin,
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 1);
    assert!(safe_point.armed(), "the GIN build never armed a GC barrier");
    assert!(
      safe_point.released(),
      "the GIN build never released its GC barrier"
    );
    Ok(())
  })
}

#[test]
fn hnsw_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 42, 4_098);
    let vector = ColumnMeta::new(ColId::new(3), "embedding", SqlType::Vector);
    meta.column_li.push(vector);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(
      &mut writer,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("alpha".into())),
        (ColId::new(3), OwnedDatum::Vector(vec![1.0_f32, 0.0, 0.0])),
      ],
    )?;
    writer.commit().await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut index = IndexMeta::new(
      IndexId::new(22),
      "idx_hnsw",
      FIRST_USER_OID + 61,
      vec![ColId::new(3)],
    );
    index.kind = IndexKind::Hnsw { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let report = executor
      .create_index_hnsw(
        &meta,
        index,
        ColId::new(1),
        8,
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
    assert_eq!(report.backfilled_n, 1);
    assert!(
      safe_point.armed(),
      "the HNSW build never armed a GC barrier"
    );
    assert!(
      safe_point.released(),
      "the HNSW build never released its GC barrier"
    );
    Ok(())
  })
}
