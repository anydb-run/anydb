//! Compile-time pipeline of one online secondary-index build.
//!
//! A build starts in [`Absent`] and may only advance through
//! [`DeleteOnly`], [`WriteOnly`], [`WriteReorg`] and [`Backfilled`] to
//! [`Public`]. Every transition consumes the current stage, so skipping the
//! convergence barrier or publishing before the historical rows are backfilled
//! does not compile. The persisted [`IndexState`] is written once per
//! transition.

use core::marker::PhantomData;

use anydb_base::{ColId, IndexId, TimeoutBudget};
use anydb_catalog::{IndexKind, IndexMeta, IndexState, TableMeta};
use anydb_spi_kv::KvStore;
use anydb_store::TableStore;
use hio_exec::cold_pin;
use hio_sync::AbortToken;

use super::{
  CreateIndexReport, DdlExecutor, GinBackfillHost, HnswBuildTarget,
  family::FamilyBuild,
  hnsw::HnswBackfillRun,
  index_build::{BackfillCtx, BackfillRun, HnswUsageLog, backfill_projection},
  set_index_state,
};
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
  job::{DdlJob, TableLease},
};

/// Index is not present in the descriptor yet.
pub(super) struct Absent;
/// Old rows may still reference the index; new writes only delete.
pub(super) struct DeleteOnly;
/// New writes maintain the index; the optimizer cannot see it.
pub(super) struct WriteOnly;
/// New writes maintain the index while historical rows are backfilled.
pub(super) struct WriteReorg;
/// Historical rows are backfilled, so publication is now allowed.
pub(super) struct Backfilled;

/// Persisted state each pipeline stage maps to.
pub(super) trait StageState {
  /// Descriptor state written when the stage is persisted.
  const STATE: IndexState;
}

impl StageState for Absent {
  const STATE: IndexState = IndexState::Absent;
}

impl StageState for DeleteOnly {
  const STATE: IndexState = IndexState::DeleteOnly;
}

impl StageState for WriteOnly {
  const STATE: IndexState = IndexState::WriteOnly;
}

impl StageState for WriteReorg {
  const STATE: IndexState = IndexState::WriteReorg;
}

impl StageState for Backfilled {
  const STATE: IndexState = IndexState::WriteReorg;
}

/// One descriptor pinned to a pipeline stage.
pub(super) struct IndexBuildStage<S: StageState> {
  meta: TableMeta,
  index_id: IndexId,
  backfilled_n: usize,
  backfilled_byte: u64,
  _stage: PhantomData<S>,
}

impl<S: StageState> IndexBuildStage<S> {
  /// Resumes one build at the persisted stage `S`.
  pub(super) fn resume(meta: TableMeta, index_id: IndexId) -> Self {
    Self {
      meta,
      index_id,
      backfilled_n: 0,
      backfilled_byte: 0,
      _stage: PhantomData,
    }
  }

  /// Borrows the index descriptor.
  pub(super) fn index(&self) -> Result<&IndexMeta> {
    self
      .meta
      .index(self.index_id)
      .ok_or(Error::InvalidTable("index disappeared from the descriptor"))
  }

  /// Moves the descriptor to the next stage without losing build counters.
  fn transition<N: StageState>(self) -> IndexBuildStage<N> {
    IndexBuildStage {
      meta: self.meta,
      index_id: self.index_id,
      backfilled_n: self.backfilled_n,
      backfilled_byte: self.backfilled_byte,
      _stage: PhantomData,
    }
  }

  /// Turns a published stage into the public report.
  fn into_report(self, commit_ts: u64) -> CreateIndexReport {
    CreateIndexReport {
      meta: self.meta,
      commit_ts,
      backfilled_n: self.backfilled_n,
      backfilled_byte: self.backfilled_byte,
      job_id: 0,
      shard: 0,
    }
  }
}

/// Entry stage for an index that is absent from the descriptor or not created
/// yet. `pending` is `Some` when the descriptor has no row to update.
pub(super) struct AbsentStage {
  pub(super) stage: IndexBuildStage<Absent>,
  pub(super) pending: Option<IndexMeta>,
}

/// Inputs shared by every stage of one build.
pub(super) struct StageRun<'a, 'b, B: KvStore, G, P: SafePointPlane> {
  pub(super) job: &'a mut DdlJob,
  pub(super) lease: &'a TableLease<'b, B>,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  pub(super) batch: u32,
  pub(super) hnsw_target: Option<HnswBuildTarget>,
  pub(super) safe_point: Option<&'a P>,
  pub(super) gin: &'a mut G,
  pub(super) handle_col: ColId,
  pub(super) usage_log: Option<&'a HnswUsageLog>,
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Runs an absent index through every forward stage.
  #[inline(never)]
  pub(super) async fn run_from_absent<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    stage: AbsentStage,
    run: &mut StageRun<'_, '_, B, G, P>,
  ) -> Result<CreateIndexReport> {
    let stage = cold_pin(|| self.advance_absent(stage, run.lease, run.budget, run.abort)).await?;
    cold_pin(|| self.run_from_delete_only(stage, run)).await
  }

  /// Runs a delete-only index through the remaining forward stages.
  #[inline(never)]
  pub(super) async fn run_from_delete_only<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    stage: IndexBuildStage<DeleteOnly>,
    run: &mut StageRun<'_, '_, B, G, P>,
  ) -> Result<CreateIndexReport> {
    let stage =
      cold_pin(|| self.advance_delete_only(stage, run.lease, run.budget, run.abort)).await?;
    cold_pin(|| self.run_from_write_only(stage, run)).await
  }

  /// Runs a write-only index through the remaining forward stages.
  #[inline(never)]
  pub(super) async fn run_from_write_only<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    stage: IndexBuildStage<WriteOnly>,
    run: &mut StageRun<'_, '_, B, G, P>,
  ) -> Result<CreateIndexReport> {
    let stage =
      cold_pin(|| self.advance_write_only(stage, run.lease, run.budget, run.abort)).await?;
    cold_pin(|| self.run_from_write_reorg(stage, run)).await
  }

  /// Backfills a reorg index and publishes it only after the rows are copied.
  #[inline(never)]
  pub(super) async fn run_from_write_reorg<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    stage: IndexBuildStage<WriteReorg>,
    run: &mut StageRun<'_, '_, B, G, P>,
  ) -> Result<CreateIndexReport> {
    let mut stage = cold_pin(|| self.backfill_write_reorg(stage, run)).await?;
    let commit_ts =
      cold_pin(|| self.publish_backfilled(&mut stage, run.lease, run.budget, run.abort)).await?;
    Ok(stage.into_report(commit_ts))
  }

  /// Persists [`IndexState::DeleteOnly`] for an absent descriptor row.
  async fn advance_absent(
    &self,
    stage: AbsentStage,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<IndexBuildStage<DeleteOnly>> {
    let AbsentStage { mut stage, pending } = stage;
    match stage.meta.index(stage.index_id) {
      Some(existing) if existing.state == IndexState::Absent => {
        set_index_state(&mut stage.meta, stage.index_id, IndexState::DeleteOnly)?;
      }
      Some(_) => return Err(Error::InvalidTable("index build stage mismatch")),
      None => {
        let mut fresh = pending.ok_or(Error::InvalidTable(
          "missing pending index descriptor for an absent build",
        ))?;
        fresh.state = IndexState::DeleteOnly;
        stage.meta.index_li.push(fresh);
      }
    }
    self
      .write_table_cas_fenced(&mut stage.meta, lease, budget, abort)
      .await?;
    Ok(IndexBuildStage::resume(stage.meta, stage.index_id))
  }

  /// Persists [`IndexState::WriteOnly`] and returns the next stage.
  async fn advance_delete_only(
    &self,
    stage: IndexBuildStage<DeleteOnly>,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<IndexBuildStage<WriteOnly>> {
    finish_advance(self, stage, lease, budget, abort).await
  }

  /// Persists [`IndexState::WriteReorg`] and returns the next stage.
  async fn advance_write_only(
    &self,
    stage: IndexBuildStage<WriteOnly>,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<IndexBuildStage<WriteReorg>> {
    finish_advance(self, stage, lease, budget, abort).await
  }

  /// Backfills every historical row before publication.
  #[inline(never)]
  async fn backfill_write_reorg<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    mut stage: IndexBuildStage<WriteReorg>,
    run: &mut StageRun<'_, '_, B, G, P>,
  ) -> Result<IndexBuildStage<Backfilled>> {
    let reorg_index = stage.index()?.clone();
    let store = TableStore::new(stage.meta.clone(), run.handle_col)?;
    let family = FamilyBuild {
      meta: &stage.meta,
      index: &reorg_index,
      store: &store,
    };
    let backfill = BackfillRun {
      batch: run.batch,
      budget: run.budget,
      abort: run.abort,
      safe_point: run.safe_point,
    };
    let (backfilled_n, backfilled_byte) = match &reorg_index.kind {
      IndexKind::BTree => {
        let projection = backfill_projection(&stage.meta, &reorg_index, &store)?;
        let spec = store.prepare_backfill(&reorg_index)?;
        cold_pin(|| {
          self.backfill_index(
            BackfillCtx {
              store: &store,
              index: &reorg_index,
              spec: &spec,
              projection: &projection,
            },
            &mut *run.job,
            run.lease,
            backfill,
          )
        })
        .await?
      }
      IndexKind::Hnsw { .. } => {
        let backfill = HnswBackfillRun {
          run: backfill,
          usage_log: run.usage_log,
        };
        cold_pin(|| self.backfill_hnsw(family, run.hnsw_target, &mut *run.job, run.lease, backfill))
          .await?
      }
      IndexKind::Gin { .. } => {
        let backfilled_n =
          cold_pin(|| self.backfill_gin(family, &mut *run.job, run.lease, backfill, &mut *run.gin))
            .await?;
        (backfilled_n, 0)
      }
    };
    stage.backfilled_n = backfilled_n;
    stage.backfilled_byte = backfilled_byte;
    Ok(stage.transition())
  }

  /// Persists [`IndexState::Public`] once the backfill stage is complete.
  #[inline(never)]
  async fn publish_backfilled(
    &self,
    stage: &mut IndexBuildStage<Backfilled>,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u64> {
    set_index_state(&mut stage.meta, stage.index_id, IndexState::Public)?;
    self
      .write_table_cas_fenced(&mut stage.meta, lease, budget, abort)
      .await
  }
}

/// Persists one forward transition after verifying the persisted state.
#[inline(never)]
async fn finish_advance<B: KvStore + Clone, W: super::LocalWatermarkSource, S, N>(
  executor: &DdlExecutor<B, W>,
  stage: IndexBuildStage<S>,
  lease: &TableLease<'_, B>,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<IndexBuildStage<N>>
where
  S: StageState,
  N: StageState,
{
  let mut meta = stage.meta;
  let index = meta
    .index(stage.index_id)
    .ok_or(Error::InvalidTable("index disappeared from the descriptor"))?;
  if index.state != S::STATE {
    return Err(Error::InvalidTable("index build stage mismatch"));
  }
  set_index_state(&mut meta, stage.index_id, N::STATE)?;
  executor
    .write_table_cas_fenced(&mut meta, lease, budget, abort)
    .await?;
  Ok(IndexBuildStage::resume(meta, stage.index_id))
}

/// Builds the report for an index that was already public.
pub(super) fn public_report(meta: TableMeta) -> CreateIndexReport {
  CreateIndexReport {
    meta,
    commit_ts: 0,
    backfilled_n: 0,
    backfilled_byte: 0,
    job_id: 0,
    shard: 0,
  }
}
