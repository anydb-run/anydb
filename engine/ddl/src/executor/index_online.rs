//! Online `CREATE INDEX` entry points.

use anydb_base::{ColId, hlc_to_tso_u64};
use anydb_catalog::{IndexKind, IndexMeta, TableMeta, handle_col};
use anydb_spi_kv::{KvStore, KvTxn};
use hio_exec::cold_pin;

use super::{
  CreateIndexReport, DdlCall, DdlExecutor, GinBackfillHost, HnswBuildCall, HnswBuildTarget,
  IndexBuildReq, NoGinHost, SafePointReq, detached_abort,
  index::{ResumeIndexCall, cleanup_budget},
  index_build::{HnswUsageLog, IndexBuild, validate_build},
  validate_column_li, validate_table,
};
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
  job::{DdlJob, DdlJobState, DdlKind, JobCheckpoint},
};

/// Inputs of one online index build call.
struct CreateIndexCall<'a> {
  meta: &'a TableMeta,
  index: IndexMeta,
  handle_col: ColId,
  batch: u32,
  usage_log: Option<&'a HnswUsageLog>,
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Resumes one claimed `CREATE INDEX` job from its durable cursor.
  pub async fn resume_index<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, DdlCall<'_>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq {
      safe_point,
      req: call,
    } = req;
    self
      .resume_index_with_gin(
        meta,
        job,
        handle_col,
        batch,
        SafePointReq {
          safe_point,
          req: IndexBuildReq {
            call,
            gin: &mut NoGinHost,
          },
        },
      )
      .await
  }

  /// Resumes one claimed `CREATE INDEX` job with a host-owned GIN builder.
  pub async fn resume_index_with_gin<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, IndexBuildReq<'_, G>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    self
      .resume_index_inner(
        ResumeIndexCall {
          meta,
          job,
          handle_col,
          batch,
          preserve_on_abort: false,
        },
        safe_point,
        req,
      )
      .await
  }

  /// Builds one secondary index online through the forward-only phases.
  #[inline(never)]
  pub async fn create_index<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, DdlCall<'_>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq {
      safe_point,
      req: call,
    } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
          usage_log: None,
        },
        call,
        &mut NoGinHost,
        None,
        safe_point,
      )
      .await
  }

  /// Builds one secondary index with a host-owned GIN builder.
  #[inline(never)]
  pub async fn create_index_with_gin<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, IndexBuildReq<'_, G>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    let IndexBuildReq { call, gin } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
          usage_log: None,
        },
        call,
        gin,
        None,
        safe_point,
      )
      .await
  }

  /// Builds one partitioned HNSW index into an explicit physical key space.
  ///
  /// Every leaf partition stores its historical rows in the parent physical
  /// graph, so the caller passes the parent identity here instead of letting
  /// the executor derive it from the leaf descriptor.
  #[inline(never)]
  pub async fn create_index_hnsw<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, HnswBuildCall<'_>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
          usage_log: None,
        },
        req.call,
        &mut NoGinHost,
        Some(req.target),
        safe_point,
      )
      .await
  }

  /// Builds one HNSW index while collecting signed graph byte deltas for both
  /// successful and failed builds.
  #[inline(never)]
  pub async fn create_index_hnsw_observed<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    req: SafePointReq<'_, HnswBuildCall<'_>, P>,
    usage_log: &HnswUsageLog,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col: handle_col(meta),
          batch: 1_024,
          usage_log: Some(usage_log),
        },
        req.call,
        &mut NoGinHost,
        Some(req.target),
        safe_point,
      )
      .await
  }

  /// Runs one online index build with an explicit GC safe-point barrier and
  /// optional HNSW physical target.
  #[inline(never)]
  async fn create_index_inner<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    spec: CreateIndexCall<'_>,
    call: DdlCall<'_>,
    gin: &mut G,
    hnsw_target: Option<HnswBuildTarget>,
    safe_point: &P,
  ) -> Result<CreateIndexReport> {
    let CreateIndexCall {
      meta,
      index,
      handle_col,
      batch,
      usage_log,
    } = spec;
    let DdlCall { budget, .. } = call;
    validate_table(meta)?;
    validate_column_li(meta)?;
    validate_build(meta, &index, handle_col, batch)?;
    if matches!(index.kind, IndexKind::Gin { .. }) {
      gin.validate()?;
    }
    let lease = self
      .queue
      .try_table_lease(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let shard = lease.shard();
    let outcome = async {
      let deadline = budget.effective_deadline_checked()?;
      let probe = self.backend().begin(deadline).await?;
      let start_ts = hlc_to_tso_u64(probe.start_ts());
      let _ = probe.rollback().await;
      let start_ts = start_ts?;
      let raw_id = self
        .alloc
        .next_ddl_job_id(meta.org_id, anydb_base::tso_physical_ms(start_ts), budget)
        .await?;
      let job_id = u64::try_from(raw_id).map_err(|_| Error::InvalidTable("DDL job id overflow"))?;
      let mut job = DdlJob::new(
        job_id,
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
        DdlKind::CreateIndex,
      );
      job.set_checkpoint(&JobCheckpoint {
        object_id: index.index_id.get(),
        cursor: Vec::new(),
        applied_n: 0,
        index: Some(index.clone()),
      })?;
      job.state = DdlJobState::Running;
      self.queue.submit(&job, &lease, budget).await?;
      match cold_pin(|| {
        self.run_index_job(
          IndexBuild {
            meta,
            index: &index,
            handle_col,
            batch,
            hnsw_target,
            safe_point: Some(safe_point),
            usage_log,
          },
          &mut job,
          &lease,
          call,
          gin,
        )
      })
      .await
      {
        Ok(mut report) => {
          job.state = DdlJobState::Done;
          cold_pin(|| self.queue.archive(&job, &lease, budget)).await?;
          report.job_id = job.job_id;
          report.shard = shard;
          Ok(report)
        }
        // The shard now belongs to another worker that may be resuming this
        // build; rolling back would delete the index it is still building and
        // archiving would hide its active job row.
        Err(Error::LeaseLost) => Err(Error::LeaseLost),
        Err(err) => {
          // The statement budget that failed the build is usually expired by
          // now; the rollback and the archive must run on a fresh budget or a
          // half-built index stays pinned in its last phase.
          let cleanup_abort = detached_abort();
          let cleanup = DdlCall {
            budget: cleanup_budget(),
            abort: &cleanup_abort,
          };
          if let Err(rollback) =
            cold_pin(|| self.rollback_index(meta, index.index_id, &lease, cleanup, hnsw_target))
              .await
          {
            log::warn!("index rollback failed: {rollback}");
          }
          job.state = DdlJobState::Failed;
          if let Err(archive) =
            cold_pin(|| self.queue.archive(&job, &lease, cleanup_budget())).await
          {
            log::warn!(
              "failed DDL job {} on shard {shard} could not be archived: {archive}",
              job.job_id
            );
          }
          Err(err)
        }
      }
    }
    .await;
    match cold_pin(|| self.queue.release_table(&lease, cleanup_budget())).await {
      Ok(()) => outcome,
      Err(release) => match outcome {
        Ok(_) => Err(release),
        Err(err) => {
          log::warn!("DDL lease release failed after a failed index build: {release}");
          Err(err)
        }
      },
    }
  }
}
