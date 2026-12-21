//! Online CREATE INDEX entry points.

use anydb_base::{ColId, tso_physical_ms};
use anydb_catalog::{IndexKind, IndexMeta, TableMeta};
use anydb_kv::{GcPd, KvClient};

use super::{
  CreateIndexReport, DdlCall, DdlExecutor, GinBackfillHost, HnswBuildCall, HnswBuildTarget,
  IndexBuildReq, NoGinHost, SafePointReq,
  index::cleanup_budget,
  index_build::{HnswUsageLog, IndexBuild, validate_build},
};
use crate::{
  error::{Error, Result},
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

impl<B: KvClient> DdlExecutor<B> {
  /// Resumes one claimed `CREATE INDEX` job from its durable cursor.
  pub async fn resume_index<P: GcPd>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, DdlCall<'_>, P>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let SafePointReq { pd, req: call } = req;
    self
      .resume_index_with_gin(
        meta,
        job,
        handle_col,
        batch,
        SafePointReq {
          pd,
          req: IndexBuildReq {
            call,
            gin: &mut NoGinHost,
          },
        },
      )
      .await
  }

  /// Resumes one claimed `CREATE INDEX` job with a host-owned GIN builder.
  pub async fn resume_index_with_gin<G: GinBackfillHost, P: GcPd>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, IndexBuildReq<'_, G>, P>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let SafePointReq { pd, req } = req;
    self
      .resume_index_inner(
        super::index::ResumeIndexCall {
          meta,
          job,
          handle_col,
          batch,
          preserve_on_abort: false,
        },
        pd,
        req,
      )
      .await
  }

  /// Builds one secondary index online through the forward-only phases.
  pub async fn create_index<P: GcPd>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, DdlCall<'_>, P>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let SafePointReq { pd, req: call } = req;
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
        pd,
      )
      .await
  }

  /// Builds one secondary index with a host-owned GIN builder.
  pub async fn create_index_with_gin<G: GinBackfillHost, P: GcPd>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, IndexBuildReq<'_, G>, P>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let SafePointReq { pd, req } = req;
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
        pd,
      )
      .await
  }

  /// Builds one partitioned HNSW index into an explicit physical key space.
  ///
  /// Every leaf partition stores its historical rows in the parent physical
  /// graph, so the caller passes the parent identity here instead of letting
  /// the executor derive it from the leaf descriptor.
  pub async fn create_index_hnsw<P: GcPd>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, HnswBuildCall<'_>, P>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let SafePointReq { pd, req } = req;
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
        pd,
      )
      .await
  }

  /// Builds one HNSW index while collecting signed graph byte deltas for both
  /// successful and failed builds.
  pub async fn create_index_hnsw_observed<P: GcPd>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    req: SafePointReq<'_, HnswBuildCall<'_>, P>,
    usage_log: &HnswUsageLog,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let SafePointReq { pd, req } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col: super::handle_col(meta),
          batch: 1_024,
          usage_log: Some(usage_log),
        },
        req.call,
        &mut NoGinHost,
        Some(req.target),
        pd,
      )
      .await
  }

  /// Runs one online index build with an explicit PD GC barrier and
  /// optional HNSW physical target.
  async fn create_index_inner<G: GinBackfillHost, P: GcPd>(
    &self,
    spec: CreateIndexCall<'_>,
    call: DdlCall<'_>,
    gin: &mut G,
    hnsw_target: Option<HnswBuildTarget>,
    pd: &P,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let CreateIndexCall {
      meta,
      index,
      handle_col,
      batch,
      usage_log,
    } = spec;
    let DdlCall { budget, .. } = call;
    super::validate_table(meta)?;
    super::validate_column_li(meta)?;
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
      let start_ts = self.backend().tso().await?;
      let raw_id = self
        .alloc
        .next_ddl_job_id(meta.org_id, tso_physical_ms(start_ts), budget)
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
      match self
        .run_index_job(
          IndexBuild {
            meta,
            index: &index,
            handle_col,
            batch,
            hnsw_target,
            pd: Some(pd),
            usage_log,
          },
          &mut job,
          &lease,
          call,
          gin,
        )
        .await
      {
        Ok(mut report) => {
          job.state = DdlJobState::Done;
          self.queue.archive(&job, &lease, budget).await?;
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
          let cleanup_abort = super::detached_abort();
          let cleanup = DdlCall {
            budget: cleanup_budget(),
            abort: &cleanup_abort,
          };
          if let Err(rollback) = self
            .rollback_index(meta, index.index_id, &lease, cleanup, hnsw_target)
            .await
          {
            log::warn!("index rollback failed: {rollback}");
          }
          job.state = DdlJobState::Failed;
          if let Err(archive) = self.queue.archive(&job, &lease, cleanup_budget()).await {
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
    match self.queue.release_table(&lease, cleanup_budget()).await {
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
