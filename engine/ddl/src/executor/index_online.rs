//! Online CREATE INDEX entry points.

use anydb_base::{ColId, tso_physical_ms};
use anydb_catalog::{IndexKind, IndexMeta, TableMeta};
use anydb_kv::{GcPd, KvClient};

use super::{
  CreateIndexReport, DdlCall, DdlExecutor, GinBackfillHost, HnswBuildCall, HnswBuildTarget,
  IndexBuildReq, NoGinHost, SafePointReq,
  index::cleanup_budget,
  index_build::{IndexBuild, validate_build},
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
}

impl<B: KvClient> DdlExecutor<B> {
  /// Resumes one claimed `CREATE INDEX` job from its durable cursor.
  pub async fn resume_index(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    call: DdlCall<'_>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    self
      .resume_index_with_gin(
        meta,
        job,
        handle_col,
        batch,
        IndexBuildReq {
          call,
          gin: &mut NoGinHost,
        },
      )
      .await
  }

  /// Resumes one claimed `CREATE INDEX` job with a host-owned GIN builder.
  pub async fn resume_index_with_gin<G: GinBackfillHost>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: IndexBuildReq<'_, G>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    self
      .resume_index_inner::<G, super::safepoint::NoPd>(
        super::index::ResumeIndexCall {
          meta,
          job,
          handle_col,
          batch,
          preserve_on_abort: false,
        },
        None,
        req,
      )
      .await
  }

  /// Resumes one claimed `CREATE INDEX` job while pinning the GC safe point.
  pub async fn resume_index_pd<P: GcPd>(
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
        Some(pd),
        IndexBuildReq {
          call: req,
          gin: &mut NoGinHost,
        },
      )
      .await
  }

  /// Resumes one claimed `CREATE INDEX` job with a host-owned GIN builder and
  /// a GC safe-point barrier.
  pub async fn resume_index_with_gin_pd<G: GinBackfillHost, P: GcPd>(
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
        Some(pd),
        req,
      )
      .await
  }

  /// Builds one secondary index online through the forward-only phases.
  pub async fn create_index(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    call: DdlCall<'_>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    self
      .create_index_with_gin(
        meta,
        index,
        handle_col,
        batch,
        IndexBuildReq {
          call,
          gin: &mut NoGinHost,
        },
      )
      .await
  }

  /// Builds one secondary index with a host-owned GIN builder.
  pub async fn create_index_with_gin<G: GinBackfillHost>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: IndexBuildReq<'_, G>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let IndexBuildReq { call, gin } = req;
    self
      .create_index_inner::<G, super::safepoint::NoPd>(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
        },
        call,
        gin,
        None,
        None,
      )
      .await
  }

  /// Builds one partitioned HNSW index into an explicit physical key space.
  ///
  /// Every leaf partition stores its historical rows in the parent physical
  /// graph, so the caller passes the parent identity here instead of letting
  /// the executor derive it from the leaf descriptor.
  pub async fn create_index_hnsw(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: HnswBuildCall<'_>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    self
      .create_index_inner::<super::NoGinHost, super::safepoint::NoPd>(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
        },
        req.call,
        &mut NoGinHost,
        Some(req.target),
        None,
      )
      .await
  }

  /// Builds one secondary index while pinning the GC safe point.
  pub async fn create_index_pd<P: GcPd>(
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
    let SafePointReq { pd, req } = req;
    self
      .create_index_pd_inner(
        pd,
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
        },
        req,
        &mut NoGinHost,
        None,
      )
      .await
  }

  /// Builds one secondary index with a host-owned GIN builder and a GC
  /// safe-point barrier.
  pub async fn create_index_with_gin_pd<G: GinBackfillHost, P: GcPd>(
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
      .create_index_pd_inner(
        pd,
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
        },
        call,
        gin,
        None,
      )
      .await
  }

  /// Builds one partitioned HNSW index with a GC safe-point barrier.
  pub async fn create_index_hnsw_pd<P: GcPd>(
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
      .create_index_pd_inner(
        pd,
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
        },
        req.call,
        &mut NoGinHost,
        Some(req.target),
      )
      .await
  }

  /// Runs one build with a real safe-point barrier.
  async fn create_index_pd_inner<G: GinBackfillHost, P: GcPd>(
    &self,
    pd: &P,
    spec: CreateIndexCall<'_>,
    call: DdlCall<'_>,
    gin: &mut G,
    hnsw_target: Option<HnswBuildTarget>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    self
      .create_index_inner(spec, call, gin, hnsw_target, Some(pd))
      .await
  }

  /// Runs one online index build with an optional HNSW physical target.
  async fn create_index_inner<G: GinBackfillHost, P: GcPd>(
    &self,
    spec: CreateIndexCall<'_>,
    call: DdlCall<'_>,
    gin: &mut G,
    hnsw_target: Option<HnswBuildTarget>,
    pd: Option<&P>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let CreateIndexCall {
      meta,
      index,
      handle_col,
      batch,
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
        meta.tenant_id.get(),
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
        .next_ddl_job_id(meta.tenant_id, tso_physical_ms(start_ts), budget)
        .await?;
      let job_id = u64::try_from(raw_id).map_err(|_| Error::InvalidTable("DDL job id overflow"))?;
      let mut job = DdlJob::new(
        job_id,
        meta.tenant_id.get(),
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
      // Let a recovery scan observe the durable job before the first
      // descriptor commit.
      for _ in 0..64 {
        hio::yield_now().await;
      }
      match self
        .run_index_job(
          IndexBuild {
            meta,
            index: &index,
            handle_col,
            batch,
            hnsw_target,
            pd,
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
          // Expose the published-but-unarchived state to a recovery worker.
          for _ in 0..64 {
            hio::yield_now().await;
          }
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
