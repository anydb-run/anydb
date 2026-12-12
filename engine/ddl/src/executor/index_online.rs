//! Online CREATE INDEX entry points.

use anydb_base::{ColId, tso_physical_ms};
use anydb_catalog::{IndexKind, IndexMeta, TableMeta};
use anydb_kv::KvClient;

use super::{
  CreateIndexReport, DdlCall, DdlExecutor, GinBackfillHost, HnswBuildCall, HnswBuildTarget,
  IndexBuildReq, NoGinHost,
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
      .create_index_inner(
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
      .create_index_inner(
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

  /// Runs one online index build with an optional HNSW physical target.
  async fn create_index_inner<G: GinBackfillHost>(
    &self,
    spec: CreateIndexCall<'_>,
    call: DdlCall<'_>,
    gin: &mut G,
    hnsw_target: Option<HnswBuildTarget>,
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
    let shard = self.queue.shard_of(meta.tenant_id.get());
    let lease = self
      .queue
      .try_lease(shard, budget)
      .await
      .ok_or(Error::LeaseLost)?;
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
          if let Err(rollback) = self
            .rollback_index(meta, index.index_id, &lease, call, hnsw_target)
            .await
          {
            log::warn!("index rollback failed: {rollback}");
          }
          job.state = DdlJobState::Failed;
          if let Err(archive) = self.queue.archive(&job, &lease, budget).await {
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
    match self.queue.release(&lease, budget).await {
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
