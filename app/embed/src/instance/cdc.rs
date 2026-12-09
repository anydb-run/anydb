//! Ordered catalog CDC feed and its projection onto worker invalidations.
//!
//! The Infra core owns exactly one [`CdcPipeline`] over the instance keyspace.
//! Every committed change is projected into one compact [`InvalidationKey`]
//! per affected cache family and published through the shared
//! [`ChangeWatcher`](anydb_cdc::ChangeWatcher), so no ad-hoc client or mesh ring
//! remains in the runtime assembly.

use anydb_base::{DatabaseId, EngineKind, SchemaId, TableId, TenantId, Tso};
use anydb_catalog::{
  CatalogInvalidation, MetaStream, SYS_AUTOID, SYS_META_DB, is_advisory_key, is_system_key,
  parse_autoid_key, table_boundary, table_id_of,
};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, CdcPipeline, Error as AnydbCdcError, InvalidationKey, PipelineCfg,
};
use anydb_kv::GrpcCdcSource;
#[cfg(feature = "mock")]
use anydb_kv::MockCluster;
use anydb_tenant::{TenantInvalidation, TenantInvalidationTarget, TenantStream};
use hio::{
  Either, JoinHandle,
  chan::{MAsyncRx, TryRecvErr, mpmc},
  select, spawn_local,
};
use hio_sync::AbortSource;
use ihash::HashMap;

use super::AnyDbInstance;
use crate::{
  config::AnyDbConfig,
  engine::{EngineCtx, RuntimeInvalidation},
  error::Error,
};

/// Depth of the poller-to-Infra ring.
const CDC_READY_CAP: usize = 4;

/// One result produced by the background poller.
type CdcReady = anydb_cdc::Result<CdcChangeBatch>;

/// Persistent ordered CDC feed consumed by the Infra core in either mock or real mode.
pub(crate) enum CdcFeed {
  /// In-memory mock CDC stream polled synchronously for deterministic tests.
  #[cfg(feature = "mock")]
  Mock(Box<CdcPipeline<MockCluster>>),
  /// Real gRPC TiCDC stream drained from a background poller.
  Grpc(GrpcFeed),
}

/// Background real-cluster poller and its ready-result ring.
pub(crate) struct GrpcFeed {
  /// Cancellation source raced by the background poll loop.
  abort: AbortSource,
  /// Ready batches and terminal failures produced by the poller.
  rx: MAsyncRx<mpmc::Ring<CdcReady>>,
  /// Local task owning the pipeline, aborted on shutdown and drop.
  task: Option<JoinHandle<()>>,
}

impl CdcFeed {
  /// Returns the next ordered batch, or `None` when the poller has nothing ready.
  ///
  /// The mock feed polls synchronously so mock tests stay deterministic. The
  /// real feed only drains its ready ring, so a slow PD region discovery never
  /// cancels or blocks the Infra loop.
  ///
  /// # Errors
  ///
  /// Forwards the pipeline abort, ordering or spill-buffer failure.
  pub(crate) async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    match self {
      #[cfg(feature = "mock")]
      Self::Mock(pipeline) => Box::pin(pipeline.poll()).await.map(Some),
      Self::Grpc(feed) => match feed.rx.try_recv() {
        Ok(Ok(batch)) => Ok(Some(batch)),
        Ok(Err(err)) => Err(err),
        Err(TryRecvErr::Empty) => Ok(None),
        Err(TryRecvErr::Closed) => Err(AnydbCdcError::Aborted),
      },
    }
  }

  /// Cancels the feed and stops its background poller.
  pub(crate) fn abort(&mut self) {
    match self {
      #[cfg(feature = "mock")]
      Self::Mock(pipeline) => pipeline.abort(),
      Self::Grpc(feed) => {
        feed.abort.abort();
        if let Some(task) = feed.task.take() {
          task.abort();
        }
      }
    }
  }
}

impl Drop for CdcFeed {
  fn drop(&mut self) {
    self.abort();
  }
}

/// Builds the Infra core's catalog feed when CDC is enabled.
///
/// The feed starts at `start_ts`, which a real cluster captures before its
/// catalog reload so no committed event is skipped. `filter_loop` stays off:
/// metadata written by inbound replication (`txn_source` 1..=15) still has to
/// invalidate worker caches, and the replication sink suppresses its own echo.
pub(crate) fn build_feed(cfg: &AnyDbConfig, engine: &EngineCtx, start_ts: Tso) -> Option<CdcFeed> {
  if !cfg.cdc_enabled {
    return None;
  }
  let mut pipeline_cfg = PipelineCfg::new(EngineKind::Pg, start_ts);
  pipeline_cfg.old_value = false;
  pipeline_cfg.filter_loop = false;
  // Every metadata row this feed invalidates lives in `SYS_META_DB..SYS_AUTOID`,
  // while user tables start at 1024. Restricting the TiKV subscription keeps a
  // YCSB row write out of the pipeline entirely.
  pipeline_cfg = pipeline_cfg.with_key_range(
    table_boundary(SYS_META_DB),
    table_boundary(SYS_AUTOID.saturating_add(1)),
  );
  if let Some(client) = engine.tikv_client() {
    return Some(CdcFeed::Grpc(spawn_grpc_feed(CdcPipeline::from_client(
      client,
      pipeline_cfg,
    ))));
  }
  // The mock accessor is compiled only with this crate's `mock` feature,
  // while `KvBackend::Mock` can appear earlier through feature unification.
  #[cfg(feature = "mock")]
  if let Some(cluster) = engine.mock_cluster() {
    return Some(CdcFeed::Mock(Box::new(CdcPipeline::new(
      cluster.clone(),
      engine.keyspace.clone(),
      pipeline_cfg,
    ))));
  }
  None
}

/// Spawns the persistent poller of one real TiCDC feed.
///
/// Only the poller awaits `EventFeedV2`; the Infra loop drains its ready ring,
/// so a long PD region registration never cancels the gRPC stream.
fn spawn_grpc_feed(pipeline: CdcPipeline<GrpcCdcSource>) -> GrpcFeed {
  let abort = AbortSource::new();
  let token = abort.token();
  let (tx, rx) = mpmc::bounded_async(CDC_READY_CAP);
  let task = spawn_local(async move {
    let mut pipeline = pipeline;
    loop {
      let result = match select(pipeline.poll(), token.aborted()).await {
        Either::Left(result) => result,
        Either::Right(()) => {
          pipeline.abort();
          break;
        }
      };
      let terminal = result.is_err();
      if tx.send(result).await.is_err() || terminal {
        break;
      }
    }
  });
  GrpcFeed {
    abort,
    rx,
    task: Some(task),
  }
}

impl AnyDbInstance {
  /// Marks every catalog cache dirty and restarts the feed after a poll failure.
  pub(crate) fn recover_cdc(&mut self, err: anydb_cdc::Error) -> Error {
    let ts = Tso::new(self.cdc_checkpoint);
    log::warn!(
      "anydb: catalog CDC feed failed, rebuilding from checkpoint {}: {err}",
      ts.get()
    );
    let _ = self
      .engine
      .apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
    let _ = self.publish_key(InvalidationKey::All, ts);
    self.cdc = build_feed(&self.cfg, &self.engine, ts);
    Error::Cdc(err)
  }
}

/// Projects one committed change onto every cache family it invalidates.
///
/// Control-plane tenant rows and `SYS_AUTOID` watermarks stay out of the catalog
/// stream, so each change is routed to exactly one family. Object descriptors
/// carry their catalog epoch and reach the table, auto-increment and partition
/// handlers through a single [`InvalidationKey::Table`] message.
pub(crate) fn push_change_invalidation_li(change: &CdcChange, out_li: &mut Vec<InvalidationKey>) {
  let key = change.key.as_slice();
  // User rows never invalidate a catalog or tenant cache. Rejecting them by
  // their reserved-table id keeps the three metadata decoders off the data
  // path, so a YCSB row write cannot reach `reload_catalog`.
  if !is_system_key(key) {
    return;
  }
  // The advisory-lock table sits outside the metadata window on purpose: its
  // lease churn must wake blocking waiters on peers without clearing any cached
  // descriptor. A release deletes the durable row, so only that delete can
  // unblock a peer.
  if is_advisory_key(key) {
    if change.value.is_none() {
      out_li.push(InvalidationKey::Advisory);
    }
    return;
  }
  if let Some(msg) = TenantStream::invalidation(key, change.commit_ts) {
    out_li.push(tenant_key(msg));
    return;
  }
  if let Some((tenant_id, db_id, seq_id)) = parse_autoid_key(key) {
    let watermark = change
      .value
      .as_deref()
      .and_then(|raw| <[u8; 8]>::try_from(raw).ok())
      .map(i64::from_be_bytes);
    out_li.push(InvalidationKey::AutoId {
      tenant_id: TenantId::new(tenant_id),
      db_id: DatabaseId::new(db_id),
      seq_id,
      watermark,
    });
    return;
  }
  let value = change.value.as_deref().unwrap_or(&[]);
  if let Some(msg) = MetaStream::invalidation_of(key, value) {
    let invalidation = if change.value.is_none()
      && table_id_of(key) == Some(SYS_META_DB)
      && let CatalogInvalidation::Database { tenant_id, db_id } = msg
    {
      InvalidationKey::DatabaseDropped {
        tenant_id: TenantId::new(tenant_id),
        db_id: DatabaseId::new(db_id),
      }
    } else {
      catalog_key(msg)
    };
    out_li.push(invalidation);
  }
}

/// Deduplication identity for collapsing raw CDC metadata bursts within one batch.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum CoalesceSlot {
  Exact(InvalidationKey),
  Table(TenantId, DatabaseId, SchemaId, TableId),
}

/// Coalesces one CDC batch into unique invalidations while preserving emit order.
///
/// A bulk DDL transaction (such as `CREATE DATABASE ... TEMPLATE ...`) emits
/// hundreds of rows targeting the same database, schema, or table. Collapsing
/// duplicates per batch keeps the worker invalidation mesh rings well below
/// capacity so unrelated databases never suffer an overflow `All` wipe.
pub(crate) fn coalesce_batch_invalidation_li(
  change_li: &[CdcChange],
  out_li: &mut Vec<(InvalidationKey, Tso)>,
) {
  out_li.clear();
  if change_li.is_empty() {
    return;
  }
  let mut slot_map: HashMap<CoalesceSlot, usize> = HashMap::default();
  let mut scratch: Vec<InvalidationKey> = Vec::new();
  // Walk backwards so each coalesced invalidation stays at its last commit
  // timestamp, keeping `out_li` monotonically ordered by `commit_ts`.
  for change in change_li.iter().rev() {
    scratch.clear();
    push_change_invalidation_li(change, &mut scratch);
    for &key in scratch.iter().rev() {
      match key {
        InvalidationKey::Table {
          tenant_id,
          db_id,
          schema_id,
          table_id,
          new_epoch,
        } => {
          let slot = CoalesceSlot::Table(tenant_id, db_id, schema_id, table_id);
          if let Some(&idx) = slot_map.get(&slot) {
            if let InvalidationKey::Table {
              new_epoch: prev_epoch,
              ..
            } = &mut out_li[idx].0
            {
              *prev_epoch = (*prev_epoch).max(new_epoch);
            }
          } else {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            slot_map.insert(slot, idx);
          }
        }
        _ => {
          let slot = CoalesceSlot::Exact(key);
          slot_map.entry(slot).or_insert_with(|| {
            let idx = out_li.len();
            out_li.push((key, change.commit_ts));
            idx
          });
        }
      }
    }
  }
  out_li.reverse();
}

/// Maps one tenant invalidation onto its compact wire form.
fn tenant_key(msg: TenantInvalidation) -> InvalidationKey {
  match msg.target {
    TenantInvalidationTarget::Tenant(tenant_id) => InvalidationKey::Tenant { tenant_id },
    TenantInvalidationTarget::NameHash(name_hash) => InvalidationKey::TenantName { name_hash },
    TenantInvalidationTarget::All => InvalidationKey::All,
  }
}

/// Maps one catalog invalidation onto its compact wire form.
fn catalog_key(msg: anydb_catalog::CatalogInvalidation) -> InvalidationKey {
  match msg {
    CatalogInvalidation::All { .. } => InvalidationKey::All,
    CatalogInvalidation::Table {
      tenant_id,
      db_id,
      schema_id,
      table_id,
      new_epoch,
    } => InvalidationKey::Table {
      tenant_id: TenantId::new(tenant_id),
      db_id: DatabaseId::new(db_id),
      schema_id: SchemaId::new(schema_id),
      table_id: TableId::new(table_id),
      new_epoch,
    },
    CatalogInvalidation::Schema {
      tenant_id,
      db_id,
      schema_id,
    } => InvalidationKey::Schema {
      tenant_id: TenantId::new(tenant_id),
      db_id: DatabaseId::new(db_id),
      schema_id: SchemaId::new(schema_id),
    },
    CatalogInvalidation::Database { tenant_id, db_id } => InvalidationKey::Database {
      tenant_id: TenantId::new(tenant_id),
      db_id: DatabaseId::new(db_id),
    },
  }
}
