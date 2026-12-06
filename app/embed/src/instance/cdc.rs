//! Ordered catalog CDC feed and its projection onto worker invalidations.
//!
//! The Infra core owns exactly one [`CdcPipeline`] over the instance keyspace.
//! Every committed change is projected into one compact [`InvalidationKey`]
//! per affected cache family and published through the shared
//! [`ChangeWatcher`](anydb_cdc::ChangeWatcher), so no ad-hoc client or mesh ring
//! remains in the runtime assembly.

use anydb_base::{DatabaseId, EngineKind, SchemaId, TableId, TenantId, Tso};
use anydb_catalog::{MetaStream, autoid_parts};
use anydb_cdc::{CdcChange, CdcChangeBatch, CdcPipeline, InvalidationKey, PipelineCfg};
use anydb_kv::{GrpcCdcSource, MockCluster};
use anydb_tenant::{TenantInvalidation, TenantInvalidationTarget, TenantStream};

use crate::{config::AnyDbConfig, engine::EngineCtx};

/// Persistent ordered CDC feed consumed by the Infra core in either mock or real mode.
pub(crate) enum CdcFeed {
  /// In-memory mock CDC stream.
  Mock(Box<CdcPipeline<MockCluster>>),
  /// Real gRPC TiCDC stream.
  Grpc(Box<CdcPipeline<GrpcCdcSource>>),
}

impl CdcFeed {
  /// Polls one ordered transaction-aligned batch.
  ///
  /// # Errors
  ///
  /// Forwards the pipeline abort, ordering or spill-buffer failure.
  pub(crate) async fn poll(&mut self) -> anydb_cdc::Result<CdcChangeBatch> {
    match self {
      Self::Mock(pipeline) => Box::pin(pipeline.poll()).await,
      Self::Grpc(pipeline) => Box::pin(pipeline.poll()).await,
    }
  }
}

/// Builds the Infra core's catalog feed when CDC is enabled.
pub(crate) fn build_feed(cfg: &AnyDbConfig, engine: &EngineCtx) -> Option<CdcFeed> {
  if !cfg.cdc_enabled {
    return None;
  }
  let mut pipeline_cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO);
  pipeline_cfg.old_value = false;
  if let Some(client) = &engine.real_client {
    Some(CdcFeed::Grpc(Box::new(CdcPipeline::from_client(
      client,
      pipeline_cfg,
    ))))
  } else {
    Some(CdcFeed::Mock(Box::new(CdcPipeline::new(
      engine.cluster.clone(),
      engine.keyspace.clone(),
      pipeline_cfg,
    ))))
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
  if let Some(msg) = TenantStream::invalidation(key, change.commit_ts) {
    out_li.push(tenant_key(msg));
    return;
  }
  if let Some((tenant_id, db_id, seq_id)) = autoid_parts(key) {
    out_li.push(InvalidationKey::AutoId {
      tenant_id: TenantId::new(tenant_id),
      db_id: DatabaseId::new(db_id),
      seq_id,
    });
    return;
  }
  let value = change.value.as_deref().unwrap_or(&[]);
  if let Some(msg) = MetaStream::invalidation_of(key, value) {
    out_li.push(catalog_key(msg));
  }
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
  if msg.is_clear_all() {
    return InvalidationKey::All;
  }
  InvalidationKey::Table {
    tenant_id: TenantId::new(msg.tenant_id),
    db_id: DatabaseId::new(msg.db_id),
    schema_id: SchemaId::new(msg.schema_id),
    table_id: TableId::new(msg.table_id),
    new_epoch: msg.new_epoch,
  }
}
