//! Commit-time schema fence shared with the transaction router.
//!
//! `engine/store` cannot depend on `engine/ddl`, so the fence lives here in the
//! catalog layer both sides already link. The interface is static: one
//! zero-sized [`CatalogFence`] reads the latest descriptor from the caller's
//! backend without a trait object or a cross-thread handle.

use core::future::Future;
use std::time::Instant;

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, TimeoutBudget};
use anydb_kv::{GetReq, KvClient, ReadMode};

use crate::{
  error::{Error, Result},
  key::obj_key,
  model::TableMeta,
  txn::REQUEST_SOURCE,
};

/// Identity and planned version of one fenced descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaFence {
  /// Tenant owning the descriptor.
  pub tenant_id: TenantId,
  /// Database owning the descriptor.
  pub db_id: DatabaseId,
  /// Schema owning the descriptor.
  pub schema_id: SchemaId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Descriptor version the statement was planned against.
  pub version: u64,
}

impl SchemaFence {
  /// Pins the fence to one loaded descriptor.
  #[inline]
  pub fn from_meta(meta: &TableMeta) -> Self {
    Self {
      tenant_id: meta.tenant_id,
      db_id: meta.db_id,
      schema_id: meta.schema_id,
      table_id: meta.table_id,
      version: meta.table_version,
    }
  }
}

/// Static schema fence consulted before a transaction publishes its writes.
///
/// The associated function keeps the check statically dispatched: the store
/// names [`CatalogFence`] directly and never stores a boxed implementation.
pub trait SchemaFenceSpi {
  /// Reloads the descriptor at a fresh snapshot and rejects a stale version.
  fn check_schema_fence<B: KvClient>(
    backend: &B,
    fence: &SchemaFence,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;
}

/// Catalog-backed implementation of [`SchemaFenceSpi`].
#[derive(Debug, Clone, Copy, Default)]
pub struct CatalogFence;

impl SchemaFenceSpi for CatalogFence {
  async fn check_schema_fence<B: KvClient>(
    backend: &B,
    fence: &SchemaFence,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let ts = backend.tso().await?;
    let key = obj_key(
      fence.tenant_id.get(),
      fence.db_id.get(),
      fence.schema_id.get(),
      fence.table_id.get(),
    );
    let raw = backend
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?
      .into_iter()
      .next()
      .flatten()
      .ok_or(Error::FenceTableMissing(fence.table_id))?;
    let actual = TableMeta::decode(&raw)?.table_version;
    if actual == fence.version {
      Ok(())
    } else {
      Err(Error::SchemaFence {
        table_id: fence.table_id,
        expected: fence.version,
        actual,
      })
    }
  }
}
