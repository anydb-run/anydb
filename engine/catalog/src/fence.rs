//! Commit-time schema fence shared with the transaction router.
//!
//! `engine/store` cannot depend on `engine/ddl`, so the fence lives here in the
//! catalog layer both sides already link. The interface is static: the
//! [`SchemaFence`] identity and one free function read the latest descriptor
//! from the caller's backend without a trait object or a cross-thread handle.

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget};
use anydb_spi_kv::KvStore;

use crate::{
  codec::decode_table_version,
  error::{Error, Result, budget_deadline},
  key::obj_key,
  model::TableMeta,
};

/// Identity and planned version of one fenced descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaFence {
  /// Org owning the descriptor.
  pub org_id: OrgId,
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
      org_id: meta.org_id,
      db_id: meta.db_id,
      schema_id: meta.schema_id,
      table_id: meta.table_id,
      version: meta.table_version,
    }
  }
}

/// Reloads the descriptor at a fresh snapshot and rejects a stale version.
///
/// The check is a free static function, so the store calls it directly without
/// a trait object or a single-implementation wrapper trait.
///
/// # Errors
///
/// Returns the timestamp, read or decode failure, or [`Error::SchemaFence`]
/// when the descriptor moved past the planned version.
pub async fn check_schema_fence<B: KvStore>(
  backend: &B,
  fence: &SchemaFence,
  budget: TimeoutBudget,
) -> Result<()> {
  let deadline = budget_deadline(budget)?;
  let key = obj_key(
    fence.org_id.get(),
    fence.db_id.get(),
    fence.schema_id.get(),
    fence.table_id.get(),
  );
  let raw = backend
    .get(&key, None, deadline)
    .await?
    .ok_or(Error::FenceTableMissing(fence.table_id))?;
  let actual = decode_table_version(&raw)?;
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
