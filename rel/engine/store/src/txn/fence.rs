//! Schema descriptor fences and serializable snapshot registration.

use std::rc::Rc;

use anydb_base::{LeaseOwnerId, TableId, now_instant};
use anydb_catalog::{SchemaFence, SchemaValidator};
use anydb_spi_kv::KvStore;
use smallvec::SmallVec;

use super::{
  SqlTxn, commit_util::check_schema_fence_batch, ssi::SsiSnapshotProof, types::TxnLifecycle,
};
use crate::error::{Error, Result};

impl<B: KvStore> SqlTxn<B> {
  /// Pins one descriptor version validated before this transaction commits.
  ///
  /// The statement layer adds the fence of every DML target, so a multi-table
  /// transaction validates all of them: a plan bound against an older
  /// `table_version` cannot commit after an online DDL changed the descriptor.
  /// Adding the same fence twice is a no-op.
  #[inline]
  pub fn set_schema_fence(&mut self, fence: SchemaFence) {
    if self.schema_fence_li.contains(&fence) {
      return;
    }
    self.schema_fence_li.push(fence);
  }

  /// Attaches the node-local lease-backed descriptor proof.
  ///
  /// A live local proof lets commit skip the catalog round trip; an expired
  /// lease or a version mismatch falls back to the authoritative fence check.
  #[inline]
  pub fn attach_schema_validator(&mut self, validator: Rc<SchemaValidator>) {
    self.schema_validator = Some(validator);
  }

  /// Attaches the node registration proof protecting this serializable
  /// snapshot from SSI epoch reclamation.
  pub fn attach_ssi_snapshot_reg(
    &mut self,
    node_id: u64,
    snapshot: (u64, LeaseOwnerId, u64),
    release: Rc<dyn Fn()>,
  ) {
    let (generation, owner_id, start_ts) = snapshot;
    self.ssi_snapshot = Some(SsiSnapshotProof {
      node_id,
      generation,
      owner_id,
      start_ts,
      release,
    });
  }

  /// Forget only an abandoned private version, preserving older fences on the same table.
  pub fn discard_schema_fence(&mut self, discarded: SchemaFence) {
    self.schema_fence_li.retain(|fence| *fence != discarded);
  }

  /// Drops every fence of a table this transaction itself removed.
  ///
  /// The embedded DDL path publishes catalog deletion immediately, so a DO
  /// block that creates, writes and drops a table in one transaction would
  /// otherwise fence its own commit against a descriptor it already deleted.
  #[inline]
  pub fn clear_schema_fence(&mut self, table_id: TableId) {
    self
      .schema_fence_li
      .retain(|fence| fence.table_id != table_id);
  }

  /// Validates every pinned descriptor fence at the current TSO projection.
  pub(super) async fn validate_schema_fence_li(&mut self) -> Result<()> {
    // Judge lease liveness at commit time against the monotonic TSO projection clock.
    let now = self.clock.now_ms(now_instant());
    let mut pending_li: SmallVec<[SchemaFence; 4]> = SmallVec::new();
    for &fence in &self.schema_fence_li {
      if let Some(validator) = &self.schema_validator
        && validator.check(&fence, now).is_ok()
      {
        continue;
      }
      pending_li.push(fence);
    }
    if pending_li.is_empty() {
      return Ok(());
    }
    let result = check_schema_fence_batch(&self.backend, &pending_li, self.budget).await;
    if let Err(err) = result {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(Error::from(err));
    }
    Ok(())
  }
}
