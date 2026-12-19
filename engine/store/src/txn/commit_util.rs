//! Commit guard, batch schema-fence verification and error normalization.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_catalog::{
  Error as CatalogError, Result as CatalogResult, SchemaFence, TableMeta, obj_key,
};
use anydb_kv::{GetReq, KvClient, KvError, ReadMode, TiKvTxn};
use hipstr::LocalHipStr;

use super::types::TxnLifecycle;
use crate::error::Error;

/// Marks an in-flight commit as undetermined if dropped after `TiKvTxn` left
/// `Active` without reaching a commit timestamp.
pub(super) struct CommitAttemptGuard<'a, B: KvClient> {
  pub(super) txn: &'a mut TiKvTxn<B>,
  lifecycle: &'a mut TxnLifecycle,
  armed: bool,
}

impl<'a, B: KvClient> CommitAttemptGuard<'a, B> {
  /// Arms cancellation detection around `commit_in_place`.
  pub(super) fn arm(txn: &'a mut TiKvTxn<B>, lifecycle: &'a mut TxnLifecycle) -> Self {
    Self {
      txn,
      lifecycle,
      armed: true,
    }
  }

  /// Disarms the guard once `commit_in_place` returned a result.
  pub(super) fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<B: KvClient> Drop for CommitAttemptGuard<'_, B> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    if !self.txn.state().is_active() && self.txn.state().commit_ts().is_none() {
      *self.lifecycle = TxnLifecycle::Undetermined;
    }
  }
}

/// Reloads every uncached schema fence in one `tso() + batch_get` round trip.
pub(super) async fn check_schema_fence_batch<B: KvClient>(
  backend: &B,
  fence_li: &[SchemaFence],
  budget: TimeoutBudget,
) -> CatalogResult<()> {
  let ts = backend.tso().await?;
  let key_li: Vec<Vec<u8>> = fence_li
    .iter()
    .map(|fence| {
      obj_key(
        fence.org_id.get(),
        fence.db_id.get(),
        fence.schema_id.get(),
        fence.table_id.get(),
      )
    })
    .collect();
  let raw_li = backend
    .get(GetReq {
      key_li,
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(LocalHipStr::from("internal_catalog")),
    })
    .await?;
  for (idx, fence) in fence_li.iter().enumerate() {
    let raw = raw_li
      .get(idx)
      .and_then(Option::as_deref)
      .ok_or(CatalogError::FenceTableMissing(fence.table_id))?;
    let actual = TableMeta::decode_version(raw)?;
    if actual != fence.version {
      return Err(CatalogError::SchemaFence {
        table_id: fence.table_id,
        expected: fence.version,
        actual,
      });
    }
  }
  Ok(())
}

/// Maps a failed commit onto `40001` unless a deadline fired first.
pub(super) fn commit_error(err: KvError) -> Error {
  match err {
    KvError::Conflict | KvError::KeyLocked(_) => {
      Error::Serialization("transaction commit conflict")
    }
    other => Error::from(other),
  }
}
