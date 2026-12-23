//! Commit guard, batch schema-fence verification and error normalization.

use anydb_base::TimeoutBudget;
use anydb_catalog::{
  Error as CatalogError, Result as CatalogResult, SchemaFence, TableMeta, obj_key,
};
use anydb_spi_kv::{KvErr, KvStore};

use super::types::TxnLifecycle;
use crate::error::{Error, budget_deadline};

/// Marks an in-flight commit as undetermined if dropped before `commit` returns.
pub(super) struct CommitAttemptGuard<'a> {
  lifecycle: &'a mut TxnLifecycle,
  armed: bool,
}

impl<'a> CommitAttemptGuard<'a> {
  /// Arms cancellation detection around an in-flight storage commit.
  pub(super) fn arm(lifecycle: &'a mut TxnLifecycle) -> Self {
    Self {
      lifecycle,
      armed: true,
    }
  }

  /// Disarms the guard once storage commit returned a result.
  pub(super) fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for CommitAttemptGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    *self.lifecycle = TxnLifecycle::Undetermined;
  }
}

/// Reloads every uncached schema fence in one `batch_get` round trip.
pub(super) async fn check_schema_fence_batch<B: KvStore>(
  backend: &B,
  fence_li: &[SchemaFence],
  budget: TimeoutBudget,
) -> CatalogResult<()> {
  let deadline = budget_deadline(budget).map_err(|err| match err {
    Error::Catalog(c) => c,
    Error::Base(b) => CatalogError::Wire(b),
    Error::Kv(k) => CatalogError::Kv(k),
    other => CatalogError::Kv(KvErr::Internal(other.to_string().into())),
  })?;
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
  let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let raw_li = backend.batch_get(&ref_li, None, deadline).await?;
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
pub(super) fn commit_error(err: KvErr) -> Error {
  match err {
    KvErr::Conflict | KvErr::KeyLocked => Error::Serialization("transaction commit conflict"),
    other => Error::from(other),
  }
}
