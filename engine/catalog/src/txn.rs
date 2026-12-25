//! Transaction kernel adapter shared by the catalog and auto-id layers.
//!
//! Translates structured catalog mutations (`Put`, `Delete`, `Lock`,
//! `SharedLock`) with optional preconditions (`WriteCond`) onto the storage-agnostic
//! [`KvStore`] / [`KvTxn`] SPI.

use std::time::Instant;

use anydb_base::{TimeoutBudget, Tso};
use anydb_cdc::{hlc_to_tso, tso_to_hlc};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence, WriteCond};
use hlc_clock::HlcTs;

use crate::error::{Error, Result, budget_deadline, timeout_err};

/// Logical operation encoded in one [`CatalogMutation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogOp {
  /// Write or overwrite a key with the encoded payload.
  Put(Vec<u8>),
  /// Remove a key.
  Delete,
  /// Acquire an exclusive pessimistic lock on the key for this transaction.
  Lock,
  /// Acquire a shared pessimistic lock on the key for this transaction.
  SharedLock,
}

/// One storage-agnostic metadata write or lock intent with an optional precondition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogMutation {
  /// Target logical key bytes.
  pub key: Vec<u8>,
  /// Mutation or lock kind.
  pub op: CatalogOp,
  /// Optional precondition enforced before committing.
  pub cond: WriteCond,
}

impl CatalogMutation {
  /// Stages an unconditional put of `key -> val`.
  #[inline]
  pub fn put(key: &[u8], val: &[u8]) -> Self {
    Self::put_owned(key.to_vec(), val.to_vec())
  }

  /// Stages a put by moving an existing key and value into the write set.
  #[inline]
  pub fn put_owned(key: Vec<u8>, val: Vec<u8>) -> Self {
    Self {
      key,
      op: CatalogOp::Put(val),
      cond: WriteCond::None,
    }
  }

  /// Stages an unconditional delete of `key`.
  #[inline]
  pub fn delete(key: &[u8]) -> Self {
    Self {
      key: key.to_vec(),
      op: CatalogOp::Delete,
      cond: WriteCond::None,
    }
  }

  /// Stages an exclusive pessimistic lock on `key`.
  #[inline]
  pub fn lock(key: &[u8]) -> Self {
    Self {
      key: key.to_vec(),
      op: CatalogOp::Lock,
      cond: WriteCond::None,
    }
  }

  /// Stages a shared pessimistic lock on `key`.
  #[inline]
  pub fn shared_lock(key: &[u8]) -> Self {
    Self {
      key: key.to_vec(),
      op: CatalogOp::SharedLock,
      cond: WriteCond::None,
    }
  }

  /// Attaches a write precondition (`IfAbsent`, `IfPresent`, or `IfVersion`).
  #[inline]
  pub const fn with_cond(mut self, cond: WriteCond) -> Self {
    self.cond = cond;
    self
  }
}

/// Converts an [`HlcTs`] into a 64-bit `Tso` timestamp.
#[inline]
pub fn hlc_to_tso_u64(ts: HlcTs) -> Result<u64> {
  hlc_to_tso(ts)
    .map(Tso::get)
    .map_err(|_| Error::CorruptValue)
}

/// Converts a 64-bit `Tso` timestamp back into [`HlcTs`].
#[inline]
pub const fn tso_to_hlc_u64(ts: u64) -> HlcTs {
  tso_to_hlc(Tso::new(ts))
}

/// Executes one fresh transaction containing `mutation_li` and returns its commit `Tso`.
pub async fn commit_mutation_li<B: KvStore>(
  backend: &B,
  mutation_li: Vec<CatalogMutation>,
  budget: TimeoutBudget,
) -> Result<u64> {
  if mutation_li.is_empty() {
    return Ok(0);
  }
  let deadline = budget_deadline(budget)?;
  let txn = backend.begin(deadline).await?;
  commit_txn_mutations(backend, txn, mutation_li, budget).await
}

/// Applies `mutation_li` onto an already-open transaction `txn` and commits it.
///
/// The caller must have performed all snapshot reads through `txn` so optimistic
/// write-write validation covers every validated row. Lock entries acquire
/// pessimistic locks via `txn.lock_keys(..., NoWait, ...)` and re-check any
/// attached preconditions against the latest committed value while the lock is held.
pub async fn commit_txn_mutations<B: KvStore>(
  backend: &B,
  mut txn: B::Txn,
  mutation_li: Vec<CatalogMutation>,
  budget: TimeoutBudget,
) -> Result<u64> {
  if mutation_li.is_empty() {
    let _ = txn.rollback().await;
    return Ok(0);
  }
  let deadline = match budget_deadline(budget) {
    Ok(deadline) => deadline,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  };

  let mut excl_lock_li: Vec<&[u8]> = Vec::new();
  let mut shared_lock_li: Vec<&[u8]> = Vec::new();
  for entry in &mutation_li {
    match entry.op {
      CatalogOp::Lock => excl_lock_li.push(&entry.key),
      CatalogOp::SharedLock => shared_lock_li.push(&entry.key),
      CatalogOp::Put(_) | CatalogOp::Delete => {}
    }
  }
  if !excl_lock_li.is_empty()
    && let Err(err) = txn
      .lock_keys(
        &excl_lock_li,
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        deadline,
      )
      .await
  {
    let _ = txn.rollback().await;
    return Err(map_kv_timeout(err, budget));
  }
  if !shared_lock_li.is_empty()
    && let Err(err) = txn
      .lock_keys(
        &shared_lock_li,
        LockMode::Shared,
        LockWaitPolicy::NoWait,
        deadline,
      )
      .await
  {
    let _ = txn.rollback().await;
    return Err(map_kv_timeout(err, budget));
  }

  let mut fence_li: Vec<ShardFence> = Vec::new();
  for entry in mutation_li {
    match entry.op {
      CatalogOp::Lock | CatalogOp::SharedLock => {
        if entry.cond != WriteCond::None {
          let cond_res = match entry.cond {
            WriteCond::IfVersion(expected) => {
              let current = match backend.get_versioned(&entry.key, None, deadline).await {
                Ok(val) => val,
                Err(err) => {
                  let _ = txn.rollback().await;
                  return Err(map_kv_timeout(err, budget));
                }
              };
              match current {
                Some(ver) if ver.version == expected => Ok(()),
                _ => Err(KvErr::VersionMismatch),
              }
            }
            WriteCond::IfAbsent | WriteCond::IfPresent => {
              let current = match backend.get(&entry.key, None, deadline).await {
                Ok(val) => val,
                Err(err) => {
                  let _ = txn.rollback().await;
                  return Err(map_kv_timeout(err, budget));
                }
              };
              match entry.cond {
                WriteCond::IfAbsent if current.is_some() => Err(KvErr::AlreadyExists),
                WriteCond::IfPresent if current.is_none() => Err(KvErr::KeyNotFound),
                _ => Ok(()),
              }
            }
            _ => Ok(()),
          };
          if let Err(err) = cond_res {
            let _ = txn.rollback().await;
            return Err(Error::Kv(err));
          }
        }
      }
      CatalogOp::Put(val) => {
        let fence = match backend.shard_fence(&entry.key) {
          Ok(fence) => fence,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(Error::Kv(err));
          }
        };
        if !fence_li
          .iter()
          .any(|existing| existing.shard == fence.shard)
        {
          fence_li.push(fence);
        }
        if let Err(err) = txn.put_cond(entry.key, val, entry.cond) {
          let _ = txn.rollback().await;
          return Err(Error::Kv(err));
        }
      }
      CatalogOp::Delete => {
        let fence = match backend.shard_fence(&entry.key) {
          Ok(fence) => fence,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(Error::Kv(err));
          }
        };
        if !fence_li
          .iter()
          .any(|existing| existing.shard == fence.shard)
        {
          fence_li.push(fence);
        }
        if let Err(err) = txn.delete_cond(entry.key, entry.cond) {
          let _ = txn.rollback().await;
          return Err(Error::Kv(err));
        }
      }
    }
  }

  match txn.commit(&fence_li, deadline).await {
    Ok(res) => hlc_to_tso_u64(res.commit_ts),
    Err(err) => Err(map_kv_timeout(err, budget)),
  }
}

/// Maps `KvErr::LockTimeout` onto the exact expired `TimeoutKind` in `budget` when available.
fn map_kv_timeout(err: KvErr, budget: TimeoutBudget) -> Error {
  if matches!(err, KvErr::LockTimeout)
    && let Some(kind) = budget.expired_kind(Instant::now())
  {
    return timeout_err(kind);
  }
  Error::Kv(err)
}

/// Whether one failure means another writer won the optimistic CAS or holds a key lock.
#[inline]
pub const fn is_cas_conflict(error: &KvErr) -> bool {
  matches!(
    error,
    KvErr::Conflict
      | KvErr::KeyLocked
      // A failed `IfAbsent` precondition means a concurrent CAS already created
      // the row this writer expected to own.
      | KvErr::AlreadyExists
      // A failed `IfPresent` precondition means a concurrent CAS removed the row.
      | KvErr::KeyNotFound
  )
}
