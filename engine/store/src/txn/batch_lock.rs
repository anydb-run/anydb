//! Batched pessimistic reads returning every requested value.
//!
//! `batch_get_for_update` deduplicates the key list, inspects the local overlay
//! once per unique key and locks the remaining keys in one request. `SKIP
//! LOCKED` bisects a conflicting batch exactly like `lock_key_li`, so a locked
//! key costs O(log N) probes instead of one probe per key, and only the keys it
//! actually locked enter the serializable read set.

use anydb_base::{LockStrength, LockWait};
use anydb_kv::{KvClient, KvError};
use anydb_tuple::KeyBuf;
use ihash::{HashMap, HashMapExt, HashSet};

use super::{
  SqlTxn,
  lock_util::{LockBudgetGuard, PrimaryGuard, is_shared, lock_error},
  types::TxnLifecycle,
};
use crate::{
  error::{Error, Result},
  usage::usage_owner_key,
};

/// One overlay hit: its unique key slot and the value the overlay exposes.
type OverlayHit = (usize, Option<Vec<u8>>);

impl<B: KvClient> SqlTxn<B> {
  /// Locks row keys and their usage owner records in one batched request.
  ///
  /// The owner record of every row is fetched under the same exclusive lock
  /// request and cached, so writing the row afterwards never issues a second
  /// lock round trip. Blocking waits are required because a skipped owner key
  /// would be indistinguishable from a missing owner record.
  pub async fn batch_get_for_update_row_li(
    &mut self,
    row_key_li: &[Vec<u8>],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let pos_li: Vec<usize> = (0..row_key_li.len()).collect();
    self
      .batch_get_for_update_owned(row_key_li, &pos_li, strength, policy)
      .await
  }

  /// Locks `key_li` plus the usage owner records of the row keys selected by
  /// `owner_pos_li`, returning the values of `key_li` only.
  ///
  /// Owner record payloads are cached in the transaction for the subsequent
  /// row write. Only [`LockWait::Block`] is supported, since `SKIP LOCKED`
  /// cannot tell a skipped owner record from a missing one.
  pub async fn batch_get_for_update_owned(
    &mut self,
    key_li: &[Vec<u8>],
    owner_pos_li: &[usize],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    if !matches!(policy, LockWait::Block) {
      return Err(Error::Unsupported(
        "owner record locking requires a blocking lock wait",
      ));
    }
    let mut owner_key_li = Vec::with_capacity(owner_pos_li.len());
    for &pos in owner_pos_li {
      let row_key = key_li
        .get(pos)
        .ok_or(Error::Unsupported("owner record position out of bounds"))?;
      owner_key_li.push(usage_owner_key(row_key));
    }
    let mut combined = Vec::with_capacity(key_li.len() + owner_key_li.len());
    combined.extend(key_li.iter().cloned());
    combined.extend(owner_key_li.iter().cloned());
    let raw_li = self
      .batch_get_for_update(&combined, strength, policy)
      .await?;
    let key_cnt = key_li.len();
    for (offset, owner_key) in owner_key_li.into_iter().enumerate() {
      let owner_raw = raw_li.get(key_cnt + offset).cloned().flatten();
      self.cache_usage_owner(&owner_key, owner_raw);
    }
    Ok(raw_li.into_iter().take(key_cnt).collect())
  }

  /// Locks one row and its usage owner record in a single request.
  pub async fn get_for_update_row(
    &mut self,
    key: &[u8],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Option<Vec<u8>>> {
    let key_li = [key.to_vec()];
    let mut value_li = self
      .batch_get_for_update_owned(&key_li, &[0], strength, policy)
      .await?;
    Ok(value_li.pop().flatten())
  }

  /// Locks several keys and returns their latest committed values.
  ///
  /// The request key list is deduplicated first, so a repeated key is locked
  /// and fetched once while every duplicate input receives the same result.
  /// The overlay wins over the snapshot for keys this transaction wrote; the
  /// remaining unique keys are locked and fetched in one batched round.
  /// `SKIP LOCKED` returns `None` for a key another transaction holds and
  /// records only the keys it actually locked in the serializable read set.
  pub async fn batch_get_for_update(
    &mut self,
    key_li: &[Vec<u8>],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    self.guard()?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let shared = is_shared(strength);
    let (unique_key_li, input_slot_li) = dedup_key_li(key_li);
    let mut unique_out: Vec<Option<Vec<u8>>> = vec![None; unique_key_li.len()];
    let mut overlay_value_li: Vec<OverlayHit> = Vec::new();
    let mut overlay_lock_li: Vec<Vec<u8>> = Vec::new();
    let mut fetch_idx_li: Vec<usize> = Vec::new();
    for (slot, key) in unique_key_li.iter().enumerate() {
      match self
        .write_ref()
        .and_then(|state| state.overlay.get(key.as_slice()))
      {
        Some(stack) => {
          let value = stack.last().and_then(|entry| entry.value.clone());
          overlay_value_li.push((slot, value));
          overlay_lock_li.push(key.clone());
        }
        None => fetch_idx_li.push(slot),
      }
    }
    if !overlay_lock_li.is_empty() {
      let acquired = self.lock_key_li(&overlay_lock_li, strength, policy).await?;
      if acquired.len() == overlay_lock_li.len() {
        for ((slot, value), _) in overlay_value_li.iter().zip(&overlay_lock_li) {
          if let Some(out) = unique_out.get_mut(*slot) {
            *out = value.clone();
          }
        }
      } else {
        // `SKIP LOCKED` may skip part of the overlay list; only the keys it
        // acquired carry a value.
        let keep: HashSet<&[u8]> = acquired.iter().map(Vec::as_slice).collect();
        for ((slot, value), key) in overlay_value_li.iter().zip(&overlay_lock_li) {
          if keep.contains(key.as_slice())
            && let Some(out) = unique_out.get_mut(*slot)
          {
            *out = value.clone();
          }
        }
      }
    }
    if fetch_idx_li.is_empty() {
      return Ok(expand_out(&unique_out, &input_slot_li));
    }
    let fetch_key_li: Vec<Vec<u8>> = fetch_idx_li
      .iter()
      .filter_map(|&slot| unique_key_li.get(slot).cloned())
      .collect();
    let Some(first) = fetch_key_li.first() else {
      return Ok(expand_out(&unique_out, &input_slot_li));
    };
    let before = self.txn.state().for_update_ts;
    match policy {
      LockWait::Block => {
        let mut primary = PrimaryGuard::arm(&mut self.txn, first);
        let lock_guard = LockBudgetGuard::arm(primary.txn, self.budget, self.lock_wait_ms);
        let result = lock_guard
          .txn
          .lock_and_fetch_li(&fetch_key_li, false, shared)
          .await
          .map_err(lock_error);
        drop(lock_guard);
        let value_li = match result {
          Ok(value_li) => {
            primary.disarm();
            drop(primary);
            value_li
          }
          Err(err) => {
            drop(primary);
            self.txn.refresh_primary();
            self.note_lock_failure(&fetch_key_li, true);
            self.lifecycle = TxnLifecycle::Failed;
            return Err(err);
          }
        };
        self.mark_locked(&fetch_key_li, shared);
        self.txn.refresh_primary();
        self.reject_force_conflict(before)?;
        self.record_fetch(
          &fetch_idx_li,
          &fetch_key_li,
          value_li,
          None,
          &mut unique_out,
        );
      }
      LockWait::NoWait => {
        let mut primary = PrimaryGuard::arm(&mut self.txn, first);
        let result = primary
          .txn
          .lock_and_fetch_li(&fetch_key_li, true, shared)
          .await
          .map_err(lock_error);
        let value_li = match result {
          Ok(value_li) => {
            primary.disarm();
            drop(primary);
            value_li
          }
          Err(err) => {
            drop(primary);
            self.txn.refresh_primary();
            self.note_lock_failure(&fetch_key_li, false);
            self.lifecycle = TxnLifecycle::Failed;
            return Err(err);
          }
        };
        self.mark_locked(&fetch_key_li, shared);
        self.txn.refresh_primary();
        self.reject_force_conflict(before)?;
        self.record_fetch(
          &fetch_idx_li,
          &fetch_key_li,
          value_li,
          None,
          &mut unique_out,
        );
      }
      LockWait::SkipLocked => {
        let mut value_li: Vec<Option<Vec<u8>>> = vec![None; fetch_key_li.len()];
        let mut keep_li = vec![false; fetch_key_li.len()];
        let mut work_li: Vec<(usize, usize)> = vec![(0, fetch_key_li.len())];
        while let Some((begin, end)) = work_li.pop() {
          let Some(slice) = fetch_key_li.get(begin..end) else {
            continue;
          };
          let Some(first) = slice.first() else {
            continue;
          };
          let mut primary = PrimaryGuard::arm(&mut self.txn, first);
          let result = primary.txn.lock_and_fetch_li(slice, true, shared).await;
          match result {
            Ok(fetched_li) => {
              primary.disarm();
              drop(primary);
              self.mark_locked(slice, shared);
              self.txn.refresh_primary();
              for (offset, value) in fetched_li.into_iter().enumerate() {
                let pos = begin + offset;
                if let Some(slot) = value_li.get_mut(pos) {
                  *slot = value;
                }
                if let Some(keep) = keep_li.get_mut(pos) {
                  *keep = true;
                }
              }
            }
            Err(KvError::KeyLocked(_)) if slice.len() > 1 => {
              drop(primary);
              self.txn.refresh_primary();
              let mid = begin + slice.len() / 2;
              work_li.push((begin, mid));
              work_li.push((mid, end));
            }
            Err(KvError::KeyLocked(_)) => {
              // A skipped key has no value and must stay out of the read set.
              drop(primary);
              self.txn.refresh_primary();
            }
            Err(err) => {
              drop(primary);
              self.txn.refresh_primary();
              self.note_lock_failure(slice, false);
              self.lifecycle = TxnLifecycle::Failed;
              return Err(lock_error(err));
            }
          }
        }
        self.reject_force_conflict(before)?;
        self.record_fetch(
          &fetch_idx_li,
          &fetch_key_li,
          value_li,
          Some(&keep_li),
          &mut unique_out,
        );
      }
    }
    Ok(expand_out(&unique_out, &input_slot_li))
  }

  /// Stores fetched values in their unique slots and records locked read keys.
  ///
  /// `keep_li` is `None` when every fetched key was locked, and otherwise
  /// marks the keys a `SKIP LOCKED` probe actually acquired.
  fn record_fetch(
    &mut self,
    fetch_idx_li: &[usize],
    fetch_key_li: &[Vec<u8>],
    value_li: Vec<Option<Vec<u8>>>,
    keep_li: Option<&[bool]>,
    unique_out: &mut [Option<Vec<u8>>],
  ) {
    let serializable = self.isolation.is_serializable();
    for (index, ((&slot, value), key)) in fetch_idx_li
      .iter()
      .zip(value_li)
      .zip(fetch_key_li)
      .enumerate()
    {
      if let Some(out) = unique_out.get_mut(slot) {
        *out = value;
      }
      let keep = keep_li.is_none_or(|keep| keep.get(index).copied().unwrap_or(false));
      if serializable && keep {
        self.write().read_key_li.insert(KeyBuf::from_slice(key));
      }
    }
  }
}

/// Deduplicates `key_li`, returning each unique key and the slot of every input.
fn dedup_key_li(key_li: &[Vec<u8>]) -> (Vec<Vec<u8>>, Vec<usize>) {
  let mut slot_of: HashMap<&[u8], usize> = HashMap::with_capacity(key_li.len());
  let mut unique_li: Vec<Vec<u8>> = Vec::with_capacity(key_li.len());
  let mut input_slot_li: Vec<usize> = Vec::with_capacity(key_li.len());
  for key in key_li {
    let slot = match slot_of.get(key.as_slice()) {
      Some(&slot) => slot,
      None => {
        let slot = unique_li.len();
        slot_of.insert(key.as_slice(), slot);
        unique_li.push(key.clone());
        slot
      }
    };
    input_slot_li.push(slot);
  }
  (unique_li, input_slot_li)
}

/// Expands one unique result per input position.
fn expand_out(unique_out: &[Option<Vec<u8>>], input_slot_li: &[usize]) -> Vec<Option<Vec<u8>>> {
  input_slot_li
    .iter()
    .map(|&slot| unique_out.get(slot).cloned().flatten())
    .collect()
}
