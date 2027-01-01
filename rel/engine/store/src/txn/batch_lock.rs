//! Batched pessimistic reads returning every requested value.
//!
//! `batch_get_for_update` deduplicates the key list, inspects the local overlay
//! once per unique key and locks the remaining keys in one request. `SKIP
//! LOCKED` bisects a conflicting batch exactly like `lock_key_li`, so a locked
//! key costs O(log N) probes instead of one probe per key, and only the keys it
//! actually locked enter the serializable read set.

use anydb_base::{LockStrength, LockWait};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockWaitPolicy};
use anydb_tuple::KeyBuf;
use ihash::{HashMap, HashMapExt};

use super::{
  SqlTxn,
  lock_util::{is_shared, lock_deadline, lock_error, lock_mode},
  types::TxnLifecycle,
};
use crate::error::Result;

/// One overlay hit: its unique key slot and the value the overlay exposes.
type OverlayHit = (usize, Option<Vec<u8>>);

impl<B: KvStore> SqlTxn<B> {
  /// Locks row keys in one batched request.
  ///
  /// Forwards directly to [`Self::batch_get_for_update`]; storage accounting
  /// uses database-level in-memory deltas and acquires no extra owner locks.
  pub async fn batch_get_for_update_row_li(
    &mut self,
    row_key_li: &[Vec<u8>],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    self
      .batch_get_for_update(row_key_li, strength, policy)
      .await
  }

  /// Locks one row key and returns its latest committed value.
  ///
  /// Forwards directly to [`Self::get_for_update`]; storage accounting uses
  /// database-level in-memory deltas and acquires no extra owner locks.
  pub async fn get_for_update_row(
    &mut self,
    key: &[u8],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Option<Vec<u8>>> {
    self.get_for_update(key, strength, policy).await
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
    let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self
      .batch_get_for_update_slices(&ref_li, strength, policy)
      .await
  }

  /// Locks several key slices and returns their latest committed values.
  pub async fn batch_get_for_update_slices(
    &mut self,
    key_li: &[&[u8]],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    self.guard()?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let shared = is_shared(strength);
    let mode = lock_mode(strength);
    let (unique_key_li, input_slot_li) = dedup_key_slices(key_li);
    let mut unique_out: Vec<Option<Vec<u8>>> = vec![None; unique_key_li.len()];
    let mut overlay_value_li: Vec<OverlayHit> = Vec::new();
    let mut overlay_lock_li: Vec<&[u8]> = Vec::new();
    let mut fetch_idx_li: Vec<usize> = Vec::new();
    for (slot, &key) in unique_key_li.iter().enumerate() {
      match self.write_ref().and_then(|state| state.overlay.get(key)) {
        Some(stack) => {
          let value = stack.last().and_then(|entry| entry.value.clone());
          overlay_value_li.push((slot, value));
          overlay_lock_li.push(key);
        }
        None => fetch_idx_li.push(slot),
      }
    }
    if !overlay_lock_li.is_empty() {
      match self
        .lock_key_slices(&overlay_lock_li, strength, policy)
        .await?
      {
        None => {
          for (slot, value) in overlay_value_li {
            if let Some(out) = unique_out.get_mut(slot) {
              *out = value;
            }
          }
        }
        Some(keep_li) => {
          // `SKIP LOCKED` may skip part of the overlay list; only the keys it
          // acquired carry a value.
          for ((slot, value), keep) in overlay_value_li.into_iter().zip(keep_li) {
            if keep && let Some(out) = unique_out.get_mut(slot) {
              *out = value;
            }
          }
        }
      }
    }
    if fetch_idx_li.is_empty() {
      return Ok(expand_out(&unique_out, &input_slot_li));
    }
    let fetch_key_li: Vec<&[u8]> = fetch_idx_li
      .iter()
      .filter_map(|&slot| unique_key_li.get(slot).copied())
      .collect();
    if fetch_key_li.is_empty() {
      return Ok(expand_out(&unique_out, &input_slot_li));
    }
    match policy {
      LockWait::Block => {
        let deadline = lock_deadline(self.budget, self.lock_wait_ms)?;
        let result = self
          .active_txn_mut()?
          .lock_keys(&fetch_key_li, mode, LockWaitPolicy::Block, deadline)
          .await
          .map_err(lock_error);
        if let Err(err) = result {
          self.note_lock_failure(&fetch_key_li, true);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        self.mark_locked(&fetch_key_li, shared)?;
        let value_li = self.fetch_for_lock_li(&fetch_key_li, deadline).await?;
        self.record_fetch(
          &fetch_idx_li,
          &fetch_key_li,
          value_li,
          None,
          &mut unique_out,
        );
      }
      LockWait::NoWait => {
        let deadline = lock_deadline(self.budget, 0)?;
        let result = self
          .active_txn_mut()?
          .lock_keys(&fetch_key_li, mode, LockWaitPolicy::NoWait, deadline)
          .await
          .map_err(lock_error);
        if let Err(err) = result {
          self.note_lock_failure(&fetch_key_li, false);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        self.mark_locked(&fetch_key_li, shared)?;
        let value_li = self.fetch_for_lock_li(&fetch_key_li, deadline).await?;
        self.record_fetch(
          &fetch_idx_li,
          &fetch_key_li,
          value_li,
          None,
          &mut unique_out,
        );
      }
      LockWait::SkipLocked => {
        let deadline = lock_deadline(self.budget, 0)?;
        let mut keep_li = vec![false; fetch_key_li.len()];
        let mut work_li: Vec<(usize, usize)> = vec![(0, fetch_key_li.len())];
        while let Some((begin, end)) = work_li.pop() {
          let Some(slice) = fetch_key_li.get(begin..end) else {
            continue;
          };
          if slice.is_empty() {
            continue;
          }
          let result = self
            .active_txn_mut()?
            .lock_keys(slice, mode, LockWaitPolicy::NoWait, deadline)
            .await;
          match result {
            Ok(()) => {
              self.mark_locked(slice, shared)?;
              for slot in keep_li.get_mut(begin..end).unwrap_or_default() {
                *slot = true;
              }
            }
            Err(KvErr::KeyLocked) if slice.len() > 1 => {
              let mid = begin + slice.len() / 2;
              work_li.push((begin, mid));
              work_li.push((mid, end));
            }
            Err(KvErr::KeyLocked) => {
              // A skipped key has no value and must stay out of the read set.
            }
            Err(err) => {
              self.note_lock_failure(slice, false);
              self.lifecycle = TxnLifecycle::Failed;
              return Err(lock_error(err));
            }
          }
        }
        let acquired_li: Vec<&[u8]> = fetch_key_li
          .iter()
          .zip(&keep_li)
          .filter(|(_, keep)| **keep)
          .map(|(&key, _)| key)
          .collect();
        let acquired_vals = self.fetch_for_lock_li(&acquired_li, deadline).await?;
        let mut value_li: Vec<Option<Vec<u8>>> = vec![None; fetch_key_li.len()];
        let mut val_iter = acquired_vals.into_iter();
        for (slot, keep) in value_li.iter_mut().zip(&keep_li) {
          if *keep {
            *slot = val_iter.next().flatten();
          }
        }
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
    fetch_key_li: &[&[u8]],
    value_li: Vec<Option<Vec<u8>>>,
    keep_li: Option<&[bool]>,
    unique_out: &mut [Option<Vec<u8>>],
  ) {
    let serializable = self.isolation.is_serializable();
    for (index, ((&slot, value), &key)) in fetch_idx_li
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

/// Deduplicates `key_li`, returning each unique slice and the slot of every input.
pub(super) fn dedup_key_slices<'a>(key_li: &[&'a [u8]]) -> (Vec<&'a [u8]>, Vec<usize>) {
  if key_li.is_empty() {
    return (Vec::new(), Vec::new());
  }
  if let [only] = key_li {
    return (vec![*only], vec![0]);
  }
  let mut slot_of: HashMap<&'a [u8], usize> = HashMap::with_capacity(key_li.len());
  let mut unique_li: Vec<&'a [u8]> = Vec::with_capacity(key_li.len());
  let mut input_slot_li: Vec<usize> = Vec::with_capacity(key_li.len());
  for &key in key_li {
    let slot = match slot_of.get(key) {
      Some(&slot) => slot,
      None => {
        let slot = unique_li.len();
        slot_of.insert(key, slot);
        unique_li.push(key);
        slot
      }
    };
    input_slot_li.push(slot);
  }
  (unique_li, input_slot_li)
}

/// Expands one unique result per input position.
pub(super) fn expand_out(
  unique_out: &[Option<Vec<u8>>],
  input_slot_li: &[usize],
) -> Vec<Option<Vec<u8>>> {
  input_slot_li
    .iter()
    .map(|&slot| unique_out.get(slot).cloned().flatten())
    .collect()
}
