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

/// Threshold below which linear duplicate detection beats `HashMap` allocation.
const SMALL_DEDUP_LEN: usize = 8;

/// One overlay hit: its unique key slot and the value the overlay exposes.
type OverlayHit = (usize, Option<Vec<u8>>);

/// Unique key slice storage that avoids copying when all inputs are unique.
enum DedupSlice<'a, 'b> {
  Borrowed(&'b [&'a [u8]]),
  Owned(Vec<&'a [u8]>),
}

impl<'a> DedupSlice<'a, '_> {
  fn as_slice(&self) -> &[&'a [u8]] {
    match self {
      Self::Borrowed(slice) => slice,
      Self::Owned(vec) => vec.as_slice(),
    }
  }
}

/// Deduplication output with lazy slot mapping when duplicates are absent.
struct DedupPlan<'a, 'b> {
  unique_li: DedupSlice<'a, 'b>,
  input_slot_li: Vec<usize>,
}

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
    match key_li {
      [] => {
        self.guard()?;
        Ok(Vec::new())
      }
      [only] => {
        self.guard()?;
        Ok(vec![self.get_for_update(only, strength, policy).await?])
      }
      _ => {
        let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
        self
          .batch_get_for_update_slices(&ref_li, strength, policy)
          .await
      }
    }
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
    if let [only] = key_li {
      return Ok(vec![self.get_for_update(only, strength, policy).await?]);
    }
    let plan = plan_dedup_key_slices(key_li);
    let unique_key_li = plan.unique_li.as_slice();
    let mut overlay_value_li: Vec<OverlayHit> = Vec::new();
    let mut overlay_lock_li: Vec<&[u8]> = Vec::new();
    let mut fetch_idx_li: Vec<usize> = Vec::new();
    if let Some(state) = self.write_ref().filter(|state| !state.overlay.is_empty()) {
      for (slot, &key) in unique_key_li.iter().enumerate() {
        if let Some(stack) = state.overlay.get(key) {
          if overlay_lock_li.is_empty() && slot > 0 {
            fetch_idx_li.extend(0..slot);
          }
          let value = stack.last().and_then(|entry| entry.value.clone());
          overlay_value_li.push((slot, value));
          overlay_lock_li.push(key);
        } else if !overlay_lock_li.is_empty() {
          fetch_idx_li.push(slot);
        }
      }
    }
    if overlay_lock_li.is_empty() {
      let unique_out = self
        .lock_and_fetch_unique(unique_key_li, strength, policy)
        .await?;
      return Ok(finish_batch_out(unique_out, &plan.input_slot_li));
    }
    let mut unique_out: Vec<Option<Vec<u8>>> = vec![None; unique_key_li.len()];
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
    if fetch_idx_li.is_empty() {
      return Ok(finish_batch_out(unique_out, &plan.input_slot_li));
    }
    let mut fetch_key_li: Vec<&[u8]> = Vec::with_capacity(fetch_idx_li.len());
    for &slot in &fetch_idx_li {
      if let Some(&key) = unique_key_li.get(slot) {
        fetch_key_li.push(key);
      }
    }
    let fetched = self
      .lock_and_fetch_unique(&fetch_key_li, strength, policy)
      .await?;
    for (&slot, value) in fetch_idx_li.iter().zip(fetched) {
      if let Some(out) = unique_out.get_mut(slot) {
        *out = value;
      }
    }
    Ok(finish_batch_out(unique_out, &plan.input_slot_li))
  }

  /// Locks and fetches a deduplicated batch of keys absent from the local overlay.
  async fn lock_and_fetch_unique(
    &mut self,
    fetch_key_li: &[&[u8]],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let shared = is_shared(strength);
    let mode = lock_mode(strength);
    match policy {
      LockWait::Block | LockWait::NoWait => {
        let blocking = matches!(policy, LockWait::Block);
        let (wait_ms, wait_policy) = if blocking {
          (self.lock_wait_ms, LockWaitPolicy::Block)
        } else {
          (0, LockWaitPolicy::NoWait)
        };
        let deadline = lock_deadline(self.budget, wait_ms)?;
        let result = self
          .active_txn_mut()?
          .lock_keys(fetch_key_li, mode, wait_policy, deadline)
          .await
          .map_err(lock_error);
        if let Err(err) = result {
          self.note_lock_failure(fetch_key_li, blocking);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        self.mark_locked(fetch_key_li, shared)?;
        let value_li = self.fetch_for_lock_li(fetch_key_li, deadline).await?;
        self.record_serializable_reads(fetch_key_li);
        Ok(value_li)
      }
      LockWait::SkipLocked => {
        let deadline = lock_deadline(self.budget, 0)?;
        match self
          .active_txn_mut()?
          .lock_keys(fetch_key_li, mode, LockWaitPolicy::NoWait, deadline)
          .await
        {
          Ok(()) => {
            self.mark_locked(fetch_key_li, shared)?;
            let value_li = self.fetch_for_lock_li(fetch_key_li, deadline).await?;
            self.record_serializable_reads(fetch_key_li);
            return Ok(value_li);
          }
          Err(KvErr::KeyLocked) if fetch_key_li.len() <= 1 => {
            return Ok(vec![None; fetch_key_li.len()]);
          }
          Err(KvErr::KeyLocked) => {}
          Err(err) => {
            self.note_lock_failure(fetch_key_li, false);
            self.lifecycle = TxnLifecycle::Failed;
            return Err(lock_error(err));
          }
        }
        let mid = fetch_key_li.len() / 2;
        let mut keep_li = vec![false; fetch_key_li.len()];
        let mut work_li: Vec<(usize, usize)> = vec![(0, mid), (mid, fetch_key_li.len())];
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
              if let Some(slots) = keep_li.get_mut(begin..end) {
                for slot in slots {
                  *slot = true;
                }
              }
            }
            Err(KvErr::KeyLocked) if slice.len() > 1 => {
              let sub_mid = begin + slice.len() / 2;
              work_li.push((begin, sub_mid));
              work_li.push((sub_mid, end));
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
        let kept_cnt = keep_li.iter().filter(|&&keep| keep).count();
        if kept_cnt == 0 {
          return Ok(vec![None; fetch_key_li.len()]);
        }
        if kept_cnt == fetch_key_li.len() {
          let value_li = self.fetch_for_lock_li(fetch_key_li, deadline).await?;
          self.record_serializable_reads(fetch_key_li);
          return Ok(value_li);
        }
        let mut acquired_li: Vec<&[u8]> = Vec::with_capacity(kept_cnt);
        for (&key, &keep) in fetch_key_li.iter().zip(&keep_li) {
          if keep {
            acquired_li.push(key);
          }
        }
        let acquired_vals = self.fetch_for_lock_li(&acquired_li, deadline).await?;
        let mut value_li: Vec<Option<Vec<u8>>> = vec![None; fetch_key_li.len()];
        let mut val_iter = acquired_vals.into_iter();
        for (slot, keep) in value_li.iter_mut().zip(&keep_li) {
          if *keep {
            *slot = val_iter.next().flatten();
          }
        }
        self.record_serializable_reads(&acquired_li);
        Ok(value_li)
      }
    }
  }

  /// Records locked keys in the serializable read set.
  fn record_serializable_reads(&mut self, key_li: &[&[u8]]) {
    if !self.isolation.is_serializable() {
      return;
    }
    let write = self.write();
    for &key in key_li {
      write.read_key_li.insert(KeyBuf::from_slice(key));
    }
  }
}

/// Deduplicates `key_li`, keeping borrowed slices when all inputs are unique.
fn plan_dedup_key_slices<'a, 'b>(key_li: &'b [&'a [u8]]) -> DedupPlan<'a, 'b> {
  if key_li.len() <= 1 {
    return DedupPlan {
      unique_li: DedupSlice::Borrowed(key_li),
      input_slot_li: Vec::new(),
    };
  }
  if key_li.len() <= SMALL_DEDUP_LEN {
    return dedup_small(key_li);
  }
  if is_strictly_ascending(key_li) {
    return DedupPlan {
      unique_li: DedupSlice::Borrowed(key_li),
      input_slot_li: Vec::new(),
    };
  }
  dedup_hashed(key_li)
}

/// Returns whether `key_li` is strictly ascending and therefore duplicate-free.
fn is_strictly_ascending(key_li: &[&[u8]]) -> bool {
  let mut iter = key_li.iter();
  let Some(mut prev) = iter.next() else {
    return true;
  };
  for cur in iter {
    if prev >= cur {
      return false;
    }
    prev = cur;
  }
  true
}

/// Linear-scan deduplication for small batches without `HashMap` allocation.
fn dedup_small<'a, 'b>(key_li: &'b [&'a [u8]]) -> DedupPlan<'a, 'b> {
  let mut unique_li: Vec<&'a [u8]> = Vec::new();
  let mut input_slot_li: Vec<usize> = Vec::new();
  for (idx, &key) in key_li.iter().enumerate() {
    if input_slot_li.is_empty() {
      if let Some(prefix) = key_li.get(..idx)
        && let Some(slot) = prefix.iter().position(|&seen| seen == key)
      {
        unique_li.reserve_exact(key_li.len());
        unique_li.extend_from_slice(prefix);
        input_slot_li.reserve_exact(key_li.len());
        input_slot_li.extend(0..idx);
        input_slot_li.push(slot);
      }
    } else if let Some(slot) = unique_li.iter().position(|&seen| seen == key) {
      input_slot_li.push(slot);
    } else {
      let slot = unique_li.len();
      unique_li.push(key);
      input_slot_li.push(slot);
    }
  }
  if input_slot_li.is_empty() {
    DedupPlan {
      unique_li: DedupSlice::Borrowed(key_li),
      input_slot_li,
    }
  } else {
    DedupPlan {
      unique_li: DedupSlice::Owned(unique_li),
      input_slot_li,
    }
  }
}

/// Hash-based deduplication that delays slot allocation until the first duplicate.
fn dedup_hashed<'a, 'b>(key_li: &'b [&'a [u8]]) -> DedupPlan<'a, 'b> {
  let mut slot_of: HashMap<&'a [u8], usize> = HashMap::with_capacity(key_li.len());
  let mut unique_li: Vec<&'a [u8]> = Vec::new();
  let mut input_slot_li: Vec<usize> = Vec::new();
  for (idx, &key) in key_li.iter().enumerate() {
    if input_slot_li.is_empty() {
      match slot_of.get(key) {
        Some(&slot) => {
          if let Some(prefix) = key_li.get(..idx) {
            unique_li.reserve_exact(key_li.len());
            unique_li.extend_from_slice(prefix);
          }
          input_slot_li.reserve_exact(key_li.len());
          input_slot_li.extend(0..idx);
          input_slot_li.push(slot);
        }
        None => {
          slot_of.insert(key, idx);
        }
      }
    } else {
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
  }
  if input_slot_li.is_empty() {
    DedupPlan {
      unique_li: DedupSlice::Borrowed(key_li),
      input_slot_li,
    }
  } else {
    DedupPlan {
      unique_li: DedupSlice::Owned(unique_li),
      input_slot_li,
    }
  }
}

/// Deduplicates `key_li`, returning each unique slice and the slot of every input.
///
/// When every input key is unique, the returned slot list is empty so callers
/// can return their per-key output vector directly without cloning.
pub(super) fn dedup_key_slices<'a>(key_li: &[&'a [u8]]) -> (Vec<&'a [u8]>, Vec<usize>) {
  let plan = plan_dedup_key_slices(key_li);
  let unique_li = match plan.unique_li {
    DedupSlice::Borrowed(slice) => slice.to_vec(),
    DedupSlice::Owned(vec) => vec,
  };
  (unique_li, plan.input_slot_li)
}

/// Returns `unique_out` by ownership when no keys were duplicated, or expands
/// repeated positions via [`expand_out`].
fn finish_batch_out(
  unique_out: Vec<Option<Vec<u8>>>,
  input_slot_li: &[usize],
) -> Vec<Option<Vec<u8>>> {
  if input_slot_li.is_empty() {
    unique_out
  } else {
    expand_out(&unique_out, input_slot_li)
  }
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
