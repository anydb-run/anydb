//! In-memory run buffer with configurable duplicate handling.

use core::mem;

use crate::{DupPolicy, SortEntry, SortError};

/// Entry byte accounting matching the spilled wire payload budget.
fn entry_byte(key: &[u8], value: &[u8]) -> usize {
  key.len().saturating_add(value.len()).max(1)
}

/// Bounded run buffer that sorts and deduplicates buffered entries on drain.
#[derive(Debug)]
pub struct RunBuffer {
  budget_byte: usize,
  policy: DupPolicy,
  entries: Vec<SortEntry>,
  byte_used: usize,
}

impl RunBuffer {
  /// Creates an empty buffer with a positive byte budget and duplicate policy.
  pub fn new(budget_byte: usize, policy: DupPolicy) -> Self {
    Self {
      budget_byte: budget_byte.max(1),
      policy,
      entries: Vec::new(),
      byte_used: 0,
    }
  }

  /// Returns whether pushing `key`/`value` fits without spilling first.
  ///
  /// An empty buffer accepts an oversized entry so the caller can spill it
  /// after [`Self::is_over_budget`] reports the overflow.
  pub fn push_fits(&self, key: &[u8], value: &[u8]) -> bool {
    if self.entries.is_empty() {
      return true;
    }
    self.byte_used.saturating_add(entry_byte(key, value)) <= self.budget_byte
  }

  /// Appends one entry and accounts its byte cost.
  pub fn push(&mut self, key: Vec<u8>, value: Vec<u8>) {
    self.byte_used = self.byte_used.saturating_add(entry_byte(&key, &value));
    self.entries.push((key, value));
  }

  /// Returns whether the buffered bytes reached the configured budget.
  pub fn is_over_budget(&self) -> bool {
    self.byte_used >= self.budget_byte
  }

  /// Returns whether no entry is buffered.
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Returns the number of buffered entries.
  pub fn len(&self) -> usize {
    self.entries.len()
  }

  /// Returns the byte charge of buffered entries.
  pub fn byte_used(&self) -> usize {
    self.byte_used
  }

  /// Drops every buffered entry and resets the byte charge.
  pub fn clear(&mut self) {
    self.entries.clear();
    self.byte_used = 0;
  }

  /// Drains the buffer into a sorted vector using the configured policy.
  pub fn drain_sorted(&mut self) -> Result<Vec<SortEntry>, SortError> {
    let mut entries = mem::take(&mut self.entries);
    self.byte_used = 0;
    match self.policy {
      DupPolicy::KeepAll => {
        entries.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0));
        Ok(entries)
      }
      DupPolicy::DedupeIdentical => {
        entries.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0).then_with(|| lhs.1.cmp(&rhs.1)));
        entries.dedup();
        Ok(entries)
      }
      DupPolicy::RejectConflict => {
        entries.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0));
        let mut out: Vec<SortEntry> = Vec::with_capacity(entries.len());
        for entry in entries {
          match out.last() {
            Some((prev_key, prev_value)) if *prev_key == entry.0 => {
              if *prev_value != entry.1 {
                return Err(SortError::Conflict);
              }
            }
            _ => out.push(entry),
          }
        }
        Ok(out)
      }
    }
  }
}

/// Splits runs into consecutive batches of at most `fan_in.max(2)` runs.
pub fn next_merge_round<T>(runs: Vec<T>, fan_in: usize) -> Vec<Vec<T>> {
  let fan_in = fan_in.max(2);
  let mut iter = runs.into_iter();
  let mut batches = Vec::new();
  loop {
    let mut batch = Vec::with_capacity(fan_in);
    for _ in 0..fan_in {
      let Some(run) = iter.next() else {
        break;
      };
      batch.push(run);
    }
    if batch.is_empty() {
      break;
    }
    batches.push(batch);
  }
  batches
}
