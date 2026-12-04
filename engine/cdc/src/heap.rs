//! Unified `(commit_ts, start_ts)` reorder heap for DDL and DML events.
//!
//! TiKV delivers the data change feed and the `SYS_META_OBJ` / `SYS_DDL_JOB`
//! metadata feed through independent region streams. Mode A `TRUNCATE` only
//! moves a catalog pointer, so its row changes never appear in the table data
//! stream. Merging both into one heap restores the single total order every
//! replication sink expects.

use core::cmp::Ordering;
use std::collections::BinaryHeap;

/// One item waiting for its resolved timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeapEntry<T> {
  /// Commit timestamp.
  pub commit_ts: u64,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Insertion order, breaking ties inside one transaction.
  pub seq: u64,
  /// Payload.
  pub item: T,
}

impl<T: Eq> PartialOrd for HeapEntry<T> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl<T: Eq> Ord for HeapEntry<T> {
  fn cmp(&self, other: &Self) -> Ordering {
    // Reversed ordering turns `BinaryHeap` into the min-heap the protocol
    // needs: the smallest commit position pops first.
    other
      .commit_ts
      .cmp(&self.commit_ts)
      .then_with(|| other.start_ts.cmp(&self.start_ts))
      .then_with(|| other.seq.cmp(&self.seq))
  }
}

/// Ordered buffer in front of a replication sink.
#[derive(Debug)]
pub struct ResolvedHeap<T> {
  heap: BinaryHeap<HeapEntry<T>>,
  seq: u64,
}

impl<T: Eq> Default for ResolvedHeap<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T: Eq> ResolvedHeap<T> {
  /// Creates an empty heap.
  #[must_use]
  pub fn new() -> Self {
    Self {
      heap: BinaryHeap::new(),
      seq: 0,
    }
  }

  /// Inserts one event.
  pub fn push(&mut self, commit_ts: u64, start_ts: u64, item: T) {
    self.heap.push(HeapEntry {
      commit_ts,
      start_ts,
      seq: self.seq,
      item,
    });
    self.seq = self.seq.wrapping_add(1);
  }

  /// Pops the next event whose commit timestamp is at or below `resolved_ts`.
  pub fn pop_ready(&mut self, resolved_ts: u64) -> Option<HeapEntry<T>> {
    match self.heap.peek() {
      Some(entry) if entry.commit_ts <= resolved_ts => self.heap.pop(),
      _ => None,
    }
  }

  /// Pops the next event regardless of the resolved watermark.
  pub fn pop(&mut self) -> Option<HeapEntry<T>> {
    self.heap.pop()
  }

  /// Commit timestamp of the next event.
  pub fn peek_commit_ts(&self) -> Option<u64> {
    self.heap.peek().map(|entry| entry.commit_ts)
  }

  /// Number of buffered events.
  #[inline]
  pub fn len(&self) -> usize {
    self.heap.len()
  }

  /// Whether no event is buffered.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.heap.is_empty()
  }
}
