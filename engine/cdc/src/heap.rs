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

impl<T> HeapEntry<T> {
  /// Ordering key `(commit_ts, start_ts, seq)`; the payload never participates.
  #[inline]
  fn key(&self) -> (u64, u64, u64) {
    (self.commit_ts, self.start_ts, self.seq)
  }
}

/// Min-heap wrapper that compares only the ordering key.
///
/// `BinaryHeap` is a max-heap, so the comparison is reversed. Equality and
/// ordering are derived from the same key, which keeps the `Ord`/`Eq`
/// consistency contract even when two payloads differ.
#[derive(Debug, Clone)]
struct MinEntry<T>(HeapEntry<T>);

impl<T> PartialEq for MinEntry<T> {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.0.key() == other.0.key()
  }
}

impl<T> Eq for MinEntry<T> {}

impl<T> PartialOrd for MinEntry<T> {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl<T> Ord for MinEntry<T> {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    other.0.key().cmp(&self.0.key())
  }
}

/// Ordered buffer in front of a replication sink.
#[derive(Debug)]
pub struct ResolvedHeap<T> {
  heap: BinaryHeap<MinEntry<T>>,
  seq: u64,
}

impl<T> Default for ResolvedHeap<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> ResolvedHeap<T> {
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
    self.heap.push(MinEntry(HeapEntry {
      commit_ts,
      start_ts,
      seq: self.seq,
      item,
    }));
    self.seq = self.seq.wrapping_add(1);
  }

  /// Pops the next event whose commit timestamp is at or below `resolved_ts`.
  pub fn pop_ready(&mut self, resolved_ts: u64) -> Option<HeapEntry<T>> {
    match self.heap.peek() {
      Some(entry) if entry.0.commit_ts <= resolved_ts => self.heap.pop().map(|entry| entry.0),
      _ => None,
    }
  }

  /// Pops the next event regardless of the resolved watermark.
  pub fn pop(&mut self) -> Option<HeapEntry<T>> {
    self.heap.pop().map(|entry| entry.0)
  }

  /// Commit timestamp of the next event.
  pub fn peek_commit_ts(&self) -> Option<u64> {
    self.heap.peek().map(|entry| entry.0.commit_ts)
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
