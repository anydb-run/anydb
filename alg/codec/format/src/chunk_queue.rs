//! Bounded chunk coalescing queue shared by LSM and compaction SST stream writers.

use std::collections::VecDeque;

/// Coalesces encoded SST pieces into fixed-size chunks while tracking pending and emitted bytes.
#[derive(Debug, Default)]
pub struct ChunkQueue {
  chunk_byte: usize,
  pending: VecDeque<Vec<u8>>,
  head_off: usize,
  pending_bytes: usize,
  total_bytes: u64,
}

impl ChunkQueue {
  /// Creates a chunk queue targeting `chunk_byte` bytes per emitted chunk (minimum `1`).
  #[must_use]
  pub fn new(chunk_byte: usize) -> Self {
    Self {
      chunk_byte: chunk_byte.max(1),
      ..Self::default()
    }
  }

  /// Appends one encoded piece for subsequent chunk emission.
  pub fn push_piece(&mut self, piece: Vec<u8>) {
    if piece.is_empty() {
      return;
    }
    self.pending_bytes = self.pending_bytes.saturating_add(piece.len());
    self.pending.push_back(piece);
  }

  /// Pops up to `chunk_byte` bytes from the front of pending pieces.
  pub fn pop_chunk(&mut self) -> Option<Vec<u8>> {
    if self.pending_bytes == 0 {
      return None;
    }
    if self.head_off == 0
      && let Some(front) = self.pending.front()
      && front.len() <= self.chunk_byte
      && (self.pending.len() == 1 || front.len() == self.chunk_byte)
    {
      let chunk = self.pending.pop_front()?;
      self.pending_bytes = self.pending_bytes.saturating_sub(chunk.len());
      self.total_bytes = self.total_bytes.saturating_add(chunk.len() as u64);
      return Some(chunk);
    }
    let out_len = self.pending_bytes.min(self.chunk_byte);
    let mut out = Vec::with_capacity(out_len);
    while out.len() < out_len {
      let Some(front) = self.pending.front() else {
        break;
      };
      let avail = front.len() - self.head_off;
      let take = avail.min(out_len - out.len());
      out.extend_from_slice(&front[self.head_off..self.head_off + take]);
      self.head_off += take;
      self.pending_bytes = self.pending_bytes.saturating_sub(take);
      if self.head_off >= front.len() {
        let _ = self.pending.pop_front();
        self.head_off = 0;
      }
    }
    self.total_bytes = self.total_bytes.saturating_add(out.len() as u64);
    Some(out)
  }

  /// Returns the target emitted chunk size in bytes.
  #[inline]
  #[must_use]
  pub fn chunk_byte(&self) -> usize {
    self.chunk_byte
  }

  /// Returns bytes currently buffered and not yet emitted.
  #[inline]
  #[must_use]
  pub fn pending_bytes(&self) -> usize {
    self.pending_bytes
  }

  /// Returns total bytes emitted through [`Self::pop_chunk`].
  #[inline]
  #[must_use]
  pub fn total_bytes(&self) -> u64 {
    self.total_bytes
  }
}
