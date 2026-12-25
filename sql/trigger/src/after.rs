//! Unified `AFTER` trigger event queue with `work_mem`-bounded disk spill.
//!
//! Each affected row is encoded once as `(queue_scope, event, target_col_li_idx,
//! old_opt, new_opt)` inside a single [`AfterQueue`] backed by one
//! [`TransitionSpill`]. Savepoints truncate rolled-back events and discard
//! spilled tail segments cleanly.

use core::mem::size_of;

use crate::{
  codec,
  error::{EngineError, Error},
  meta::Event,
  row::RowImage,
  spill::{SpillItem, SpillSeq, TransitionSpill},
};

/// One queued `AFTER` row trigger event.
#[derive(Debug, Clone, PartialEq)]
pub struct AfterEvent {
  /// Caller-defined scope identifier (`0` for statement-local queues).
  pub queue_scope: u32,
  /// Row-level event kind.
  pub event: Event,
  /// Index into the caller's target-column list table.
  pub target_col_li_idx: u32,
  /// Pre-change image (`UPDATE` / `DELETE`).
  pub old: Option<RowImage>,
  /// Post-change image (`INSERT` / `UPDATE`).
  pub new: Option<RowImage>,
}

impl AfterEvent {
  /// Approximate in-memory byte size used for `work_mem` spill budgeting.
  pub fn approx_byte_cnt(&self) -> usize {
    size_of::<Self>()
      .saturating_add(self.old.as_ref().map_or(0, RowImage::approx_byte_cnt))
      .saturating_add(self.new.as_ref().map_or(0, RowImage::approx_byte_cnt))
  }
}

impl SpillItem for AfterEvent {
  fn approx_byte_cnt(&self) -> usize {
    Self::approx_byte_cnt(self)
  }

  fn encode_segment(item_li: &[Self]) -> Result<Vec<u8>, EngineError> {
    codec::encode_after_segment(item_li)
  }

  fn decode_segment(raw: &[u8]) -> Result<Vec<Self>, EngineError> {
    codec::decode_after_segment(raw)
  }
}

/// Single-stream `AFTER` event queue bounded by `work_mem` with segmented spill.
#[derive(Debug)]
pub struct AfterQueue {
  seq: SpillSeq<AfterEvent>,
}

impl AfterQueue {
  /// Builds an empty queue bounded by `work_mem` bytes in RAM.
  pub const fn new(work_mem: usize) -> Self {
    Self {
      seq: SpillSeq::new(work_mem),
    }
  }

  /// Total number of queued events (both spilled and resident).
  pub const fn len(&self) -> usize {
    self.seq.row_cnt()
  }

  /// Whether the queue holds no events.
  pub const fn is_empty(&self) -> bool {
    self.seq.is_empty()
  }

  /// Number of sealed spill segments currently on the spill device.
  pub fn segment_cnt(&self) -> usize {
    self.seq.segment_cnt()
  }

  /// Number of queued events stored in sealed spill segments.
  pub const fn spilled_row_cnt(&self) -> usize {
    self.seq.spilled_row_cnt()
  }

  /// Resident tail events currently in RAM.
  pub fn ram_li(&self) -> &[AfterEvent] {
    self.seq.ram_li()
  }

  /// Appends one event, spilling to `spill` once the RAM budget is reached.
  ///
  /// State updates only after the spill write succeeds. On encode or write
  /// failure, any segments already sealed by this queue are discarded so no
  /// orphaned segments leak.
  pub async fn push<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    item: AfterEvent,
  ) -> Result<(), Error<S::Error>> {
    self.seq.push(spill, item).await
  }

  /// Truncates the queue back to `target_len`, discarding rolled-back spill
  /// segments.
  pub async fn truncate<S: TransitionSpill>(
    &mut self,
    target_len: usize,
    spill: &mut S,
  ) -> Result<(), Error<S::Error>> {
    self.seq.truncate(target_len, spill).await
  }

  /// Discards every sealed segment and resets the queue.
  pub async fn clear<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    self.seq.clear(spill).await
  }

  /// Creates a segment-by-segment cursor starting at event index `0`.
  pub const fn batch_cursor(&self) -> AfterQueueCursor {
    AfterQueueCursor {
      seg_idx: 0,
      base_idx: 0,
      ram_done: false,
    }
  }

  /// Creates a segment-by-segment cursor positioned at the segment containing
  /// `start_idx`, avoiding disk reads for fully consumed prefix segments.
  pub fn batch_cursor_at(&self, start_idx: usize) -> AfterQueueCursor {
    let spilled = self.seq.spilled_row_cnt();
    if start_idx >= spilled {
      return AfterQueueCursor {
        seg_idx: self.seq.segment_cnt(),
        base_idx: spilled,
        ram_done: start_idx >= self.seq.row_cnt(),
      };
    }
    let mut acc = 0usize;
    for (idx, &seg_rows) in self.seq.seg_row_cnt_li().iter().enumerate() {
      let next = acc + seg_rows;
      if start_idx < next {
        return AfterQueueCursor {
          seg_idx: idx,
          base_idx: acc,
          ram_done: false,
        };
      }
      acc = next;
    }
    AfterQueueCursor {
      seg_idx: self.seq.segment_cnt(),
      base_idx: spilled,
      ram_done: false,
    }
  }
}

/// Non-borrowing segment cursor over [`AfterQueue`].
///
/// Yields one decoded segment (or the resident tail) at a time as an owned batch
/// so callers never hold a borrow of the queue or spill device across trigger
/// invocation `.await` points.
#[derive(Debug, Clone, Default)]
pub struct AfterQueueCursor {
  seg_idx: usize,
  base_idx: usize,
  ram_done: bool,
}

impl AfterQueueCursor {
  /// Reads the next batch as `(first_event_index, events)`, cloning the RAM
  /// tail when reached.
  pub async fn next_batch<S: TransitionSpill>(
    &mut self,
    queue: &AfterQueue,
    spill: &S,
  ) -> Result<Option<(usize, Vec<AfterEvent>)>, Error<S::Error>> {
    if let Some((handle, seg_rows)) = queue.seq.seg_meta(self.seg_idx) {
      let raw = spill.read(handle).await.map_err(Error::Host)?;
      let batch = AfterEvent::decode_segment(&raw)?;
      let start_idx = self.base_idx;
      self.seg_idx += 1;
      self.base_idx += seg_rows;
      return Ok(Some((start_idx, batch)));
    }
    if !self.ram_done {
      self.ram_done = true;
      let ram = queue.seq.ram_li();
      if !ram.is_empty() {
        return Ok(Some((self.base_idx, ram.to_vec())));
      }
    }
    Ok(None)
  }

  /// Reads the next batch, moving the RAM tail out of `queue` instead of
  /// cloning it.
  pub async fn next_batch_take<S: TransitionSpill>(
    &mut self,
    queue: &mut AfterQueue,
    spill: &S,
  ) -> Result<Option<(usize, Vec<AfterEvent>)>, Error<S::Error>> {
    if let Some((handle, seg_rows)) = queue.seq.seg_meta(self.seg_idx) {
      let raw = spill.read(handle).await.map_err(Error::Host)?;
      let batch = AfterEvent::decode_segment(&raw)?;
      let start_idx = self.base_idx;
      self.seg_idx += 1;
      self.base_idx += seg_rows;
      return Ok(Some((start_idx, batch)));
    }
    if !self.ram_done {
      self.ram_done = true;
      if !queue.seq.ram_li().is_empty() {
        return Ok(Some((self.base_idx, queue.seq.take_ram())));
      }
    }
    Ok(None)
  }
}
