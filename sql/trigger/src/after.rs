//! Unified `AFTER` trigger event queue with `work_mem`-bounded disk spill.
//!
//! Each affected row is encoded once as `(queue_scope, event, target_col_li_idx,
//! old_opt, new_opt)` inside a single [`AfterQueue`] backed by one
//! [`TransitionSpill`]. Savepoints truncate rolled-back events and discard
//! spilled tail segments cleanly.

use core::mem::{size_of, take};

use crate::{
  codec,
  error::Error,
  meta::Event,
  row::RowImage,
  spill::{SpillHandle, TransitionSpill},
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

/// Metadata of one sealed spill segment inside [`AfterQueue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SealedSegment {
  handle: SpillHandle,
  row_cnt: usize,
}

/// Single-stream `AFTER` event queue bounded by `work_mem` with segmented spill.
#[derive(Debug)]
pub struct AfterQueue {
  work_mem: usize,
  ram: Vec<AfterEvent>,
  ram_byte_cnt: usize,
  seg_li: Vec<SealedSegment>,
  spilled_row_cnt: usize,
  row_cnt: usize,
}

impl AfterQueue {
  /// Builds an empty queue bounded by `work_mem` bytes in RAM.
  pub const fn new(work_mem: usize) -> Self {
    Self {
      work_mem,
      ram: Vec::new(),
      ram_byte_cnt: 0,
      seg_li: Vec::new(),
      spilled_row_cnt: 0,
      row_cnt: 0,
    }
  }

  /// Total number of queued events (both spilled and resident).
  pub const fn len(&self) -> usize {
    self.row_cnt
  }

  /// Whether the queue holds no events.
  pub const fn is_empty(&self) -> bool {
    self.row_cnt == 0
  }

  /// Number of sealed spill segments currently on the spill device.
  pub fn segment_cnt(&self) -> usize {
    self.seg_li.len()
  }

  /// Number of queued events stored in sealed spill segments.
  pub const fn spilled_row_cnt(&self) -> usize {
    self.spilled_row_cnt
  }

  /// Resident tail events currently in RAM.
  pub fn ram_li(&self) -> &[AfterEvent] {
    &self.ram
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
    let byte_cnt = item.approx_byte_cnt();
    if self.ram_byte_cnt > 0
      && self.ram_byte_cnt.saturating_add(byte_cnt) > self.work_mem
      && let Err(err) = self.seal(spill).await
    {
      self.release(spill).await;
      return Err(err);
    }
    let prev_byte_cnt = self.ram_byte_cnt;
    self.ram.push(item);
    let ram_byte_cnt = prev_byte_cnt.saturating_add(byte_cnt);
    if self.work_mem != 0 && ram_byte_cnt < self.work_mem {
      self.ram_byte_cnt = ram_byte_cnt;
      self.row_cnt += 1;
      return Ok(());
    }
    let seg_row_li = self.ram.len();
    match codec::encode_after_segment(&self.ram) {
      Ok(raw) => match spill.write(raw).await {
        Ok(handle) => {
          self.seg_li.push(SealedSegment {
            handle,
            row_cnt: seg_row_li,
          });
          self.spilled_row_cnt += seg_row_li;
          self.ram.clear();
          self.ram_byte_cnt = 0;
          self.row_cnt += 1;
          Ok(())
        }
        Err(err) => {
          self.rollback_row(prev_byte_cnt);
          self.release(spill).await;
          Err(Error::Host(err))
        }
      },
      Err(err) => {
        self.rollback_row(prev_byte_cnt);
        self.release(spill).await;
        Err(Error::Engine(err))
      }
    }
  }

  /// Truncates the queue back to `target_len`, discarding rolled-back spill
  /// segments.
  pub async fn truncate<S: TransitionSpill>(
    &mut self,
    target_len: usize,
    spill: &mut S,
  ) -> Result<(), Error<S::Error>> {
    if target_len >= self.row_cnt {
      return Ok(());
    }
    if target_len == 0 {
      return self.clear(spill).await;
    }
    if target_len >= self.spilled_row_cnt {
      self.ram.truncate(target_len - self.spilled_row_cnt);
      self.ram_byte_cnt = self.ram.iter().map(AfterEvent::approx_byte_cnt).sum();
      self.row_cnt = target_len;
      return Ok(());
    }
    self.ram.clear();
    self.ram_byte_cnt = 0;
    let mut first_err = None;
    while let Some(&last) = self.seg_li.last() {
      let seg_start = self.spilled_row_cnt.saturating_sub(last.row_cnt);
      if seg_start >= target_len {
        self.seg_li.pop();
        self.spilled_row_cnt = seg_start;
        if let Err(err) = spill.discard(last.handle).await {
          first_err.get_or_insert(Error::Host(err));
        }
      } else if self.spilled_row_cnt > target_len {
        self.seg_li.pop();
        let raw = spill.read(last.handle).await.map_err(Error::Host)?;
        let mut decoded = codec::decode_after_segment(&raw)?;
        decoded.truncate(target_len - seg_start);
        self.ram_byte_cnt = decoded.iter().map(AfterEvent::approx_byte_cnt).sum();
        self.ram = decoded;
        self.spilled_row_cnt = seg_start;
        if let Err(err) = spill.discard(last.handle).await {
          first_err.get_or_insert(Error::Host(err));
        }
        break;
      } else {
        break;
      }
    }
    self.row_cnt = target_len;
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Discards every sealed segment and resets the queue.
  pub async fn clear<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    self.ram.clear();
    self.ram_byte_cnt = 0;
    self.spilled_row_cnt = 0;
    self.row_cnt = 0;
    let seg_li = take(&mut self.seg_li);
    let mut first_err = None;
    for seg in seg_li {
      if let Err(err) = spill.discard(seg.handle).await {
        first_err.get_or_insert(Error::Host(err));
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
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
    if start_idx >= self.spilled_row_cnt {
      return AfterQueueCursor {
        seg_idx: self.seg_li.len(),
        base_idx: self.spilled_row_cnt,
        ram_done: start_idx >= self.row_cnt,
      };
    }
    let mut acc = 0usize;
    for (idx, seg) in self.seg_li.iter().enumerate() {
      let next = acc + seg.row_cnt;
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
      seg_idx: self.seg_li.len(),
      base_idx: self.spilled_row_cnt,
      ram_done: false,
    }
  }

  fn rollback_row(&mut self, prev_byte_cnt: usize) {
    self.ram.pop();
    self.ram_byte_cnt = prev_byte_cnt;
  }

  async fn release<S: TransitionSpill>(&mut self, spill: &mut S) {
    self.ram.clear();
    self.ram_byte_cnt = 0;
    self.spilled_row_cnt = 0;
    self.row_cnt = 0;
    let seg_li = take(&mut self.seg_li);
    for seg in seg_li {
      let _ = spill.discard(seg.handle).await;
    }
  }

  async fn seal<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    if self.ram.is_empty() {
      return Ok(());
    }
    let seg_row_li = self.ram.len();
    let raw = codec::encode_after_segment(&self.ram)?;
    let handle = spill.write(raw).await.map_err(Error::Host)?;
    self.seg_li.push(SealedSegment {
      handle,
      row_cnt: seg_row_li,
    });
    self.spilled_row_cnt += seg_row_li;
    self.ram.clear();
    self.ram_byte_cnt = 0;
    Ok(())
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
    if let Some(&seg) = queue.seg_li.get(self.seg_idx) {
      let raw = spill.read(seg.handle).await.map_err(Error::Host)?;
      let batch = codec::decode_after_segment(&raw)?;
      let start_idx = self.base_idx;
      self.seg_idx += 1;
      self.base_idx += seg.row_cnt;
      return Ok(Some((start_idx, batch)));
    }
    if !self.ram_done {
      self.ram_done = true;
      if !queue.ram.is_empty() {
        return Ok(Some((self.base_idx, queue.ram.clone())));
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
    if let Some(&seg) = queue.seg_li.get(self.seg_idx) {
      let raw = spill.read(seg.handle).await.map_err(Error::Host)?;
      let batch = codec::decode_after_segment(&raw)?;
      let start_idx = self.base_idx;
      self.seg_idx += 1;
      self.base_idx += seg.row_cnt;
      return Ok(Some((start_idx, batch)));
    }
    if !self.ram_done {
      self.ram_done = true;
      if !queue.ram.is_empty() {
        let batch = take(&mut queue.ram);
        queue.ram_byte_cnt = 0;
        return Ok(Some((self.base_idx, batch)));
      }
    }
    Ok(None)
  }
}
