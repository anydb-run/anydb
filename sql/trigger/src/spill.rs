//! Bounded transition-table capture with async disk spill.
//!
//! Rows stay in RAM until the buffer reaches `work_mem`. The buffer then seals
//! its rows into one segment protected by [`lz4_frame::Frame`] and hands the
//! bytes to the host's [`TransitionSpill`]. Reading replays sealed segments one
//! segment at a time and yields one row per `next_row` call.

use core::{future::Future, mem::take};
use std::{borrow::Cow, slice, vec::IntoIter};

use crate::{
  codec,
  error::{EngineError, Error, HostFailure},
  meta::TransitionName,
  row::RowImage,
};

/// Default in-memory transition budget (4 MiB).
pub const DEFAULT_WORK_MEM: usize = 4 << 20;

/// Host-defined identifier of one sealed spill segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SpillHandle(pub u64);

/// Byte store behind sealed transition segments.
pub trait TransitionSpill {
  /// Failure type of the spill device.
  type Error: HostFailure;

  /// Persists one framed segment and takes ownership of its bytes.
  fn write(&mut self, raw: Vec<u8>) -> impl Future<Output = Result<SpillHandle, Self::Error>>;

  /// Loads one framed segment. Shared borrow allows concurrent OLD/NEW scans.
  fn read(&self, handle: SpillHandle) -> impl Future<Output = Result<Vec<u8>, Self::Error>>;

  /// Discards a segment that will not be read again.
  fn discard(&mut self, handle: SpillHandle) -> impl Future<Output = Result<(), Self::Error>>;
}

/// Encodable item managed by [`SpillSeq`].
pub(crate) trait SpillItem: Sized {
  /// Approximate RAM footprint in bytes for `work_mem` accounting.
  fn approx_byte_cnt(&self) -> usize;

  /// Encodes a non-empty resident slice into one framed spill segment.
  fn encode_segment(item_li: &[Self]) -> Result<Vec<u8>, EngineError>;

  /// Decodes one framed spill segment back into owned items.
  fn decode_segment(raw: &[u8]) -> Result<Vec<Self>, EngineError>;
}

impl SpillItem for RowImage {
  fn approx_byte_cnt(&self) -> usize {
    Self::approx_byte_cnt(self)
  }

  fn encode_segment(item_li: &[Self]) -> Result<Vec<u8>, EngineError> {
    codec::encode_segment(item_li)
  }

  fn decode_segment(raw: &[u8]) -> Result<Vec<Self>, EngineError> {
    codec::decode_segment(raw)
  }
}

/// Shared `work_mem`-bounded segmented spill state machine.
#[derive(Debug)]
pub(crate) struct SpillSeq<T> {
  work_mem: usize,
  ram: Vec<T>,
  ram_byte_cnt: usize,
  handle_li: Vec<SpillHandle>,
  seg_row_cnt_li: Vec<usize>,
  spilled_row_cnt: usize,
  row_cnt: usize,
}

impl<T> SpillSeq<T> {
  /// Builds an empty spill sequence bounded by `work_mem` bytes in RAM.
  pub(crate) const fn new(work_mem: usize) -> Self {
    Self {
      work_mem,
      ram: Vec::new(),
      ram_byte_cnt: 0,
      handle_li: Vec::new(),
      seg_row_cnt_li: Vec::new(),
      spilled_row_cnt: 0,
      row_cnt: 0,
    }
  }

  /// Total number of stored items, both spilled and resident.
  pub(crate) const fn row_cnt(&self) -> usize {
    self.row_cnt
  }

  /// Whether no items are stored.
  pub(crate) const fn is_empty(&self) -> bool {
    self.row_cnt == 0
  }

  /// Number of sealed spill segments currently on the spill device.
  pub(crate) fn segment_cnt(&self) -> usize {
    self.handle_li.len()
  }

  /// Number of items residing in sealed spill segments.
  pub(crate) const fn spilled_row_cnt(&self) -> usize {
    self.spilled_row_cnt
  }

  /// Resident items currently kept in RAM below `work_mem`.
  pub(crate) fn ram_li(&self) -> &[T] {
    &self.ram
  }

  /// Drains resident items from RAM and resets the resident byte counter.
  pub(crate) fn take_ram(&mut self) -> Vec<T> {
    self.ram_byte_cnt = 0;
    take(&mut self.ram)
  }

  /// Handles of sealed spill segments in insertion order.
  pub(crate) fn handle_li(&self) -> &[SpillHandle] {
    &self.handle_li
  }

  /// Per-segment item counts in insertion order.
  pub(crate) fn seg_row_cnt_li(&self) -> &[usize] {
    &self.seg_row_cnt_li
  }

  /// Returns `(handle, row_cnt)` for sealed segment `idx`.
  pub(crate) fn seg_meta(&self, idx: usize) -> Option<(SpillHandle, usize)> {
    Some((*self.handle_li.get(idx)?, *self.seg_row_cnt_li.get(idx)?))
  }

  /// Discards every sealed segment and resets all state.
  pub(crate) async fn clear<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
  ) -> Result<(), Error<S::Error>> {
    self.ram.clear();
    self.ram_byte_cnt = 0;
    self.seg_row_cnt_li.clear();
    self.spilled_row_cnt = 0;
    self.row_cnt = 0;
    let handle_li = take(&mut self.handle_li);
    let mut first_err = None;
    for handle in handle_li {
      if let Err(err) = spill.discard(handle).await {
        first_err.get_or_insert(Error::Host(err));
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  fn rollback_row(&mut self, prev_byte_cnt: usize) {
    self.ram.pop();
    self.ram_byte_cnt = prev_byte_cnt;
  }

  async fn release<S: TransitionSpill>(&mut self, spill: &mut S) {
    self.ram.clear();
    self.ram_byte_cnt = 0;
    self.seg_row_cnt_li.clear();
    self.spilled_row_cnt = 0;
    self.row_cnt = 0;
    let handle_li = take(&mut self.handle_li);
    for handle in handle_li {
      let _ = spill.discard(handle).await;
    }
  }
}

impl<T: SpillItem> SpillSeq<T> {
  /// Appends one item, spilling to `spill` once the RAM budget is reached.
  pub(crate) async fn push<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    item: T,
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
    if let Err(err) = self.seal(spill).await {
      self.rollback_row(prev_byte_cnt);
      self.release(spill).await;
      return Err(err);
    }
    self.row_cnt += 1;
    Ok(())
  }

  /// Truncates the sequence back to `target_len`, discarding rolled-back spill
  /// segments and splitting any boundary segment cleanly.
  pub(crate) async fn truncate<S: TransitionSpill>(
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
      self.ram_byte_cnt = self.ram.iter().map(T::approx_byte_cnt).sum();
      self.row_cnt = target_len;
      return Ok(());
    }
    self.ram.clear();
    self.ram_byte_cnt = 0;
    self.row_cnt = self.spilled_row_cnt;
    let mut first_err = None;
    while let (Some(&handle), Some(&seg_rows)) = (self.handle_li.last(), self.seg_row_cnt_li.last())
    {
      let seg_start = self.spilled_row_cnt.saturating_sub(seg_rows);
      if seg_start >= target_len {
        self.handle_li.pop();
        self.seg_row_cnt_li.pop();
        self.spilled_row_cnt = seg_start;
        self.row_cnt = seg_start;
        if let Err(err) = spill.discard(handle).await {
          first_err.get_or_insert(Error::Host(err));
        }
      } else if self.spilled_row_cnt > target_len {
        // Read and decode the boundary segment before mutating metadata so an I/O
        // or corruption fault leaves `handle_li` and row counts consistent.
        let raw = match spill.read(handle).await {
          Ok(raw) => raw,
          Err(err) => return Err(first_err.unwrap_or(Error::Host(err))),
        };
        let mut decoded = match T::decode_segment(&raw) {
          Ok(decoded) => decoded,
          Err(err) => return Err(first_err.unwrap_or(Error::Engine(err))),
        };
        decoded.truncate(target_len - seg_start);
        self.handle_li.pop();
        self.seg_row_cnt_li.pop();
        self.ram_byte_cnt = decoded.iter().map(T::approx_byte_cnt).sum();
        self.ram = decoded;
        self.spilled_row_cnt = seg_start;
        self.row_cnt = target_len;
        if let Err(err) = spill.discard(handle).await {
          first_err.get_or_insert(Error::Host(err));
        }
        break;
      } else {
        break;
      }
    }
    self.row_cnt = self.spilled_row_cnt + self.ram.len();
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  async fn seal<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    if self.ram.is_empty() {
      return Ok(());
    }
    let seg_rows = self.ram.len();
    let raw = T::encode_segment(&self.ram)?;
    let handle = spill.write(raw).await.map_err(Error::Host)?;
    self.handle_li.push(handle);
    self.seg_row_cnt_li.push(seg_rows);
    self.spilled_row_cnt += seg_rows;
    self.ram.clear();
    self.ram_byte_cnt = 0;
    Ok(())
  }
}

/// One transition relation (`OLD TABLE` or `NEW TABLE`).
#[derive(Debug)]
pub struct TransitionBuffer {
  seq: SpillSeq<RowImage>,
}

impl TransitionBuffer {
  /// Builds an empty relation with an in-memory budget.
  pub fn new(work_mem: usize) -> Self {
    Self {
      seq: SpillSeq::new(work_mem),
    }
  }

  /// Appends one row, sealing to `spill` once the RAM budget is reached.
  ///
  /// The segment is encoded before it is written, and state changes only after
  /// the write commits. A failing encode or write rolls `ram`, `ram_byte_cnt`
  /// and `row_cnt` back and discards every segment already sealed by this
  /// buffer, so an aborted statement never leaks spill state.
  pub async fn push<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    self.seq.push(spill, row).await
  }

  /// Number of captured rows, spilled or not.
  pub const fn row_cnt(&self) -> usize {
    self.seq.row_cnt()
  }

  /// Whether no row was captured.
  pub const fn is_empty(&self) -> bool {
    self.seq.is_empty()
  }

  /// Number of sealed segments currently on the spill device.
  pub fn segment_cnt(&self) -> usize {
    self.seq.segment_cnt()
  }

  /// Resident rows kept in memory below `work_mem`.
  pub fn ram_li(&self) -> &[RowImage] {
    self.seq.ram_li()
  }

  /// Handles of sealed spill segments in insertion order.
  pub fn handle_li(&self) -> &[SpillHandle] {
    self.seq.handle_li()
  }

  /// Decodes one framed segment payload produced by this buffer.
  pub fn decode_segment_raw(raw: &[u8]) -> Result<Vec<RowImage>, EngineError> {
    RowImage::decode_segment(raw)
  }

  /// Replays the relation in insertion order.
  pub fn iter<'a, S: TransitionSpill>(&'a self, spill: &'a S) -> TransitionIter<'a, S> {
    TransitionIter {
      spill,
      ram: self.seq.ram_li().iter(),
      handle_li: self.seq.handle_li().iter(),
      pending: Vec::new().into_iter(),
    }
  }

  /// Releases every sealed segment and resets the buffer.
  pub async fn clear<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    self.seq.clear(spill).await
  }
}

/// Replays sealed segments first, then the unspilled tail.
pub struct TransitionIter<'a, S: TransitionSpill> {
  spill: &'a S,
  ram: slice::Iter<'a, RowImage>,
  handle_li: slice::Iter<'a, SpillHandle>,
  pending: IntoIter<RowImage>,
}

impl<'a, S: TransitionSpill> TransitionIter<'a, S> {
  /// Yields the next row, borrowing the unspilled tail and owning decoded rows.
  pub async fn next_row(&mut self) -> Option<Result<Cow<'a, RowImage>, Error<S::Error>>> {
    loop {
      if let Some(row) = self.pending.next() {
        return Some(Ok(Cow::Owned(row)));
      }
      let Some(&handle) = self.handle_li.next() else {
        return self.ram.next().map(|row| Ok(Cow::Borrowed(row)));
      };
      let raw = match self.spill.read(handle).await {
        Ok(raw) => raw,
        Err(err) => return Some(Err(Error::Host(err))),
      };
      match codec::decode_segment(&raw) {
        Ok(row_li) => self.pending = row_li.into_iter(),
        Err(err) => return Some(Err(Error::Engine(err))),
      }
    }
  }
}

/// OLD and NEW transition relations of one statement.
#[derive(Debug)]
pub struct TransitionCapture {
  /// `OLD TABLE` rows.
  pub old: Option<TransitionBuffer>,
  /// `NEW TABLE` rows.
  pub new: Option<TransitionBuffer>,
}

impl TransitionCapture {
  /// Allocates only the relations the statement needs.
  pub fn new(need_old: bool, need_new: bool, work_mem: usize) -> Self {
    Self {
      old: need_old.then(|| TransitionBuffer::new(work_mem)),
      new: need_new.then(|| TransitionBuffer::new(work_mem)),
    }
  }

  /// Captures one old row when the statement requested `OLD TABLE`.
  pub async fn push_old<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    let pushed = match self.old.as_mut() {
      Some(buffer) => buffer.push(spill, row).await,
      None => Ok(()),
    };
    self.settle_push(spill, pushed).await
  }

  /// Captures one new row when the statement requested `NEW TABLE`.
  pub async fn push_new<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    let pushed = match self.new.as_mut() {
      Some(buffer) => buffer.push(spill, row).await,
      None => Ok(()),
    };
    self.settle_push(spill, pushed).await
  }

  /// Discards both relations when one capture fails, then returns the fault.
  async fn settle_push<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    pushed: Result<(), Error<S::Error>>,
  ) -> Result<(), Error<S::Error>> {
    match pushed {
      Ok(()) => Ok(()),
      Err(err) => {
        let _ = self.clear(spill).await;
        Err(err)
      }
    }
  }

  /// Builds the shared view handed to one statement trigger function.
  pub fn view<'a, S: TransitionSpill>(
    &'a self,
    spill: &'a S,
    name: &'a TransitionName,
  ) -> TransitionTable<'a, S> {
    TransitionTable {
      old_alias: name.old.as_deref(),
      new_alias: name.new.as_deref(),
      old: if name.old.is_some() {
        self.old.as_ref()
      } else {
        None
      },
      new: if name.new.is_some() {
        self.new.as_ref()
      } else {
        None
      },
      spill,
    }
  }

  /// Releases every sealed segment of both relations.
  pub async fn clear<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    let mut first_err = None;
    if let Some(buffer) = self.old.as_mut()
      && let Err(err) = buffer.clear(spill).await
    {
      first_err = Some(err);
    }
    if let Some(buffer) = self.new.as_mut()
      && let Err(err) = buffer.clear(spill).await
      && first_err.is_none()
    {
      first_err = Some(err);
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }
}

/// Transition relations exposed to one statement trigger function.
///
/// All access is through shared borrows, so a trigger query can scan both
/// relations at once.
pub struct TransitionTable<'a, S: TransitionSpill> {
  old_alias: Option<&'a str>,
  new_alias: Option<&'a str>,
  old: Option<&'a TransitionBuffer>,
  new: Option<&'a TransitionBuffer>,
  spill: &'a S,
}

impl<'a, S: TransitionSpill> TransitionTable<'a, S> {
  /// Alias of `OLD TABLE`, when the trigger declared one.
  pub const fn old_alias(&self) -> Option<&'a str> {
    self.old_alias
  }

  /// Alias of `NEW TABLE`, when the trigger declared one.
  pub const fn new_alias(&self) -> Option<&'a str> {
    self.new_alias
  }

  /// Replays the old relation.
  pub fn old_row_iter(&self) -> Option<TransitionIter<'a, S>> {
    let buffer = self.old?;
    Some(buffer.iter(self.spill))
  }

  /// Replays the new relation.
  pub fn new_row_iter(&self) -> Option<TransitionIter<'a, S>> {
    let buffer = self.new?;
    Some(buffer.iter(self.spill))
  }

  /// Underlying old-row transition buffer, when declared and captured.
  pub const fn old_buffer(&self) -> Option<&'a TransitionBuffer> {
    self.old
  }

  /// Underlying new-row transition buffer, when declared and captured.
  pub const fn new_buffer(&self) -> Option<&'a TransitionBuffer> {
    self.new
  }
}
