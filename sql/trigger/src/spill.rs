//! Bounded transition-table capture with async disk spill.
//!
//! Rows stay in RAM until the buffer reaches `work_mem`. The buffer then seals
//! its rows into one segment protected by [`anydb_fory::Frame`] and hands the
//! bytes to the host's [`TransitionSpill`]. Reading replays sealed segments one
//! segment at a time and yields one row per `next_row` call.

use core::{future::Future, mem::take};
use std::{borrow::Cow, slice, vec::IntoIter};

use crate::{
  codec,
  error::{Error, HostFailure},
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

/// One transition relation (`OLD TABLE` or `NEW TABLE`).
#[derive(Debug)]
pub struct TransitionBuffer {
  work_mem: usize,
  ram: Vec<RowImage>,
  ram_byte_cnt: usize,
  handle_li: Vec<SpillHandle>,
  row_cnt: usize,
}

impl TransitionBuffer {
  /// Builds an empty relation with an in-memory budget.
  pub fn new(work_mem: usize) -> Self {
    Self {
      work_mem,
      ram: Vec::new(),
      ram_byte_cnt: 0,
      handle_li: Vec::new(),
      row_cnt: 0,
    }
  }

  /// Appends one row, sealing to `spill` once the RAM budget is reached.
  ///
  /// State is mutated only after the row is either accepted in RAM or sealed
  /// successfully, so a failing seal leaves the buffer unchanged.
  pub async fn push<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    let byte_cnt = row.approx_byte_cnt();
    let seal_first =
      self.ram_byte_cnt > 0 && self.ram_byte_cnt.saturating_add(byte_cnt) > self.work_mem;
    if seal_first {
      self.seal(spill).await?;
    }
    self.ram.push(row);
    self.ram_byte_cnt = self.ram_byte_cnt.saturating_add(byte_cnt);
    self.row_cnt += 1;
    if self.work_mem == 0 || self.ram_byte_cnt >= self.work_mem {
      self.seal(spill).await?;
    }
    Ok(())
  }

  /// Number of captured rows, spilled or not.
  pub const fn row_cnt(&self) -> usize {
    self.row_cnt
  }

  /// Whether no row was captured.
  pub const fn is_empty(&self) -> bool {
    self.row_cnt == 0
  }

  /// Number of sealed segments currently on the spill device.
  pub fn segment_cnt(&self) -> usize {
    self.handle_li.len()
  }

  /// Replays the relation in insertion order.
  pub fn iter<'a, S: TransitionSpill>(&'a self, spill: &'a S) -> TransitionIter<'a, S> {
    TransitionIter {
      spill,
      ram: self.ram.iter(),
      handle_li: self.handle_li.iter(),
      pending: Vec::new().into_iter(),
    }
  }

  /// Releases every sealed segment and resets the buffer.
  pub async fn clear<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    self.ram.clear();
    self.ram_byte_cnt = 0;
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

  /// Encodes the RAM rows into one framed segment.
  async fn seal<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    if self.ram.is_empty() {
      return Ok(());
    }
    let raw = codec::encode_segment(&self.ram)?;
    let handle = spill.write(raw).await.map_err(Error::Host)?;
    self.handle_li.push(handle);
    self.ram.clear();
    self.ram_byte_cnt = 0;
    Ok(())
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
    match self.old.as_mut() {
      Some(buffer) => buffer.push(spill, row).await,
      None => Ok(()),
    }
  }

  /// Captures one new row when the statement requested `NEW TABLE`.
  pub async fn push_new<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    match self.new.as_mut() {
      Some(buffer) => buffer.push(spill, row).await,
      None => Ok(()),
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
}
