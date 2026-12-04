//! Bounded transition-table capture with disk spill.
//!
//! Rows stay in RAM until the buffer reaches `work_mem`. The buffer then seals
//! its rows into one segment protected by [`anydb_fory::Frame`] (short
//! segments stay verbatim) and hands the bytes to the host's
//! [`TransitionSpill`]. Reading replays sealed segments one at a time,
//! so peak memory is one segment plus the live remainder instead of the full
//! transition relation.

use core::mem::take;
use std::{slice, vec::IntoIter};

use crate::{
  codec,
  error::{Error, HostFailure},
  meta::TransitionName,
  row::RowImage,
};

/// PostgreSQL's default `work_mem`, the in-memory transition budget.
pub const DEFAULT_WORK_MEM: usize = 4 << 20;

/// Host-defined identifier of one sealed spill segment.
///
/// The engine passes it back to [`TransitionSpill::read`] and
/// [`TransitionSpill::release`] without interpreting the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SpillHandle(pub u64);

/// Byte store behind sealed transition segments.
///
/// The executor usually implements this over a per-core temporary file, a
/// blob handle or an in-memory test buffer. Payloads are already protected by
/// [`anydb_fory::Frame::pack_adaptive`], so the store only moves opaque
/// bytes.
pub trait TransitionSpill {
  /// Failure type of the spill device.
  type Error: HostFailure;

  /// Persists one framed segment.
  fn write(&mut self, raw: &[u8]) -> Result<SpillHandle, Self::Error>;

  /// Loads one framed segment.
  fn read(&mut self, handle: SpillHandle) -> Result<Vec<u8>, Self::Error>;

  /// Releases a segment that will not be read again.
  fn release(&mut self, handle: SpillHandle) -> Result<(), Self::Error>;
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
  pub fn push<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    let byte_cnt = row.approx_byte_cnt();
    if self.ram_byte_cnt > 0 && self.ram_byte_cnt.saturating_add(byte_cnt) > self.work_mem {
      self.seal(spill)?;
    }
    self.ram_byte_cnt = self.ram_byte_cnt.saturating_add(byte_cnt);
    self.ram.push(row);
    self.row_cnt += 1;
    if self.work_mem == 0 || self.ram_byte_cnt >= self.work_mem {
      self.seal(spill)?;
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
  ///
  /// The iterator borrows the spill device, so segment bytes are released only
  /// by [`TransitionBuffer::clear`] after every trigger has read the relation.
  pub fn iter<'a, S: TransitionSpill>(&'a self, spill: &'a mut S) -> TransitionIter<'a, S> {
    TransitionIter {
      spill,
      ram: self.ram.iter(),
      handle_li: self.handle_li.iter(),
      pending: Vec::new().into_iter(),
    }
  }

  /// Releases every sealed segment and resets the buffer.
  pub fn clear<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    self.ram.clear();
    self.ram_byte_cnt = 0;
    self.row_cnt = 0;
    let handle_li = take(&mut self.handle_li);
    let mut first_err = None;
    for handle in handle_li {
      if let Err(err) = spill.release(handle) {
        first_err.get_or_insert(Error::Host(err));
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Encodes the RAM rows into one framed segment.
  fn seal<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    if self.ram.is_empty() {
      return Ok(());
    }
    let raw = codec::encode_segment(&self.ram)?;
    let handle = spill.write(&raw).map_err(Error::Host)?;
    self.handle_li.push(handle);
    self.ram.clear();
    self.ram_byte_cnt = 0;
    Ok(())
  }
}

/// Replays the sealed segments first, then the unspilled tail.
pub struct TransitionIter<'a, S: TransitionSpill> {
  spill: &'a mut S,
  ram: slice::Iter<'a, RowImage>,
  handle_li: slice::Iter<'a, SpillHandle>,
  pending: IntoIter<RowImage>,
}

impl<S: TransitionSpill> Iterator for TransitionIter<'_, S> {
  type Item = Result<RowImage, Error<S::Error>>;

  fn next(&mut self) -> Option<Self::Item> {
    loop {
      if let Some(row) = self.pending.next() {
        return Some(Ok(row));
      }
      let Some(&handle) = self.handle_li.next() else {
        return self.ram.next().cloned().map(Ok);
      };
      let raw = match self.spill.read(handle) {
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
  pub fn push_old<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    match self.old.as_mut() {
      Some(buffer) => buffer.push(spill, row),
      None => Ok(()),
    }
  }

  /// Captures one new row when the statement requested `NEW TABLE`.
  pub fn push_new<S: TransitionSpill>(
    &mut self,
    spill: &mut S,
    row: RowImage,
  ) -> Result<(), Error<S::Error>> {
    match self.new.as_mut() {
      Some(buffer) => buffer.push(spill, row),
      None => Ok(()),
    }
  }

  /// Builds the view handed to one statement trigger function.
  pub fn view<'a, S: TransitionSpill>(
    &'a mut self,
    spill: &'a mut S,
    name: &'a TransitionName,
  ) -> TransitionTable<'a, S> {
    TransitionTable {
      old_alias: name.old.as_deref(),
      new_alias: name.new.as_deref(),
      old: if name.old.is_some() {
        self.old.as_mut()
      } else {
        None
      },
      new: if name.new.is_some() {
        self.new.as_mut()
      } else {
        None
      },
      spill,
    }
  }

  /// Releases every sealed segment of both relations.
  ///
  /// Both relations are cleared even when one release fails; the first error
  /// is returned.
  pub fn clear<S: TransitionSpill>(&mut self, spill: &mut S) -> Result<(), Error<S::Error>> {
    let mut first_err = None;
    if let Some(buffer) = self.old.as_mut()
      && let Err(err) = buffer.clear(spill)
    {
      first_err = Some(err);
    }
    if let Some(buffer) = self.new.as_mut()
      && let Err(err) = buffer.clear(spill)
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
pub struct TransitionTable<'a, S: TransitionSpill> {
  old_alias: Option<&'a str>,
  new_alias: Option<&'a str>,
  old: Option<&'a mut TransitionBuffer>,
  new: Option<&'a mut TransitionBuffer>,
  spill: &'a mut S,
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
  pub fn old_row_iter(&mut self) -> Option<TransitionIter<'_, S>> {
    let buffer = self.old.as_deref_mut()?;
    Some(buffer.iter(&mut *self.spill))
  }

  /// Replays the new relation.
  pub fn new_row_iter(&mut self) -> Option<TransitionIter<'_, S>> {
    let buffer = self.new.as_deref_mut()?;
    Some(buffer.iter(&mut *self.spill))
  }
}
