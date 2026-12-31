//! Bidirectional cursor over a [`BlockRef`].

use alloc::vec::Vec;
use core::{cmp::Ordering, fmt};

use crate::view::{BlockRef, Entry, EntryBounds, RestartSearch};

/// Bidirectional cursor over a [`BlockRef`].
#[derive(Clone)]
pub struct Cursor<'a> {
  block: BlockRef<'a>,
  entry_idx: usize,
  offset: usize,
  next_offset: usize,
  group_idx: usize,
  group_rem: usize,
  group_end: usize,
  key_buf: Vec<u8>,
  val: &'a [u8],
}

impl fmt::Debug for Cursor<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Cursor")
      .field("valid", &self.valid())
      .field("entry_idx", &self.entry_idx)
      .finish()
  }
}

impl<'a> Cursor<'a> {
  #[inline]
  pub(crate) fn new_invalid(block: BlockRef<'a>) -> Self {
    Self {
      block,
      entry_idx: block.len(),
      offset: 0,
      next_offset: 0,
      group_idx: 0,
      group_rem: 0,
      group_end: 0,
      key_buf: Vec::new(),
      val: &[],
    }
  }

  #[inline]
  fn invalidate(&mut self) {
    self.entry_idx = self.block.len();
    self.offset = 0;
    self.next_offset = 0;
    self.group_idx = 0;
    self.group_rem = 0;
    self.group_end = 0;
    self.key_buf.clear();
    self.val = &[];
  }

  #[inline]
  pub(crate) fn set_from_restart(
    &mut self,
    restart_idx: usize,
    off: usize,
    group_end: usize,
    entry: Entry<'a>,
  ) {
    let interval = self.block.restart_interval() as usize;
    let entry_idx = restart_idx * interval;
    let rem_in_group = self.block.len().saturating_sub(entry_idx + 1);
    self.entry_idx = entry_idx;
    self.offset = off;
    self.next_offset = entry.next_offset;
    self.group_idx = restart_idx;
    self.group_rem = interval.saturating_sub(1).min(rem_in_group);
    self.group_end = group_end;
    self.key_buf.clear();
    self.key_buf.extend_from_slice(entry.suffix);
    self.val = entry.val;
  }

  pub(crate) fn load_restart(&mut self, restart_idx: usize) -> bool {
    let Ok((off, group_end, entry)) = self.block.decode_restart_entry(restart_idx) else {
      self.invalidate();
      return false;
    };
    self.set_from_restart(restart_idx, off, group_end, entry);
    true
  }

  /// Returns `true` if the cursor currently points at a valid entry.
  #[inline]
  pub fn valid(&self) -> bool {
    self.entry_idx < self.block.len()
  }

  /// Returns the current key slice, or `None` when invalid.
  #[inline]
  pub fn key(&self) -> Option<&[u8]> {
    self.valid().then_some(self.key_buf.as_slice())
  }

  /// Returns the current borrowed value slice, or `None` when invalid.
  #[inline]
  pub fn val(&self) -> Option<&'a [u8]> {
    self.valid().then_some(self.val)
  }

  /// Moves the cursor to the first entry in the block.
  pub fn seek_to_first(&mut self) {
    if self.block.is_empty() {
      self.invalidate();
      return;
    }
    self.load_restart(0);
  }

  /// Moves the cursor to the last entry in the block.
  pub fn seek_to_last(&mut self) {
    if self.block.is_empty() {
      self.invalidate();
      return;
    }
    let last_idx = self.block.len() - 1;
    let restart_idx = last_idx / (self.block.restart_interval() as usize);
    if !self.load_restart(restart_idx) {
      return;
    }
    while self.valid() && self.entry_idx < last_idx {
      if !self.advance() {
        break;
      }
    }
  }

  /// Advances to the next entry, returning `true` if the cursor remains valid.
  pub fn advance(&mut self) -> bool {
    if !self.valid() {
      return false;
    }
    let next_idx = self.entry_idx + 1;
    let entry_n = self.block.len();
    if next_idx >= entry_n {
      self.invalidate();
      return false;
    }

    let cur_off = self.next_offset;
    let is_restart = self.group_rem == 0;
    let (group_idx, group_end, group_rem) = if is_restart {
      let next_group_idx = self.group_idx + 1;
      if cur_off != self.group_end {
        self.invalidate();
        return false;
      }
      let Some(next_end) = self.block.group_end(next_group_idx) else {
        self.invalidate();
        return false;
      };
      let interval = self.block.restart_interval() as usize;
      let rem_in_group = (entry_n - next_idx).min(interval) - 1;
      (next_group_idx, next_end, rem_in_group)
    } else {
      (self.group_idx, self.group_end, self.group_rem - 1)
    };

    let bounds = EntryBounds {
      offset: cur_off,
      group_end,
      max_shared: (!is_restart).then_some(self.key_buf.len()),
      must_exhaust_group: group_rem == 0,
    };
    let Ok(entry) = self.block.decode_group_entry(bounds) else {
      self.invalidate();
      return false;
    };

    self.key_buf.truncate(entry.shared_len);
    self.key_buf.extend_from_slice(entry.suffix);
    self.entry_idx = next_idx;
    self.offset = cur_off;
    self.next_offset = entry.next_offset;
    self.group_idx = group_idx;
    self.group_rem = group_rem;
    self.group_end = group_end;
    self.val = entry.val;
    true
  }

  /// Moves to the previous entry, returning `true` if the cursor remains valid.
  pub fn prev(&mut self) -> bool {
    if !self.valid() || self.entry_idx == 0 {
      self.invalidate();
      return false;
    }
    let target_idx = self.entry_idx - 1;
    let stop_off = self.offset;
    let interval = self.block.restart_interval() as usize;
    let restart_idx = target_idx / interval;
    if !self.load_restart(restart_idx) {
      return false;
    }
    while self.valid() && self.entry_idx < target_idx {
      if self.next_offset >= stop_off {
        self.invalidate();
        return false;
      }
      if !self.advance() {
        return false;
      }
    }
    if self.next_offset != stop_off {
      self.invalidate();
      return false;
    }
    true
  }
}

impl<'a> BlockRef<'a> {
  /// Returns a cursor positioned at the first entry, or invalid if the block is empty.
  pub fn iter(&self) -> Cursor<'a> {
    let mut cursor = Cursor::new_invalid(*self);
    cursor.seek_to_first();
    cursor
  }

  fn seek_by<const BYTE_LCP: bool, F>(&self, target: &[u8], cmp: &mut F) -> Cursor<'a>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    let mut cursor = Cursor::new_invalid(*self);
    let hit = if BYTE_LCP {
      self.search_restart(target)
    } else {
      self.search_restart_with_cmp(target, cmp)
    };
    let Some(hit) = hit else {
      return cursor;
    };
    match hit {
      RestartSearch::Exact {
        restart_idx,
        off,
        group_end,
        entry,
      } => {
        cursor.set_from_restart(restart_idx, off, group_end, entry);
        cursor
      }
      RestartSearch::Below(cand) => {
        let start_restart = cand.map_or(0, |c| c.restart_idx);
        if !cursor.load_restart(start_restart) {
          return cursor;
        }
        while cursor.valid() && cmp(cursor.key_buf.as_slice(), target) == Ordering::Less {
          cursor.advance();
        }
        cursor
      }
    }
  }

  /// Returns a cursor positioned at the first entry whose key is `>= target`.
  ///
  /// Blocks constructed with [`crate::BlockBuilder::push_with_cmp`] must always
  /// be queried with the exact same total-order comparator via [`Self::seek_with_cmp`];
  /// mixing comparators produces silently wrong results.
  #[inline]
  pub fn seek(&self, target: &[u8]) -> Cursor<'a> {
    let mut byte_cmp = |a: &[u8], b: &[u8]| a.cmp(b);
    self.seek_by::<true, _>(target, &mut byte_cmp)
  }

  /// Returns a cursor positioned at the first entry whose key is `>= target` under custom total
  /// ordering `cmp`.
  ///
  /// Must use the exact same total-order comparator that built the block.
  #[inline]
  pub fn seek_with_cmp<F>(&self, target: &[u8], mut cmp: F) -> Cursor<'a>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    self.seek_by::<false, _>(target, &mut cmp)
  }
}
