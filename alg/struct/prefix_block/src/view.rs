//! Zero-copy borrowed block view and owned immutable block wrapper.

use alloc::{boxed::Box, vec::Vec};
use core::{cmp::Ordering, fmt};

use byte_varint::decode_var_u32;
use eliasfano::{EliasFano, EliasFanoRef};

use crate::{
  FLAG_U16_RESTARTS, FOOTER_LEN, MAGIC, VERSION, cursor::Cursor, error::Error,
  simd::common_prefix_len,
};

pub(crate) struct Entry<'a> {
  pub(crate) shared_len: usize,
  pub(crate) suffix: &'a [u8],
  pub(crate) val: &'a [u8],
  pub(crate) next_offset: usize,
}

pub(crate) struct EntryBounds {
  pub(crate) offset: usize,
  pub(crate) group_end: usize,
  pub(crate) max_shared: Option<usize>,
  pub(crate) must_exhaust_group: bool,
}

#[inline]
fn read_u16_le(buf: &[u8], offset: usize) -> u16 {
  u16::from_le_bytes([buf[offset], buf[offset + 1]])
}

#[inline]
fn read_u32_le(buf: &[u8], offset: usize) -> u32 {
  u32::from_le_bytes([
    buf[offset],
    buf[offset + 1],
    buf[offset + 2],
    buf[offset + 3],
  ])
}

#[inline]
fn decode_u32(buf: &[u8]) -> Result<(usize, usize), Error> {
  let (value, used) = decode_var_u32(buf).map_err(|_| Error::CorruptEntry)?;
  let value = usize::try_from(value).map_err(|_| Error::CorruptEntry)?;
  Ok((value, used))
}

#[inline]
fn cmp_key_with_lcp(entry_slice: &[u8], key_slice: &[u8]) -> (Ordering, usize) {
  let lcp = common_prefix_len(entry_slice, key_slice);
  let ord = if lcp == entry_slice.len() && lcp == key_slice.len() {
    Ordering::Equal
  } else if lcp == entry_slice.len() {
    Ordering::Less
  } else if lcp == key_slice.len() {
    Ordering::Greater
  } else {
    entry_slice[lcp].cmp(&key_slice[lcp])
  };
  (ord, lcp)
}

#[derive(Clone, Copy)]
pub(crate) enum RestartTable<'a> {
  U16(&'a [u8]),
  Ef(EliasFanoRef<'a>),
}

impl<'a> RestartTable<'a> {
  #[inline]
  pub(crate) fn len(self) -> usize {
    match self {
      Self::U16(bytes) => bytes.len() / 2,
      Self::Ef(ef) => ef.len(),
    }
  }

  #[inline]
  pub(crate) fn get(self, idx: usize) -> Option<usize> {
    match self {
      Self::U16(bytes) => {
        let off = idx.checked_mul(2)?;
        let slice = bytes.get(off..off + 2)?;
        Some(u16::from_le_bytes([slice[0], slice[1]]) as usize)
      }
      Self::Ef(ef) => ef.get(idx).map(|v| v as usize),
    }
  }
}

#[derive(Clone, Copy)]
pub(crate) struct RestartCandidate<'a> {
  pub(crate) restart_idx: usize,
  next_offset: usize,
  head_suffix: &'a [u8],
  lcp: usize,
  group_end: usize,
}

pub(crate) enum RestartSearch<'a> {
  Exact {
    restart_idx: usize,
    off: usize,
    group_end: usize,
    entry: Entry<'a>,
  },
  Below(Option<RestartCandidate<'a>>),
}

/// Owned immutable prefix-compressed block validated once at construction.
#[derive(Clone)]
pub struct Block {
  raw: Box<[u8]>,
  data_len: usize,
  restart_end: usize,
  ef_restarts: Option<EliasFano>,
  restart_interval: u16,
  entry_n: u32,
}

impl fmt::Debug for Block {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Block")
      .field("len", &self.entry_n)
      .field("restart_interval", &self.restart_interval)
      .field("data_len", &self.data_len)
      .finish()
  }
}

impl Block {
  /// Strictly validates the footer and restart index once, owning `raw` with zero copy.
  pub fn from_bytes(raw: Box<[u8]>) -> Result<Self, Error> {
    let view = BlockRef::from_bytes(&raw)?;
    let ef_restarts = match view.restarts {
      RestartTable::U16(_) => None,
      RestartTable::Ef(ef) => Some(EliasFano::from(ef)),
    };
    Ok(Self {
      data_len: view.data.len(),
      restart_end: raw.len() - FOOTER_LEN,
      ef_restarts,
      restart_interval: view.restart_interval,
      entry_n: view.entry_n,
      raw,
    })
  }

  /// Borrows a zero-revalidation [`BlockRef`] backed by this owned block.
  #[inline]
  pub fn as_ref(&self) -> BlockRef<'_> {
    let restarts = match &self.ef_restarts {
      Some(ef) => RestartTable::Ef(ef.as_ref()),
      None => RestartTable::U16(&self.raw[self.data_len..self.restart_end]),
    };
    BlockRef {
      data: &self.raw[..self.data_len],
      restarts,
      restart_interval: self.restart_interval,
      entry_n: self.entry_n,
    }
  }

  /// Returns the raw serialized block bytes.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    &self.raw
  }

  /// Returns the number of entries in the block.
  #[inline]
  pub const fn len(&self) -> usize {
    self.entry_n as usize
  }

  /// Returns `true` if the block contains no entries.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.entry_n == 0
  }

  /// Returns the configured restart interval.
  #[inline]
  pub const fn restart_interval(&self) -> u16 {
    self.restart_interval
  }

  /// Looks up `key` without re-validating the footer or restart index.
  ///
  /// Blocks constructed with [`crate::BlockBuilder::push_with_cmp`] must always
  /// be queried with the exact same total-order comparator via [`Self::get_with_cmp`];
  /// mixing comparators produces silently wrong results.
  #[inline]
  pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
    self.as_ref().get(key)
  }

  /// Looks up `key` under custom total ordering `cmp` without re-validating the block.
  ///
  /// Must use the exact same total-order comparator that built the block.
  #[inline]
  pub fn get_with_cmp<F>(&self, key: &[u8], cmp: F) -> Option<&[u8]>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    self.as_ref().get_with_cmp(key, cmp)
  }

  /// Returns the value slice of the first entry whose key is `>= key` without heap allocation.
  ///
  /// Blocks constructed with [`crate::BlockBuilder::push_with_cmp`] must always
  /// be queried with the exact same total-order comparator via [`Self::lower_bound_with_cmp`];
  /// mixing comparators produces silently wrong results.
  #[inline]
  pub fn lower_bound(&self, key: &[u8]) -> Option<&[u8]> {
    self.as_ref().lower_bound(key)
  }

  /// Returns the value slice of the first entry whose key is `>= key` under custom total
  /// ordering `cmp`.
  ///
  /// Must use the exact same total-order comparator that built the block.
  #[inline]
  pub fn lower_bound_with_cmp<F>(&self, key: &[u8], cmp: F) -> Option<&[u8]>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    self.as_ref().lower_bound_with_cmp(key, cmp)
  }

  /// Returns a cursor positioned at the first entry.
  #[inline]
  pub fn iter(&self) -> Cursor<'_> {
    self.as_ref().iter()
  }

  /// Returns a cursor positioned at the first entry whose key is `>= target`.
  ///
  /// Blocks constructed with [`crate::BlockBuilder::push_with_cmp`] must always
  /// be queried with the exact same total-order comparator via [`Self::seek_with_cmp`];
  /// mixing comparators produces silently wrong results.
  #[inline]
  pub fn seek(&self, target: &[u8]) -> Cursor<'_> {
    self.as_ref().seek(target)
  }

  /// Returns a cursor positioned at the first entry whose key is `>= target` under custom
  /// total ordering `cmp`.
  ///
  /// Must use the exact same total-order comparator that built the block.
  #[inline]
  pub fn seek_with_cmp<F>(&self, target: &[u8], cmp: F) -> Cursor<'_>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    self.as_ref().seek_with_cmp(target, cmp)
  }
}

/// Zero-copy borrowed view directly over serialized prefix-block bytes.
#[derive(Clone, Copy)]
pub struct BlockRef<'a> {
  pub(crate) data: &'a [u8],
  pub(crate) restarts: RestartTable<'a>,
  restart_interval: u16,
  entry_n: u32,
}

impl fmt::Debug for BlockRef<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BlockRef")
      .field("len", &self.entry_n)
      .field("restart_interval", &self.restart_interval)
      .field("data_len", &self.data.len())
      .finish()
  }
}

impl<'a> BlockRef<'a> {
  /// Strictly validates the footer and restart index, returning a zero-copy view.
  pub fn from_bytes(buf: &'a [u8]) -> Result<Self, Error> {
    if buf.len() < FOOTER_LEN {
      return Err(Error::Truncated);
    }
    let body_end = buf.len() - FOOTER_LEN;
    let body = &buf[..body_end];
    let footer = &buf[body_end..];

    let (version, restart_interval, entry_n) = (
      read_u16_le(footer, 4),
      read_u16_le(footer, 6),
      read_u32_le(footer, 8),
    );
    let (data_len, r_len, flags) = (
      read_u32_le(footer, 12) as usize,
      read_u32_le(footer, 16) as usize,
      read_u32_le(footer, 20),
    );
    if footer[0..4] != MAGIC || version != VERSION || (flags != 0 && flags != FLAG_U16_RESTARTS) {
      return Err(Error::InvalidFormat);
    }
    if restart_interval == 0 {
      return Err(Error::InvalidLayout);
    }
    let expected_body = data_len.checked_add(r_len).ok_or(Error::InvalidLayout)?;
    match body.len().cmp(&expected_body) {
      Ordering::Less => return Err(Error::Truncated),
      Ordering::Greater => return Err(Error::InvalidLayout),
      Ordering::Equal => {}
    }

    let (data, r_buf) = (&body[..data_len], &body[data_len..]);
    let restarts = if flags == FLAG_U16_RESTARTS {
      if !r_len.is_multiple_of(2) {
        return Err(Error::InvalidLayout);
      }
      RestartTable::U16(r_buf)
    } else {
      RestartTable::Ef(EliasFanoRef::from_bytes(r_buf).map_err(|_| Error::InvalidLayout)?)
    };

    if entry_n == 0 {
      if data_len != 0 || restarts.len() != 0 {
        return Err(Error::InvalidLayout);
      }
    } else {
      let expected_restart = (entry_n as usize).div_ceil(restart_interval as usize);
      if data_len == 0 || restarts.len() != expected_restart {
        return Err(Error::InvalidLayout);
      }
      let mut prev_off: Option<usize> = None;
      for idx in 0..restarts.len() {
        let off = restarts.get(idx).ok_or(Error::InvalidLayout)?;
        if !prev_off.map_or(off == 0, |prev| off > prev) || off >= data_len || data[off] != 0 {
          return Err(Error::InvalidLayout);
        }
        prev_off = Some(off);
      }
    }

    Ok(Self {
      data,
      restarts,
      restart_interval,
      entry_n,
    })
  }

  /// Returns the number of entries in the block.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry_n as usize
  }

  /// Returns `true` if the block contains no entries.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_n == 0
  }

  /// Returns the configured restart interval.
  #[inline]
  pub fn restart_interval(&self) -> u16 {
    self.restart_interval
  }

  #[inline]
  pub(crate) fn group_end(&self, restart_idx: usize) -> Option<usize> {
    if restart_idx + 1 < self.restarts.len() {
      self.restarts.get(restart_idx + 1)
    } else {
      Some(self.data.len())
    }
  }

  #[inline]
  pub(crate) fn decode_group_entry(&self, bounds: EntryBounds) -> Result<Entry<'a>, Error> {
    let rem = self.data.get(bounds.offset..).ok_or(Error::CorruptEntry)?;
    let (shared_len, c1) = decode_u32(rem)?;
    let rem = &rem[c1..];
    let (suffix_len, c2) = decode_u32(rem)?;
    let rem = &rem[c2..];
    let (val_len, c3) = decode_u32(rem)?;
    let header_len = c1
      .checked_add(c2)
      .and_then(|n| n.checked_add(c3))
      .ok_or(Error::CorruptEntry)?;
    let payload_start = bounds
      .offset
      .checked_add(header_len)
      .ok_or(Error::CorruptEntry)?;
    let val_start = payload_start
      .checked_add(suffix_len)
      .ok_or(Error::CorruptEntry)?;
    let next_offset = val_start.checked_add(val_len).ok_or(Error::CorruptEntry)?;
    let shared_ok = bounds
      .max_shared
      .map_or(shared_len == 0, |max_s| shared_len <= max_s);
    let span_ok = if bounds.must_exhaust_group {
      next_offset == bounds.group_end
    } else {
      next_offset < bounds.group_end
    };
    if next_offset > self.data.len() || !shared_ok || !span_ok {
      return Err(Error::CorruptEntry);
    }
    Ok(Entry {
      shared_len,
      suffix: &self.data[payload_start..val_start],
      val: &self.data[val_start..next_offset],
      next_offset,
    })
  }

  #[inline]
  pub(crate) fn decode_restart_entry(
    &self,
    restart_idx: usize,
  ) -> Result<(usize, usize, Entry<'a>), Error> {
    let off = self.restarts.get(restart_idx).ok_or(Error::InvalidLayout)?;
    let group_end = self.group_end(restart_idx).ok_or(Error::InvalidLayout)?;
    let interval = self.restart_interval as usize;
    let rem_entries = (self.entry_n as usize).saturating_sub(restart_idx * interval);
    let entry = self.decode_group_entry(EntryBounds {
      offset: off,
      group_end,
      max_shared: None,
      must_exhaust_group: rem_entries == 1 || interval == 1,
    })?;
    Ok((off, group_end, entry))
  }

  fn search_restart_by<F>(&self, mut cmp_entry: F) -> Option<RestartSearch<'a>>
  where
    F: FnMut(&[u8]) -> (Ordering, usize),
  {
    if self.entry_n == 0 {
      return None;
    }

    let mut lo = 0usize;
    let mut hi = self.restarts.len();
    let mut best_restart: Option<RestartCandidate<'a>> = None;

    while lo < hi {
      let mid = lo + (hi - lo) / 2;
      let (off, group_end, entry) = self.decode_restart_entry(mid).ok()?;
      let (ord, lcp) = cmp_entry(entry.suffix);
      match ord {
        Ordering::Equal => {
          return Some(RestartSearch::Exact {
            restart_idx: mid,
            off,
            group_end,
            entry,
          });
        }
        Ordering::Less => {
          best_restart = Some(RestartCandidate {
            restart_idx: mid,
            next_offset: entry.next_offset,
            head_suffix: entry.suffix,
            lcp,
            group_end,
          });
          lo = mid + 1;
        }
        Ordering::Greater => hi = mid,
      }
    }

    Some(RestartSearch::Below(best_restart))
  }

  #[inline]
  pub(crate) fn search_restart(&self, key: &[u8]) -> Option<RestartSearch<'a>> {
    self.search_restart_by(|entry| cmp_key_with_lcp(entry, key))
  }

  #[inline]
  pub(crate) fn search_restart_with_cmp<F>(
    &self,
    key: &[u8],
    cmp: &mut F,
  ) -> Option<RestartSearch<'a>>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    self.search_restart_by(|entry| (cmp(entry, key), 0))
  }

  fn scan_group_for_key(
    &self,
    cand: RestartCandidate<'a>,
    key: &[u8],
    lower_bound: bool,
  ) -> Option<&'a [u8]> {
    let group_idx = cand.restart_idx;
    let mut pos = cand.next_offset;
    let mut prev_len = cand.head_suffix.len();
    let mut lcp = cand.lcp;
    let group_end = cand.group_end;
    let interval = self.restart_interval as usize;
    let max_step = interval.saturating_sub(1);
    let group_rem = (self.entry_n as usize).saturating_sub(group_idx * interval + 1);
    let step_limit = max_step.min(group_rem);

    for step in 0..step_limit {
      let must_exhaust_group = step + 1 == step_limit;
      let entry = self
        .decode_group_entry(EntryBounds {
          offset: pos,
          group_end,
          max_shared: Some(prev_len),
          must_exhaust_group,
        })
        .ok()?;
      pos = entry.next_offset;
      prev_len = entry.shared_len.checked_add(entry.suffix.len())?;

      match entry.shared_len.cmp(&lcp) {
        Ordering::Greater => {
          // Entry matches `prev_key` at diverging byte `lcp`, so it stays `< key`.
        }
        Ordering::Equal => {
          let (ord, delta) = cmp_key_with_lcp(entry.suffix, &key[lcp..]);
          let new_lcp = lcp + delta;
          match ord {
            Ordering::Equal => return Some(entry.val),
            Ordering::Less => lcp = new_lcp,
            Ordering::Greater => return lower_bound.then_some(entry.val),
          }
        }
        Ordering::Less => {
          // In a strictly sorted block, diverging before `lcp` implies `entry > key`.
          return lower_bound.then_some(entry.val);
        }
      }
    }

    if lower_bound && group_idx + 1 < self.restarts.len() {
      return self
        .decode_restart_entry(group_idx + 1)
        .ok()
        .map(|(_, _, entry)| entry.val);
    }
    None
  }

  fn scan_group_with_cmp<F>(
    &self,
    cand: RestartCandidate<'a>,
    key: &[u8],
    lower_bound: bool,
    cmp: &mut F,
  ) -> Option<&'a [u8]>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    let group_idx = cand.restart_idx;
    let interval = self.restart_interval as usize;
    let max_step = interval.saturating_sub(1);
    let group_rem = (self.entry_n as usize).saturating_sub(group_idx * interval + 1);
    let step_limit = max_step.min(group_rem);
    if step_limit == 0 {
      if lower_bound && group_idx + 1 < self.restarts.len() {
        return self
          .decode_restart_entry(group_idx + 1)
          .ok()
          .map(|(_, _, entry)| entry.val);
      }
      return None;
    }

    let mut stack = [0_u8; 128];
    let mut heap = Vec::new();
    let mut len = cand.head_suffix.len();
    let mut on_heap = len > stack.len();
    if on_heap {
      heap.extend_from_slice(cand.head_suffix);
    } else {
      stack[..len].copy_from_slice(cand.head_suffix);
    }

    let mut pos = cand.next_offset;
    let group_end = cand.group_end;

    for step in 0..step_limit {
      let must_exhaust_group = step + 1 == step_limit;
      let entry = self
        .decode_group_entry(EntryBounds {
          offset: pos,
          group_end,
          max_shared: Some(len),
          must_exhaust_group,
        })
        .ok()?;
      pos = entry.next_offset;
      let new_len = entry.shared_len.checked_add(entry.suffix.len())?;
      if !on_heap && new_len > stack.len() {
        heap.reserve(new_len);
        heap.extend_from_slice(&stack[..entry.shared_len]);
        heap.extend_from_slice(entry.suffix);
        on_heap = true;
      } else if on_heap {
        heap.truncate(entry.shared_len);
        heap.extend_from_slice(entry.suffix);
      } else {
        stack[entry.shared_len..new_len].copy_from_slice(entry.suffix);
      }
      len = new_len;
      let reconstructed = if on_heap {
        heap.as_slice()
      } else {
        &stack[..len]
      };
      match cmp(reconstructed, key) {
        Ordering::Equal => return Some(entry.val),
        Ordering::Less => {}
        Ordering::Greater => return lower_bound.then_some(entry.val),
      }
    }

    if lower_bound && group_idx + 1 < self.restarts.len() {
      return self
        .decode_restart_entry(group_idx + 1)
        .ok()
        .map(|(_, _, entry)| entry.val);
    }
    None
  }

  fn lookup_by<const BYTE_LCP: bool, F>(
    &self,
    key: &[u8],
    lower_bound: bool,
    cmp: &mut F,
  ) -> Option<&'a [u8]>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    let hit = if BYTE_LCP {
      self.search_restart(key)
    } else {
      self.search_restart_with_cmp(key, cmp)
    }?;
    match hit {
      RestartSearch::Exact { entry, .. } => Some(entry.val),
      RestartSearch::Below(Some(cand)) => {
        if BYTE_LCP {
          self.scan_group_for_key(cand, key, lower_bound)
        } else {
          self.scan_group_with_cmp(cand, key, lower_bound, cmp)
        }
      }
      RestartSearch::Below(None) => lower_bound
        .then(|| {
          self
            .decode_restart_entry(0)
            .ok()
            .map(|(_, _, entry)| entry.val)
        })
        .flatten(),
    }
  }

  /// Looks up `key` without heap allocation, returning a borrowed value slice on exact match.
  ///
  /// Blocks constructed with [`crate::BlockBuilder::push_with_cmp`] must always
  /// be queried with the exact same total-order comparator via [`Self::get_with_cmp`];
  /// mixing comparators produces silently wrong results.
  #[inline]
  pub fn get(&self, key: &[u8]) -> Option<&'a [u8]> {
    let mut byte_cmp = |a: &[u8], b: &[u8]| a.cmp(b);
    self.lookup_by::<true, _>(key, false, &mut byte_cmp)
  }

  /// Looks up `key` under custom total ordering `cmp`, returning a borrowed value slice on exact
  /// match.
  ///
  /// Must use the exact same total-order comparator that built the block.
  #[inline]
  pub fn get_with_cmp<F>(&self, key: &[u8], mut cmp: F) -> Option<&'a [u8]>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    self.lookup_by::<false, _>(key, false, &mut cmp)
  }

  /// Returns the value slice of the first entry whose key is `>= key` without heap allocation.
  ///
  /// Blocks constructed with [`crate::BlockBuilder::push_with_cmp`] must always
  /// be queried with the exact same total-order comparator via [`Self::lower_bound_with_cmp`];
  /// mixing comparators produces silently wrong results.
  #[inline]
  pub fn lower_bound(&self, key: &[u8]) -> Option<&'a [u8]> {
    let mut byte_cmp = |a: &[u8], b: &[u8]| a.cmp(b);
    self.lookup_by::<true, _>(key, true, &mut byte_cmp)
  }

  /// Returns the value slice of the first entry whose key is `>= key` under custom total
  /// ordering `cmp`.
  ///
  /// Must use the exact same total-order comparator that built the block.
  #[inline]
  pub fn lower_bound_with_cmp<F>(&self, key: &[u8], mut cmp: F) -> Option<&'a [u8]>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    self.lookup_by::<false, _>(key, true, &mut cmp)
  }
}
