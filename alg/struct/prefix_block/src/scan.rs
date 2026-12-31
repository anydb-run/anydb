//! Lifetime-free sequential scan cursor advancing across prefix-compressed entries in `O(1)`.

use alloc::vec::Vec;

use crate::{
  error::Error,
  view::{Block, BlockRef, EntryBounds},
};

/// Borrowed `(key, val)` pair yielded by sequential [`Block::next_from`] / [`BlockRef::next_from`].
pub type ScanEntry<'a> = (&'a [u8], &'a [u8]);

/// Separable sequential scan state for [`Block::next_from`] and [`BlockRef::next_from`].
///
/// Holds no lifetime reference into the block, allowing callers to pair a decoded block
/// and its cursor state inside one struct while advancing sequentially without re-seeking.
/// Always call [`Block::start_scan`] or [`BlockRef::start_scan`] before calling `next_from`,
/// and re-initialize with `start_scan` if `next_from` returns an `Err`.
#[derive(Debug, Clone, Default)]
pub struct ScanState {
  initialized: bool,
  entry_idx: usize,
  entry_cnt: usize,
  next_off: usize,
  data_len: usize,
  restart_interval: u16,
  group_idx: usize,
  group_rem: usize,
  group_end: usize,
  key_buf: Vec<u8>,
}

#[inline]
fn init_scan(block: BlockRef<'_>, state: &mut ScanState) {
  state.entry_idx = 0;
  state.next_off = 0;
  state.group_idx = 0;
  state.group_rem = 0;
  state.key_buf.clear();
  if block.is_empty() {
    state.initialized = true;
    state.entry_cnt = 0;
    state.data_len = 0;
    state.restart_interval = block.restart_interval();
    state.group_end = 0;
    return;
  }
  let Some(group_end) = (block.restarts.get(0) == Some(0))
    .then(|| block.group_end(0))
    .flatten()
  else {
    invalidate_scan(state);
    return;
  };
  state.initialized = true;
  state.entry_cnt = block.len();
  state.data_len = block.data.len();
  state.restart_interval = block.restart_interval();
  state.group_end = group_end;
}

#[inline]
fn invalidate_scan(state: &mut ScanState) {
  state.initialized = false;
  state.entry_idx = 0;
  state.entry_cnt = 0;
  state.next_off = 0;
  state.data_len = 0;
  state.restart_interval = 0;
  state.group_idx = 0;
  state.group_rem = 0;
  state.group_end = 0;
  state.key_buf.clear();
}

#[inline]
fn fail_scan<'s>(state: &mut ScanState, err: Error) -> Result<Option<ScanEntry<'s>>, Error> {
  invalidate_scan(state);
  Err(err)
}

#[inline]
fn scan_next<'a, 's>(
  block: BlockRef<'a>,
  state: &'s mut ScanState,
) -> Result<Option<ScanEntry<'s>>, Error>
where
  'a: 's,
{
  if !state.initialized {
    return Err(Error::InvalidLayout);
  }
  if state.entry_cnt != block.len()
    || state.data_len != block.data.len()
    || state.restart_interval != block.restart_interval()
  {
    return fail_scan(state, Error::InvalidLayout);
  }
  if state.entry_idx >= state.entry_cnt {
    return Ok(None);
  }

  let interval = state.restart_interval as usize;
  let is_restart = state.group_rem == 0;
  let (group_idx, group_end, group_rem) = if state.entry_idx == 0 {
    (0, state.group_end, interval.min(state.entry_cnt) - 1)
  } else if is_restart {
    if state.next_off != state.group_end {
      return fail_scan(state, Error::CorruptEntry);
    }
    let next_group_idx = state.group_idx + 1;
    let Some(next_end) = block.group_end(next_group_idx) else {
      return fail_scan(state, Error::InvalidLayout);
    };
    let rem_in_group = (state.entry_cnt - state.entry_idx).min(interval) - 1;
    (next_group_idx, next_end, rem_in_group)
  } else {
    (state.group_idx, state.group_end, state.group_rem - 1)
  };

  let bounds = EntryBounds {
    offset: state.next_off,
    group_end,
    max_shared: (!is_restart).then_some(state.key_buf.len()),
    must_exhaust_group: group_rem == 0,
  };
  let entry = match block.decode_group_entry(bounds) {
    Ok(entry) => entry,
    Err(err) => return fail_scan(state, err),
  };

  state.key_buf.truncate(entry.shared_len);
  state.key_buf.extend_from_slice(entry.suffix);
  state.next_off = entry.next_offset;
  state.entry_idx += 1;
  state.group_idx = group_idx;
  state.group_rem = group_rem;
  state.group_end = group_end;
  Ok(Some((state.key_buf.as_slice(), entry.val)))
}

impl Block {
  /// Initializes `state` at entry `0` for `O(1)` sequential scanning via [`Self::next_from`].
  #[inline]
  pub fn start_scan(&self, state: &mut ScanState) {
    init_scan(self.as_ref(), state);
  }

  /// Advances `state` by one entry in amortized `O(1)` without re-seeking restart points.
  #[inline]
  pub fn next_from<'a>(&'a self, state: &'a mut ScanState) -> Result<Option<ScanEntry<'a>>, Error> {
    scan_next(self.as_ref(), state)
  }
}

impl<'a> BlockRef<'a> {
  /// Initializes `state` at entry `0` for `O(1)` sequential scanning via [`Self::next_from`].
  #[inline]
  pub fn start_scan(&self, state: &mut ScanState) {
    init_scan(*self, state);
  }

  /// Advances `state` by one entry in amortized `O(1)` without re-seeking restart points.
  #[inline]
  pub fn next_from<'s>(&'s self, state: &'s mut ScanState) -> Result<Option<ScanEntry<'s>>, Error> {
    scan_next(*self, state)
  }
}
