use alloc::vec::Vec;
use core::mem::size_of;

use anydb_alg_base::common_prefix::common_prefix_len;

use crate::{KeyCmp, error::ArenaErr};

pub(crate) const LEAF_CAP: usize = 128;
pub(crate) const INTERNAL_CAP: usize = 64;
pub(crate) const TOMBSTONE_LEN: u32 = u32::MAX;
pub(crate) const NONE_NODE: u32 = u32::MAX;

#[derive(Clone, Copy)]
pub(crate) struct KeySlice {
  pub(crate) off: u32,
  pub(crate) len: u32,
}

impl KeySlice {
  #[inline]
  pub(crate) fn key(self, arena: &[u8]) -> &[u8] {
    let start = self.off as usize;
    let end = start + self.len as usize;
    &arena[start..end]
  }
}

#[derive(Clone, Copy)]
pub(crate) struct ArenaEntry {
  pub(crate) key_off: u32,
  pub(crate) key_len: u32,
  pub(crate) val_off: u32,
  pub(crate) val_len: u32,
}

impl ArenaEntry {
  #[inline]
  pub(crate) fn as_key_slice(self) -> KeySlice {
    KeySlice {
      off: self.key_off,
      len: self.key_len,
    }
  }

  #[inline]
  pub(crate) fn key<'a>(&self, arena: &'a [u8]) -> &'a [u8] {
    let start = self.key_off as usize;
    let end = start + self.key_len as usize;
    &arena[start..end]
  }

  #[inline]
  pub(crate) fn val<'a>(&self, arena: &'a [u8]) -> Option<&'a [u8]> {
    if self.val_len == TOMBSTONE_LEN {
      return None;
    }
    let start = self.val_off as usize;
    let end = start + self.val_len as usize;
    Some(&arena[start..end])
  }
}

#[derive(Clone)]
pub(crate) struct Leaf {
  pub(crate) prefix_len: u16,
  pub(crate) prev: u32,
  pub(crate) next: u32,
  pub(crate) entries: Vec<ArenaEntry>,
}

impl Leaf {
  #[inline]
  pub(crate) fn heap_bytes(&self) -> usize {
    self.entries.capacity() * size_of::<ArenaEntry>()
  }

  pub(crate) fn refresh_prefix(&mut self, arena: &[u8], cmp: &impl KeyCmp) {
    if !cmp.use_lcp() || self.entries.len() < 2 {
      self.prefix_len = 0;
      return;
    }
    let first = self.entries[0].key(arena);
    let last = self.entries[self.entries.len() - 1].key(arena);
    let max_pfx = u16::MAX as usize;
    let a = &first[..first.len().min(max_pfx)];
    let b = &last[..last.len().min(max_pfx)];
    self.prefix_len = common_prefix_len(a, b) as u16;
  }

  pub(crate) fn search(
    &self,
    arena: &[u8],
    cmp: &impl KeyCmp,
    probe: &[u8],
  ) -> Result<usize, usize> {
    if !cmp.use_lcp() {
      return self
        .entries
        .binary_search_by(|entry| cmp.cmp_keys(entry.key(arena), probe));
    }
    let pfx = self.prefix_len as usize;
    if pfx > 0 && !self.entries.is_empty() {
      let first = self.entries[0].key(arena);
      let matched = common_prefix_len(probe, &first[..pfx]);
      if matched < pfx {
        return if probe.get(matched) < first.get(matched) {
          Err(0)
        } else {
          Err(self.entries.len())
        };
      }
    }
    let probe_tail = &probe[pfx..];
    self
      .entries
      .binary_search_by(|entry| entry.key(arena)[pfx..].cmp(probe_tail))
  }
}

#[derive(Clone)]
pub(crate) struct InternalNode {
  pub(crate) seps: Vec<KeySlice>,
  pub(crate) children: Vec<u32>,
}

impl InternalNode {
  #[inline]
  pub(crate) fn heap_bytes(&self) -> usize {
    self.seps.capacity() * size_of::<KeySlice>() + self.children.capacity() * size_of::<u32>()
  }
}

/// Validates that a single key or value slice length fits below `TOMBSTONE_LEN` (`u32::MAX`).
#[inline]
pub(crate) fn check_slice_len(len: usize) -> Result<u32, ArenaErr> {
  let len_u32 = u32::try_from(len).map_err(|_| ArenaErr::SliceTooLarge)?;
  if len_u32 == TOMBSTONE_LEN {
    return Err(ArenaErr::SliceTooLarge);
  }
  Ok(len_u32)
}
