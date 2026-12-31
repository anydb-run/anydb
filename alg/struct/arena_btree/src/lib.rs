//! Contiguous byte-arena ordered key-value B+tree with LCP-accelerated leaf search,
//! O(1) memory/dead-byte accounting, arena compaction, and zero-copy bidirectional range iterators.

#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

mod error;
mod node;

use alloc::{vec, vec::Vec};
use core::{cmp::Ordering, fmt, iter::FusedIterator, mem::size_of};

pub use error::ArenaErr;
use node::{
  ArenaEntry, INTERNAL_CAP, InternalNode, KeySlice, LEAF_CAP, Leaf, NONE_NODE, TOMBSTONE_LEN,
  check_slice_len,
};

const MAX_STACK_DEPTH: usize = 16;

/// Total key ordering strategy used by [`ArenaBTree`].
///
/// Implementations must define a strict total order over byte slices (`cmp_keys`) that remains
/// consistent across all tree operations.
pub trait KeyCmp {
  /// Returns `true` only when [`Self::cmp_keys`] matches raw lexicographical `[u8]::cmp`.
  ///
  /// Returning `true` enables per-leaf longest-common-prefix (LCP) compression and byte-prefix
  /// search shortcuts. Custom orderings that differ from `[u8]::cmp` must return `false`.
  #[inline]
  fn use_lcp(&self) -> bool {
    false
  }

  /// Compares two keys according to this comparator's total order.
  fn cmp_keys(&self, a: &[u8], b: &[u8]) -> Ordering;
}

/// Default raw lexicographical byte comparator (`[u8]::cmp`) with leaf LCP compression enabled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ByteCmp;

impl KeyCmp for ByteCmp {
  #[inline]
  fn use_lcp(&self) -> bool {
    true
  }

  #[inline]
  fn cmp_keys(&self, a: &[u8], b: &[u8]) -> Ordering {
    a.cmp(b)
  }
}

/// Ordered in-memory KV B+tree backed by one contiguous `u32`-addressed byte arena.
///
/// Key and value bytes reside sequentially in one contiguous `Vec<u8>` arena while 16-byte
/// leaf entries are organized into a multi-level B+tree (fanout-64 internal nodes, 128-entry
/// doubly-linked leaves). When [`KeyCmp::use_lcp`] is enabled, each leaf caches its longest
/// common prefix length (capped at `u16::MAX`) to skip leading byte comparisons during binary
/// search. Dead bytes from overwrites or tombstones are tracked in `O(1)` and reclaimed via
/// [`ArenaBTree::compact`].
pub struct ArenaBTree<C = ByteCmp> {
  cmp: C,
  arena: Vec<u8>,
  leaves: Vec<Leaf>,
  internals: Vec<InternalNode>,
  root: u32,
  height: u32,
  head_leaf: u32,
  tail_leaf: u32,
  len: usize,
  dead_bytes: usize,
  node_heap_bytes: usize,
  max_arena_bytes: u32,
}

impl Default for ArenaBTree<ByteCmp> {
  fn default() -> Self {
    Self::new()
  }
}

impl<C: Clone> Clone for ArenaBTree<C> {
  fn clone(&self) -> Self {
    let leaves = self.leaves.clone();
    let internals = self.internals.clone();
    let node_heap_bytes = leaves.iter().map(Leaf::heap_bytes).sum::<usize>()
      + internals
        .iter()
        .map(InternalNode::heap_bytes)
        .sum::<usize>();
    Self {
      cmp: self.cmp.clone(),
      arena: self.arena.clone(),
      leaves,
      internals,
      root: self.root,
      height: self.height,
      head_leaf: self.head_leaf,
      tail_leaf: self.tail_leaf,
      len: self.len,
      dead_bytes: self.dead_bytes,
      node_heap_bytes,
      max_arena_bytes: self.max_arena_bytes,
    }
  }
}

impl<C> fmt::Debug for ArenaBTree<C> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ArenaBTree")
      .field("len", &self.len)
      .field("arena_bytes", &self.arena.len())
      .field("dead_bytes", &self.dead_bytes)
      .field("leaf_count", &self.leaves.len())
      .field("height", &self.height)
      .finish()
  }
}

impl ArenaBTree<ByteCmp> {
  /// Creates an empty arena-backed B+tree table using raw byte ordering.
  pub fn new() -> Self {
    Self::with_cmp(ByteCmp)
  }

  /// Creates an empty arena-backed B+tree table preallocating `arena_bytes` in the byte arena.
  pub fn with_capacity(arena_bytes: usize) -> Self {
    Self::with_cmp_and_capacity(ByteCmp, arena_bytes)
  }

  /// Creates an empty table with preallocated `arena_bytes` and an explicit `max_arena_bytes` cap.
  pub fn with_max_arena_bytes(arena_bytes: usize, max_arena_bytes: u32) -> Self {
    Self::with_cmp_max_arena_bytes(ByteCmp, arena_bytes, max_arena_bytes)
  }

  /// Validates that a single key or value byte length fits within the arena entry limit (`< u32::MAX`).
  #[inline]
  pub fn validate_slice_len(len: usize) -> Result<(), ArenaErr> {
    check_slice_len(len)?;
    Ok(())
  }
}

impl<C: KeyCmp> ArenaBTree<C> {
  /// Creates an empty arena-backed B+tree table with a custom key comparator `cmp`.
  pub fn with_cmp(cmp: C) -> Self {
    Self::with_cmp_max_arena_bytes(cmp, 0, u32::MAX)
  }

  /// Creates an empty table with custom comparator `cmp` and preallocated `arena_bytes`.
  pub fn with_cmp_and_capacity(cmp: C, arena_bytes: usize) -> Self {
    Self::with_cmp_max_arena_bytes(cmp, arena_bytes, u32::MAX)
  }

  /// Creates an empty table with custom comparator `cmp`, preallocated `arena_bytes`, and `max_arena_bytes` cap.
  pub fn with_cmp_max_arena_bytes(cmp: C, arena_bytes: usize, max_arena_bytes: u32) -> Self {
    Self {
      cmp,
      arena: Vec::with_capacity(arena_bytes),
      leaves: Vec::new(),
      internals: Vec::new(),
      root: 0,
      height: 0,
      head_leaf: NONE_NODE,
      tail_leaf: NONE_NODE,
      len: 0,
      dead_bytes: 0,
      node_heap_bytes: 0,
      max_arena_bytes,
    }
  }

  /// Returns a shared reference to the key comparator.
  #[inline]
  pub fn cmp(&self) -> &C {
    &self.cmp
  }

  /// Returns the number of distinct keys stored in the table (including tombstones).
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` when zero distinct keys are present.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Returns the current height of the B+tree (`0` when empty).
  #[inline]
  pub fn height(&self) -> u32 {
    self.height
  }

  /// Returns unreachable arena bytes left behind by value overwrites and tombstones in `O(1)`.
  #[inline]
  pub fn dead_bytes(&self) -> usize {
    self.dead_bytes
  }

  /// Returns exact allocated heap bytes across the contiguous arena and B+tree node arrays in `O(1)`.
  #[inline]
  pub fn memory_bytes(&self) -> usize {
    self.arena.capacity()
      + self.leaves.capacity() * size_of::<Leaf>()
      + self.internals.capacity() * size_of::<InternalNode>()
      + self.node_heap_bytes
  }

  /// Point lookup borrowing the value slice directly from the arena without allocation.
  ///
  /// Returns `None` if `key` is absent, `Some(None)` if `key` holds a tombstone, or
  /// `Some(Some(val))` for a live value.
  pub fn get(&self, key: &[u8]) -> Option<Option<&[u8]>> {
    if self.height == 0 {
      return None;
    }
    let leaf_idx = self.locate_leaf(key);
    let leaf = &self.leaves[leaf_idx];
    let slot_idx = leaf.search(&self.arena, &self.cmp, key).ok()?;
    Some(leaf.entries[slot_idx].val(&self.arena))
  }

  /// Inserts or overwrites `key` with `Some(val)` or a tombstone (`None`).
  ///
  /// When overwriting an existing live value with a slice no longer than the current slot,
  /// the bytes are written in place without growing the arena and any unused tail is recorded in
  /// [`ArenaBTree::dead_bytes`].
  pub fn try_insert(&mut self, key: &[u8], val: Option<&[u8]>) -> Result<(), ArenaErr> {
    if self.height == 0 {
      let entry = self.alloc_entry(key, val)?;
      let leaf = Leaf {
        prefix_len: 0,
        prev: NONE_NODE,
        next: NONE_NODE,
        entries: vec![entry],
      };
      self.node_heap_bytes += leaf.heap_bytes();
      self.leaves.push(leaf);
      self.root = 0;
      self.height = 1;
      self.head_leaf = 0;
      self.tail_leaf = 0;
      self.len = 1;
      return Ok(());
    }

    let leaf_idx = self.locate_leaf(key);

    match self.leaves[leaf_idx].search(&self.arena, &self.cmp, key) {
      Ok(slot_idx) => {
        let cur = self.leaves[leaf_idx].entries[slot_idx];
        let (val_off, val_len, added_dead) = self.update_val_slot(cur, val)?;
        let slot = &mut self.leaves[leaf_idx].entries[slot_idx];
        slot.val_off = val_off;
        slot.val_len = val_len;
        self.dead_bytes += added_dead;
      }
      Err(ins_idx) => {
        let entry = self.alloc_entry(key, val)?;
        let old_cap = self.leaves[leaf_idx].heap_bytes();
        self.leaves[leaf_idx].entries.insert(ins_idx, entry);
        let new_len = self.leaves[leaf_idx].entries.len();

        if new_len > LEAF_CAP {
          let right_entries = self.leaves[leaf_idx].entries.split_off(LEAF_CAP / 2);
          self.leaves[leaf_idx].refresh_prefix(&self.arena, &self.cmp);
          let new_cap = self.leaves[leaf_idx].heap_bytes();
          self.node_heap_bytes = self.node_heap_bytes - old_cap + new_cap;

          let old_next = self.leaves[leaf_idx].next;
          let right_idx = self.leaves.len() as u32;
          let mut right = Leaf {
            prefix_len: 0,
            prev: leaf_idx as u32,
            next: old_next,
            entries: right_entries,
          };
          right.refresh_prefix(&self.arena, &self.cmp);
          let sep = right.entries[0].as_key_slice();
          self.node_heap_bytes += right.heap_bytes();
          self.leaves.push(right);

          self.leaves[leaf_idx].next = right_idx;
          if old_next != NONE_NODE {
            self.leaves[old_next as usize].prev = right_idx;
          } else {
            self.tail_leaf = right_idx;
          }

          self.len += 1;
          self.propagate_leaf_split(key, right_idx, sep);
        } else {
          let new_cap = self.leaves[leaf_idx].heap_bytes();
          self.node_heap_bytes = self.node_heap_bytes - old_cap + new_cap;
          if ins_idx == 0 || ins_idx + 1 == new_len {
            self.leaves[leaf_idx].refresh_prefix(&self.arena, &self.cmp);
          }
          self.len += 1;
        }
      }
    }
    Ok(())
  }

  /// Rebuilds the contiguous byte arena and B+tree index to reclaim all [`ArenaBTree::dead_bytes`].
  pub fn compact(&mut self) {
    if self.dead_bytes == 0 {
      return;
    }
    let live_bytes = self.arena.len().saturating_sub(self.dead_bytes);
    let mut new_arena = Vec::with_capacity(live_bytes);
    let mut new_leaves: Vec<Leaf> = Vec::with_capacity(self.leaves.len());

    let mut cur = self.head_leaf;
    while cur != NONE_NODE {
      let old_leaf = &self.leaves[cur as usize];
      let mut new_entries = Vec::with_capacity(old_leaf.entries.len());
      for entry in &old_leaf.entries {
        let k = entry.key(&self.arena);
        let key_off = new_arena.len() as u32;
        new_arena.extend_from_slice(k);
        let (val_off, val_len) = match entry.val(&self.arena) {
          Some(v) => {
            let vo = new_arena.len() as u32;
            new_arena.extend_from_slice(v);
            (vo, entry.val_len)
          }
          None => (0, TOMBSTONE_LEN),
        };
        new_entries.push(ArenaEntry {
          key_off,
          key_len: entry.key_len,
          val_off,
          val_len,
        });
      }
      let idx = new_leaves.len() as u32;
      let mut leaf = Leaf {
        prefix_len: 0,
        prev: if idx == 0 { NONE_NODE } else { idx - 1 },
        next: NONE_NODE,
        entries: new_entries,
      };
      leaf.refresh_prefix(&new_arena, &self.cmp);
      if idx > 0 {
        new_leaves[(idx - 1) as usize].next = idx;
      }
      new_leaves.push(leaf);
      cur = old_leaf.next;
    }

    self.arena = new_arena;
    self.dead_bytes = 0;

    if new_leaves.is_empty() {
      self.leaves = new_leaves;
      self.internals.clear();
      self.root = 0;
      self.height = 0;
      self.head_leaf = NONE_NODE;
      self.tail_leaf = NONE_NODE;
      self.node_heap_bytes = 0;
      return;
    }

    self.head_leaf = 0;
    self.tail_leaf = (new_leaves.len() - 1) as u32;
    if new_leaves.len() == 1 {
      self.node_heap_bytes = new_leaves[0].heap_bytes();
      self.leaves = new_leaves;
      self.internals.clear();
      self.root = 0;
      self.height = 1;
      return;
    }

    let mut level: Vec<(u32, KeySlice)> = new_leaves
      .iter()
      .enumerate()
      .map(|(i, leaf)| (i as u32, leaf.entries[0].as_key_slice()))
      .collect();
    let max_children = INTERNAL_CAP + 1;
    let mut new_internals = Vec::with_capacity(level.len().div_ceil(INTERNAL_CAP));
    let mut height = 1u32;

    while level.len() > 1 {
      height += 1;
      let mut next_level = Vec::with_capacity(level.len().div_ceil(max_children));
      let mut start = 0usize;
      while start < level.len() {
        let rem = level.len() - start;
        let take = if rem <= max_children {
          rem
        } else if rem == max_children + 1 {
          max_children - 1
        } else {
          max_children
        };
        let chunk = &level[start..start + take];
        let mut children = Vec::with_capacity(take);
        let mut seps = Vec::with_capacity(take - 1);
        children.push(chunk[0].0);
        for &(cid, sep_key) in &chunk[1..] {
          seps.push(sep_key);
          children.push(cid);
        }
        let node_id = new_internals.len() as u32;
        let first_key = chunk[0].1;
        new_internals.push(InternalNode { seps, children });
        next_level.push((node_id, first_key));
        start += take;
      }
      level = next_level;
    }

    self.node_heap_bytes = new_leaves.iter().map(Leaf::heap_bytes).sum::<usize>()
      + new_internals
        .iter()
        .map(InternalNode::heap_bytes)
        .sum::<usize>();
    self.leaves = new_leaves;
    self.internals = new_internals;
    self.root = level[0].0;
    self.height = height;
  }

  /// Forward ordered zero-copy iterator across all stored entries.
  pub fn iter(&self) -> ArenaRangeIter<'_, C> {
    let pos = (self.height > 0).then_some((self.head_leaf as usize, 0));
    ArenaRangeIter {
      table: self,
      pos,
      start: &[],
      end: &[],
      reverse: false,
    }
  }

  /// Zero-copy bidirectional range iterator over `[start, end)` (empty `end` means unbounded).
  pub fn range_iter<'a>(
    &'a self,
    start: &'a [u8],
    end: &'a [u8],
    reverse: bool,
  ) -> ArenaRangeIter<'a, C> {
    if self.height == 0 || (!end.is_empty() && self.cmp.cmp_keys(start, end) != Ordering::Less) {
      return ArenaRangeIter {
        table: self,
        pos: None,
        start,
        end,
        reverse,
      };
    }

    if reverse {
      let pos = if end.is_empty() {
        let last_leaf = self.tail_leaf as usize;
        let last_slot = self.leaves[last_leaf].entries.len() - 1;
        Some((last_leaf, last_slot))
      } else {
        match self.find_ge(end) {
          Some(ge) => self.step_prev(ge.0, ge.1),
          None => {
            let last_leaf = self.tail_leaf as usize;
            let last_slot = self.leaves[last_leaf].entries.len() - 1;
            Some((last_leaf, last_slot))
          }
        }
      };
      let valid_pos = pos.filter(|&(li, si)| self.cmp_slot(li, si, start) != Ordering::Less);
      ArenaRangeIter {
        table: self,
        pos: valid_pos,
        start,
        end,
        reverse: true,
      }
    } else {
      let pos = self
        .find_ge(start)
        .filter(|&(li, si)| end.is_empty() || self.cmp_slot(li, si, end) == Ordering::Less);
      ArenaRangeIter {
        table: self,
        pos,
        start,
        end,
        reverse: false,
      }
    }
  }

  #[inline]
  fn cmp_slot(&self, leaf_idx: usize, slot_idx: usize, probe: &[u8]) -> Ordering {
    let key = self.leaves[leaf_idx].entries[slot_idx].key(&self.arena);
    self.cmp.cmp_keys(key, probe)
  }

  #[inline]
  fn locate_leaf(&self, key: &[u8]) -> usize {
    let mut node = self.root;
    let mut level = self.height;
    while level > 1 {
      let internal = &self.internals[node as usize];
      let child_idx = internal
        .seps
        .partition_point(|sep| self.cmp.cmp_keys(sep.key(&self.arena), key) != Ordering::Greater);
      node = internal.children[child_idx];
      level -= 1;
    }
    node as usize
  }

  fn locate_leaf_with_path(
    &self,
    key: &[u8],
    stack: &mut [(usize, usize); MAX_STACK_DEPTH],
    stack_len: &mut usize,
    spill: &mut Vec<(usize, usize)>,
  ) -> usize {
    let mut node = self.root;
    let mut level = self.height;
    while level > 1 {
      let internal_idx = node as usize;
      let internal = &self.internals[internal_idx];
      let child_idx = internal
        .seps
        .partition_point(|sep| self.cmp.cmp_keys(sep.key(&self.arena), key) != Ordering::Greater);
      if *stack_len < MAX_STACK_DEPTH {
        stack[*stack_len] = (internal_idx, child_idx);
        *stack_len += 1;
      } else {
        spill.push((internal_idx, child_idx));
      }
      node = internal.children[child_idx];
      level -= 1;
    }
    node as usize
  }

  #[cold]
  fn propagate_leaf_split(&mut self, key: &[u8], right_idx: u32, sep: KeySlice) {
    if self.height == 1 {
      let new_root = InternalNode {
        seps: vec![sep],
        children: vec![self.root, right_idx],
      };
      let new_root_idx = self.internals.len() as u32;
      self.node_heap_bytes += new_root.heap_bytes();
      self.internals.push(new_root);
      self.root = new_root_idx;
      self.height = 2;
      return;
    }

    let mut stack = [(0usize, 0usize); MAX_STACK_DEPTH];
    let mut stack_len = 0usize;
    let mut spill = Vec::new();
    let _ = self.locate_leaf_with_path(key, &mut stack, &mut stack_len, &mut spill);
    self.propagate_split(right_idx, sep, &stack[..stack_len], &spill);
  }

  fn propagate_split(
    &mut self,
    mut right_child: u32,
    mut sep: KeySlice,
    stack: &[(usize, usize)],
    spill: &[(usize, usize)],
  ) {
    let levels = spill.iter().rev().chain(stack.iter().rev()).copied();
    for (parent_idx, child_pos) in levels {
      let old_cap = self.internals[parent_idx].heap_bytes();
      self.internals[parent_idx].seps.insert(child_pos, sep);
      self.internals[parent_idx]
        .children
        .insert(child_pos + 1, right_child);

      if self.internals[parent_idx].seps.len() <= INTERNAL_CAP {
        let new_cap = self.internals[parent_idx].heap_bytes();
        self.node_heap_bytes = self.node_heap_bytes - old_cap + new_cap;
        return;
      }

      let mid = INTERNAL_CAP / 2;
      let right_children = self.internals[parent_idx].children.split_off(mid + 1);
      let mut right_seps = self.internals[parent_idx].seps.split_off(mid);
      let promoted = right_seps.remove(0);

      let new_cap = self.internals[parent_idx].heap_bytes();
      self.node_heap_bytes = self.node_heap_bytes - old_cap + new_cap;

      let new_internal = InternalNode {
        seps: right_seps,
        children: right_children,
      };
      let new_idx = self.internals.len() as u32;
      self.node_heap_bytes += new_internal.heap_bytes();
      self.internals.push(new_internal);

      sep = promoted;
      right_child = new_idx;
    }

    let new_root = InternalNode {
      seps: vec![sep],
      children: vec![self.root, right_child],
    };
    let new_root_idx = self.internals.len() as u32;
    self.node_heap_bytes += new_root.heap_bytes();
    self.internals.push(new_root);
    self.root = new_root_idx;
    self.height += 1;
  }

  fn find_ge(&self, key: &[u8]) -> Option<(usize, usize)> {
    if self.height == 0 {
      return None;
    }
    let leaf_idx = self.locate_leaf(key);
    let slot_idx = match self.leaves[leaf_idx].search(&self.arena, &self.cmp, key) {
      Ok(idx) | Err(idx) => idx,
    };
    if slot_idx < self.leaves[leaf_idx].entries.len() {
      Some((leaf_idx, slot_idx))
    } else {
      let next = self.leaves[leaf_idx].next;
      if next != NONE_NODE {
        Some((next as usize, 0))
      } else {
        None
      }
    }
  }

  fn step_next(&self, leaf_idx: usize, slot_idx: usize) -> Option<(usize, usize)> {
    if slot_idx + 1 < self.leaves[leaf_idx].entries.len() {
      Some((leaf_idx, slot_idx + 1))
    } else {
      let next = self.leaves[leaf_idx].next;
      if next != NONE_NODE {
        Some((next as usize, 0))
      } else {
        None
      }
    }
  }

  fn step_prev(&self, leaf_idx: usize, slot_idx: usize) -> Option<(usize, usize)> {
    if slot_idx > 0 {
      Some((leaf_idx, slot_idx - 1))
    } else {
      let prev = self.leaves[leaf_idx].prev;
      if prev != NONE_NODE {
        let prev_idx = prev as usize;
        Some((prev_idx, self.leaves[prev_idx].entries.len() - 1))
      } else {
        None
      }
    }
  }

  fn ensure_arena_room(&self, extra: usize) -> Result<u32, ArenaErr> {
    let cur = self.arena.len();
    let off = u32::try_from(cur).map_err(|_| ArenaErr::OffsetOverflow)?;
    let end = cur.checked_add(extra).ok_or(ArenaErr::OffsetOverflow)?;
    if end > self.max_arena_bytes as usize {
      return Err(ArenaErr::OffsetOverflow);
    }
    Ok(off)
  }

  fn alloc_entry(&mut self, key: &[u8], val: Option<&[u8]>) -> Result<ArenaEntry, ArenaErr> {
    let key_len = check_slice_len(key.len())?;
    let (val_slice_len, val_len_checked) = match val {
      Some(v) => (v.len(), Some(check_slice_len(v.len())?)),
      None => (0, None),
    };
    let extra = key
      .len()
      .checked_add(val_slice_len)
      .ok_or(ArenaErr::OffsetOverflow)?;
    let mut off = self.ensure_arena_room(extra)?;

    let key_off = off;
    self.arena.extend_from_slice(key);
    off += key_len;

    let (val_off, val_len) = match (val, val_len_checked) {
      (Some(v), Some(vlen)) => {
        self.arena.extend_from_slice(v);
        (off, vlen)
      }
      _ => (0, TOMBSTONE_LEN),
    };
    Ok(ArenaEntry {
      key_off,
      key_len,
      val_off,
      val_len,
    })
  }

  fn update_val_slot(
    &mut self,
    cur: ArenaEntry,
    val: Option<&[u8]>,
  ) -> Result<(u32, u32, usize), ArenaErr> {
    match val {
      None => {
        let added_dead = if cur.val_len == TOMBSTONE_LEN {
          0
        } else {
          cur.val_len as usize
        };
        Ok((0, TOMBSTONE_LEN, added_dead))
      }
      Some(v) => {
        let vlen = check_slice_len(v.len())?;
        if cur.val_len != TOMBSTONE_LEN && v.len() <= cur.val_len as usize {
          let start = cur.val_off as usize;
          self.arena[start..start + v.len()].copy_from_slice(v);
          let added_dead = (cur.val_len - vlen) as usize;
          Ok((cur.val_off, vlen, added_dead))
        } else {
          let val_off = self.ensure_arena_room(v.len())?;
          self.arena.extend_from_slice(v);
          let added_dead = if cur.val_len == TOMBSTONE_LEN {
            0
          } else {
            cur.val_len as usize
          };
          Ok((val_off, vlen, added_dead))
        }
      }
    }
  }
}

/// Zero-copy bidirectional cursor over an [`ArenaBTree`].
pub struct ArenaRangeIter<'a, C = ByteCmp> {
  table: &'a ArenaBTree<C>,
  pos: Option<(usize, usize)>,
  start: &'a [u8],
  end: &'a [u8],
  reverse: bool,
}

impl<C> fmt::Debug for ArenaRangeIter<'_, C> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ArenaRangeIter")
      .field("pos", &self.pos)
      .field("reverse", &self.reverse)
      .finish()
  }
}

impl<'a, C: KeyCmp> Iterator for ArenaRangeIter<'a, C> {
  type Item = (&'a [u8], Option<&'a [u8]>);

  fn next(&mut self) -> Option<Self::Item> {
    let (li, si) = self.pos?;
    let entry = self.table.leaves[li].entries[si];
    let k = entry.key(&self.table.arena);
    let v = entry.val(&self.table.arena);

    if self.reverse {
      self.pos = self
        .table
        .step_prev(li, si)
        .filter(|&(nli, nsi)| self.table.cmp_slot(nli, nsi, self.start) != Ordering::Less);
    } else {
      self.pos = self.table.step_next(li, si).filter(|&(nli, nsi)| {
        self.end.is_empty() || self.table.cmp_slot(nli, nsi, self.end) == Ordering::Less
      });
    }

    Some((k, v))
  }
}

impl<C: KeyCmp> FusedIterator for ArenaRangeIter<'_, C> {}
