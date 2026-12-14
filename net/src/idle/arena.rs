//! Shared Tier 2A cold-overlay arena.
//!
//! Cold overlays are packed back to back into a few multi-mebibyte
//! [`PageArena`] mappings, so a million parked connections stay far below
//! `vm.max_map_count`. Blocks are grouped by generation (a coarse time epoch)
//! so overlays written far apart do not pin each other's pages. A block that
//! loses its last overlay returns its physical pages to the kernel and rejoins
//! the reusable open list; a sparse block is compacted by moving its few live
//! overlays into a fresh block, which lets the old pages be discarded too.

use core::mem::take;

use anydb_engine_spi::DehydratedOverlay;
use hio::{
  buf::{PageArena, page_byte},
  idle::IdleKey,
};

use crate::error::Result;

/// Size of one shared Tier 2A arena block.
pub(super) const DEEP_BLOCK_BYTE: usize = 4 * 1024 * 1024;

/// Free room below which an open block is retired from the open list.
///
/// A block with a few leftover bytes only forces `find_open` to inspect and
/// discard it on every later store, so it is closed as soon as the remaining
/// slack falls below four cache lines. The threshold is a trade-off: a smaller
/// value keeps near-full blocks that every later store has to skip, while a
/// larger value wastes a page-sized tail on each block. Four cache lines keeps
/// the skipped set small without stranding meaningful room.
const MIN_OPEN_SLACK_BYTE: usize = 256;

/// A block is compacted only once it holds more than this many used bytes.
///
/// Compacting a small block costs more than the pages it frees, so the pass
/// only inspects blocks that already span a meaningful mapping.
const COMPACT_USED_FLOOR_BYTE: usize = 2 * 1024 * 1024;

/// Numerator of the live-to-used ratio below which a block is sparse.
const COMPACT_LIVE_NUM: usize = 1;
/// Denominator of the live-to-used ratio below which a block is sparse.
const COMPACT_LIVE_DEN: usize = 4;

/// Milliseconds one arena generation spans.
///
/// Overlays written in different epochs land in different blocks, so a
/// long-lived connection cannot pin the pages of a fresh burst.
const GEN_EPOCH_MS: u64 = 60_000;

/// Tier 2A cold overlay handle inside a shared arena block.
pub(super) struct DeepOverlay {
  /// Index of the shared arena block holding the payload.
  pub(super) block_idx: usize,
  /// Position inside the block's live-entry list.
  pub(super) pos: usize,
  /// Byte offset inside the block.
  offset: usize,
  /// Valid byte count at `offset`.
  len: usize,
}

impl DeepOverlay {
  /// Resident bytes attributed to this overlay for the retention report.
  #[inline]
  pub(super) fn overlay_byte(&self) -> usize {
    if self.len == 0 {
      return 0;
    }
    self.len.next_multiple_of(page_byte())
  }
}

/// One live overlay packed inside a block.
struct BlockEntry {
  /// Connection owning the payload.
  key: IdleKey,
  /// Byte offset inside the block.
  offset: usize,
  /// Valid byte count at `offset`.
  len: usize,
}

/// One shared anonymous mapping holding packed cold overlays.
struct ArenaBlock {
  /// Mapping all overlays of this block are packed into.
  arena: PageArena,
  /// Bytes allocated from the front of the mapping (high-water mark).
  used: usize,
  /// Bytes still owned by live overlays.
  live_byte: usize,
  /// Live overlays in this block.
  entry_li: Vec<BlockEntry>,
  /// Generation this block was last allocated for.
  epoch: u64,
  /// Whether this block is linked in [`DeepArena::open_li`].
  in_open: bool,
}

impl ArenaBlock {
  /// Whether the block owns too little live data for the space it touched.
  fn is_sparse(&self) -> bool {
    !self.entry_li.is_empty()
      && self.arena.len() == DEEP_BLOCK_BYTE
      && self.used > COMPACT_USED_FLOOR_BYTE
      && self.live_byte.saturating_mul(COMPACT_LIVE_DEN)
        < self.used.saturating_mul(COMPACT_LIVE_NUM)
  }

  /// Number of live overlays.
  #[inline]
  fn live_cnt(&self) -> usize {
    self.entry_li.len()
  }
}

/// Shared compact arena used by every Tier 2A overlay of one core.
pub(super) struct DeepArena {
  /// Shared blocks in allocation order.
  block_li: Vec<ArenaBlock>,
  /// Indices of blocks that still have free room.
  open_li: Vec<usize>,
  /// Current generation, advanced by the reclaim pass.
  epoch: u64,
  /// Reusable copy buffer for compaction.
  scratch: Vec<u8>,
}

impl DeepArena {
  /// Creates an arena with no mapping yet.
  pub(super) const fn new() -> Self {
    Self {
      block_li: Vec::new(),
      open_li: Vec::new(),
      epoch: 0,
      scratch: Vec::new(),
    }
  }

  /// Whether a sparse block still waits for a compaction pass.
  pub(super) fn has_garbage(&self) -> bool {
    self.block_li.iter().any(ArenaBlock::is_sparse)
  }

  /// Releases every mapping after the last parked connection was closed.
  ///
  /// The shutdown drain closes the whole parked set in one batch, so no handle
  /// survives that could still address a packed payload.
  pub(super) fn clear(&mut self) {
    for block in &mut self.block_li {
      let used = block.used;
      let _ = block.arena.discard_range(0, used);
    }
    self.block_li = Vec::new();
    self.open_li = Vec::new();
    self.scratch = Vec::new();
  }

  /// Packs `overlay` into an open block of the current generation, or a new one.
  pub(super) fn store(
    &mut self,
    key: IdleKey,
    overlay: &DehydratedOverlay,
    now_ms: u64,
  ) -> Result<DeepOverlay> {
    let len = overlay.payload.len();
    if len == 0 {
      return Ok(DeepOverlay {
        block_idx: usize::MAX,
        pos: 0,
        offset: 0,
        len: 0,
      });
    }
    self.epoch = now_ms / GEN_EPOCH_MS;
    if let Some((block_idx, open_pos)) = self.find_open(len) {
      return Ok(self.pack(block_idx, open_pos, key, &overlay.payload));
    }
    self.map_block(key, &overlay.payload)
  }

  /// Borrows the packed payload of `deep`.
  pub(super) fn slice(&self, deep: &DeepOverlay) -> &[u8] {
    let block = &self.block_li[deep.block_idx];
    &block.arena.as_slice()[deep.offset..deep.offset + deep.len]
  }

  /// Releases one packed overlay and discards its block once it is empty.
  ///
  /// Returns the connection whose entry moved into the freed position, so the
  /// caller can rewrite its cached handle position.
  pub(super) fn release(&mut self, deep: &DeepOverlay) -> Option<(IdleKey, usize)> {
    if deep.block_idx == usize::MAX {
      return None;
    }
    let block_idx = deep.block_idx;
    let (moved, empty) = {
      let block = &mut self.block_li[block_idx];
      let entry = block.entry_li.swap_remove(deep.pos);
      block.live_byte = block.live_byte.saturating_sub(entry.len);
      let moved = block
        .entry_li
        .get(deep.pos)
        .map(|moved| (moved.key, deep.pos));
      let empty = block.entry_li.is_empty();
      if empty {
        let used = block.used;
        let _ = block.arena.discard_range(0, used);
        block.used = 0;
        block.live_byte = 0;
        // An emptied block rejoins the open list; a capacity grown by a burst
        // would otherwise be pinned for the block's whole life.
        block.entry_li = Vec::new();
      }
      (moved, empty)
    };
    if empty && !self.block_li[block_idx].in_open {
      let block = &mut self.block_li[block_idx];
      block.epoch = self.epoch;
      block.in_open = true;
      self.open_li.push(block_idx);
    }
    moved
  }

  /// Discards empty pages, retires redundant mappings, and compacts one sparse
  /// block, returning the handles whose offsets changed.
  pub(super) fn reclaim(&mut self, now_ms: u64) -> Vec<(IdleKey, DeepOverlay)> {
    self.epoch = now_ms / GEN_EPOCH_MS;
    let mut moved = Vec::new();
    let candidate = (0..self.block_li.len()).find(|&block_idx| {
      let block = &self.block_li[block_idx];
      block.is_sparse()
    });
    if let Some(block_idx) = candidate {
      moved = self.compact_block(block_idx).unwrap_or_default();
    }
    let mut shared_empty = self
      .block_li
      .iter()
      .filter(|block| block.live_cnt() == 0 && block.arena.len() == DEEP_BLOCK_BYTE)
      .count();
    while let Some(block) = self.block_li.last() {
      if block.live_cnt() != 0 {
        break;
      }
      let shared = block.arena.len() == DEEP_BLOCK_BYTE;
      if shared {
        if shared_empty <= 1 {
          break;
        }
        shared_empty -= 1;
      }
      self.block_li.pop();
    }
    let live = self.block_li.len();
    self.open_li.retain(|&block_idx| block_idx < live);
    moved
  }

  /// Block index and open-list position of a same-generation block with room.
  fn find_open(&mut self, len: usize) -> Option<(usize, usize)> {
    let mut open_pos = 0;
    while open_pos < self.open_li.len() {
      let block_idx = self.open_li[open_pos];
      let block = &mut self.block_li[block_idx];
      if block.epoch != self.epoch || block.arena.len() - block.used < MIN_OPEN_SLACK_BYTE {
        block.in_open = false;
        self.open_li.swap_remove(open_pos);
        continue;
      }
      if block.arena.len() - block.used >= len {
        return Some((block_idx, open_pos));
      }
      open_pos += 1;
    }
    None
  }

  /// Writes `payload` at the block front and returns its handle.
  fn pack(
    &mut self,
    block_idx: usize,
    open_pos: usize,
    key: IdleKey,
    payload: &[u8],
  ) -> DeepOverlay {
    let (offset, pos, close) = {
      let block = &mut self.block_li[block_idx];
      let offset = block.used;
      block.arena.as_mut_slice()[offset..offset + payload.len()].copy_from_slice(payload);
      block.used += payload.len();
      block.live_byte += payload.len();
      let pos = block.entry_li.len();
      block.entry_li.push(BlockEntry {
        key,
        offset,
        len: payload.len(),
      });
      let close = block.arena.len() - block.used < MIN_OPEN_SLACK_BYTE;
      (offset, pos, close)
    };
    if close {
      self.block_li[block_idx].in_open = false;
      self.open_li.swap_remove(open_pos);
    }
    DeepOverlay {
      block_idx,
      pos,
      offset,
      len: payload.len(),
    }
  }

  /// Creates a mapping for `payload` and returns its handle.
  fn map_block(&mut self, key: IdleKey, payload: &[u8]) -> Result<DeepOverlay> {
    let len = payload.len();
    let cap = len.max(DEEP_BLOCK_BYTE);
    let mut arena = PageArena::try_new(cap)?;
    arena.as_mut_slice()[..len].copy_from_slice(payload);
    let open = arena.len() - len >= MIN_OPEN_SLACK_BYTE;
    let block_idx = self.block_li.len();
    self.block_li.push(ArenaBlock {
      arena,
      used: len,
      live_byte: len,
      entry_li: vec![BlockEntry {
        key,
        offset: 0,
        len,
      }],
      epoch: self.epoch,
      in_open: open,
    });
    if open {
      self.open_li.push(block_idx);
    }
    Ok(DeepOverlay {
      block_idx,
      pos: 0,
      offset: 0,
      len,
    })
  }

  /// Moves every live overlay of `block_idx` into a fresh block and discards
  /// the old physical pages.
  fn compact_block(&mut self, block_idx: usize) -> Result<Vec<(IdleKey, DeepOverlay)>> {
    let need = self.block_li[block_idx].live_byte;
    let target = self.target_block(block_idx, need)?;
    self.open_li.retain(|&idx| idx != target);
    self.block_li[target].in_open = false;
    let entries = take(&mut self.block_li[block_idx].entry_li);
    let mut scratch = take(&mut self.scratch);
    let mut moved = Vec::with_capacity(entries.len());
    for entry in entries {
      scratch.clear();
      {
        let src = &self.block_li[block_idx];
        scratch.extend_from_slice(&src.arena.as_slice()[entry.offset..entry.offset + entry.len]);
      }
      let deep = self.append(target, entry.key, &scratch);
      moved.push((entry.key, deep));
    }
    self.scratch = scratch;
    let block = &mut self.block_li[block_idx];
    let old_used = block.used;
    let _ = block.arena.discard_range(0, old_used);
    block.used = 0;
    block.live_byte = 0;
    block.epoch = self.epoch;
    self.ensure_open(block_idx);
    self.ensure_open(target);
    Ok(moved)
  }

  /// Target block that can hold `need` bytes of moved overlays.
  fn target_block(&mut self, exclude: usize, need: usize) -> Result<usize> {
    if let Some(&block_idx) = self.open_li.iter().find(|&&block_idx| {
      block_idx != exclude
        && self.block_li[block_idx].epoch == self.epoch
        && self.block_li[block_idx].arena.len() - self.block_li[block_idx].used >= need
    }) {
      return Ok(block_idx);
    }
    let cap = need.max(DEEP_BLOCK_BYTE);
    let arena = PageArena::try_new(cap)?;
    let block_idx = self.block_li.len();
    self.block_li.push(ArenaBlock {
      arena,
      used: 0,
      live_byte: 0,
      entry_li: Vec::new(),
      epoch: self.epoch,
      in_open: true,
    });
    self.open_li.push(block_idx);
    Ok(block_idx)
  }

  /// Appends a payload to `block_idx`, which must be absent from the open list.
  fn append(&mut self, block_idx: usize, key: IdleKey, payload: &[u8]) -> DeepOverlay {
    let block = &mut self.block_li[block_idx];
    let offset = block.used;
    block.arena.as_mut_slice()[offset..offset + payload.len()].copy_from_slice(payload);
    block.used += payload.len();
    block.live_byte += payload.len();
    let pos = block.entry_li.len();
    block.entry_li.push(BlockEntry {
      key,
      offset,
      len: payload.len(),
    });
    DeepOverlay {
      block_idx,
      pos,
      offset,
      len: payload.len(),
    }
  }

  /// Rejoins a block to the open list when it still has meaningful room.
  fn ensure_open(&mut self, block_idx: usize) {
    let block = &mut self.block_li[block_idx];
    if !block.in_open && block.arena.len() - block.used >= MIN_OPEN_SLACK_BYTE {
      block.in_open = true;
      self.open_li.push(block_idx);
    }
  }
}
