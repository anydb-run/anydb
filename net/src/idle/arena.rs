//! Shared Tier 2A cold-overlay arena.
//!
//! Cold overlays are packed back to back into a few multi-mebibyte
//! [`PageArena`] mappings, so a million parked connections stay far below
//! `vm.max_map_count`. A block that loses its last overlay returns its physical
//! pages to the kernel and rejoins the reusable open list; the arena never
//! scans every block to find room.

use anydb_engine_spi::DehydratedOverlay;
use hio::buf::{PageArena, page_byte};

use crate::error::Result;

/// Size of one shared Tier 2A arena block.
pub(super) const DEEP_BLOCK_BYTE: usize = 4 * 1024 * 1024;

/// Tier 2A cold overlay handle inside a shared arena block.
pub(super) struct DeepOverlay {
  /// Session epoch captured at dehydration time.
  pub(super) epoch: u64,
  /// Index of the shared arena block holding the payload.
  pub(super) block_idx: usize,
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

/// One shared anonymous mapping holding packed cold overlays.
struct ArenaBlock {
  /// Mapping all overlays of this block are packed into.
  arena: PageArena,
  /// Bytes allocated from the front of the mapping.
  used: usize,
  /// Number of live overlays in this block.
  live_cnt: usize,
}

/// Shared compact arena used by every Tier 2A overlay of one core.
///
/// Overlays are packed back to back in a few multi-MiB mappings. A block that
/// loses its last overlay returns its physical pages to the kernel while the
/// address space stays reusable; a dedicated block is only created for an
/// overlay larger than one shared block. Non-full blocks are linked in an open
/// list, so storing a cold overlay is O(1) in the common case instead of
/// scanning every block.
pub(super) struct DeepArena {
  /// Shared blocks in allocation order.
  block_li: Vec<ArenaBlock>,
  /// Indices of blocks that still have free room.
  open_li: Vec<usize>,
}

impl DeepArena {
  /// Creates an arena with no mapping yet.
  pub(super) const fn new() -> Self {
    Self {
      block_li: Vec::new(),
      open_li: Vec::new(),
    }
  }

  /// Packs `overlay` into the first open block with room, or a fresh block.
  pub(super) fn store(&mut self, overlay: &DehydratedOverlay) -> Result<DeepOverlay> {
    let len = overlay.payload.len();
    if len == 0 {
      return Ok(DeepOverlay {
        epoch: overlay.epoch,
        block_idx: usize::MAX,
        offset: 0,
        len: 0,
      });
    }
    if let Some(block_idx) = self.find_open(len) {
      let offset = self.pack(block_idx, &overlay.payload);
      return Ok(DeepOverlay {
        epoch: overlay.epoch,
        block_idx,
        offset,
        len,
      });
    }
    let block_idx = self.map_block(&overlay.payload)?;
    Ok(DeepOverlay {
      epoch: overlay.epoch,
      block_idx,
      offset: 0,
      len,
    })
  }

  /// Borrows the packed payload of `deep`.
  pub(super) fn slice(&self, deep: &DeepOverlay) -> &[u8] {
    let block = &self.block_li[deep.block_idx];
    &block.arena.as_slice()[deep.offset..deep.offset + deep.len]
  }

  /// Releases one packed overlay and discards its block once it is empty.
  pub(super) fn release(&mut self, deep: &DeepOverlay) {
    if deep.block_idx == usize::MAX {
      return;
    }
    let block_idx = deep.block_idx;
    let reopened = {
      let block = &mut self.block_li[block_idx];
      block.live_cnt = block.live_cnt.saturating_sub(1);
      if block.live_cnt != 0 {
        false
      } else {
        let used = block.used;
        let _ = block.arena.discard_range(0, used);
        block.used = 0;
        true
      }
    };
    if reopened && !self.open_li.contains(&block_idx) {
      self.open_li.push(block_idx);
    }
  }

  /// Discards empty pages and releases redundant trailing mappings.
  ///
  /// A shared block is retained so the next cold overlay reuses its address
  /// space instead of issuing a new mapping; every surplus empty block,
  /// including oversized dedicated ones, is dropped from the tail.
  pub(super) fn reclaim(&mut self) {
    for block_idx in 0..self.block_li.len() {
      let reopened = {
        let block = &mut self.block_li[block_idx];
        if block.live_cnt != 0 {
          false
        } else {
          if block.used != 0 {
            let used = block.used;
            let _ = block.arena.discard_range(0, used);
            block.used = 0;
          }
          true
        }
      };
      if reopened && !self.open_li.contains(&block_idx) {
        self.open_li.push(block_idx);
      }
    }
    let mut shared_empty = self
      .block_li
      .iter()
      .filter(|block| block.live_cnt == 0 && block.arena.len() == DEEP_BLOCK_BYTE)
      .count();
    while let Some(block) = self.block_li.last() {
      if block.live_cnt != 0 {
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
  }

  /// Index of an open block with at least `len` free bytes.
  fn find_open(&mut self, len: usize) -> Option<usize> {
    let mut idx = 0;
    while idx < self.open_li.len() {
      let block_idx = self.open_li[idx];
      let block = &self.block_li[block_idx];
      let room = block.arena.len() - block.used;
      if room == 0 {
        self.open_li.swap_remove(idx);
        continue;
      }
      if room >= len {
        return Some(block_idx);
      }
      idx += 1;
    }
    None
  }

  /// Writes `payload` into `block_idx` and returns its byte offset.
  fn pack(&mut self, block_idx: usize, payload: &[u8]) -> usize {
    let (offset, full) = {
      let block = &mut self.block_li[block_idx];
      let offset = block.used;
      block.arena.as_mut_slice()[offset..offset + payload.len()].copy_from_slice(payload);
      block.used += payload.len();
      block.live_cnt += 1;
      (offset, block.used == block.arena.len())
    };
    if full && let Some(pos) = self.open_li.iter().position(|&open| open == block_idx) {
      self.open_li.swap_remove(pos);
    }
    offset
  }

  /// Creates a mapping for `payload` and returns its block index.
  fn map_block(&mut self, payload: &[u8]) -> Result<usize> {
    let len = payload.len();
    let cap = len.max(DEEP_BLOCK_BYTE);
    let mut arena = PageArena::try_new(cap)?;
    arena.as_mut_slice()[..len].copy_from_slice(payload);
    let full = len == arena.len();
    let block_idx = self.block_li.len();
    self.block_li.push(ArenaBlock {
      arena,
      used: len,
      live_cnt: 1,
    });
    if !full {
      self.open_li.push(block_idx);
    }
    Ok(block_idx)
  }
}
