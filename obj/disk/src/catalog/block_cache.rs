//! Per-core bounded `WSieve` cache for immutable catalog index blocks (`<= 8 MiB` per core).

use core::cell::{Cell, RefCell};
use std::{collections::VecDeque, rc::Rc};

use wsieve::WSieve;

/// Maximum number of decoded blocks tracked per `CatalogIndex` instance.
pub(crate) const BLOCK_CACHE_CAP: usize = 256;
/// Maximum resident block entries retained per core across all `CatalogIndex` instances.
pub(crate) const MAX_CORE_BLOCK_CACHE_ENTRIES: usize = 2048;
/// Strict per-core memory ceiling for cached catalog index blocks (`8 MiB`).
pub(crate) const MAX_CORE_BLOCK_CACHE_BYTES: usize = 8 * 1024 * 1024;

/// One cached block payload shared without copying across lookups.
#[derive(Clone)]
pub(crate) struct CachedBlock {
  pub(crate) raw: Rc<[u8]>,
  pub(crate) payload_end: usize,
}

fn new_core_block_cache() -> WSieve<(u64, u32), CachedBlock> {
  match WSieve::try_new(MAX_CORE_BLOCK_CACHE_ENTRIES, MAX_CORE_BLOCK_CACHE_BYTES) {
    Ok(cache) => cache,
    Err(_) => WSieve::with_capacity_clamped(1),
  }
}

thread_local! {
  static NEXT_BLOCK_CACHE_ID: Cell<u64> = const { Cell::new(1) };
  static CORE_BLOCK_CACHE: RefCell<WSieve<(u64, u32), CachedBlock>> =
    RefCell::new(new_core_block_cache());
}

fn next_block_cache_id() -> u64 {
  NEXT_BLOCK_CACHE_ID
    .try_with(|cell| {
      let id = cell.get();
      cell.set(id.wrapping_add(1).max(1));
      id
    })
    .unwrap_or(1)
}

/// Returns `(resident_entries, resident_bytes)` currently held in the per-core block cache.
pub(crate) fn core_block_cache_usage() -> (usize, usize) {
  CORE_BLOCK_CACHE
    .try_with(|cell| {
      cell
        .try_borrow()
        .map_or((0, 0), |cache| (cache.len(), cache.weight()))
    })
    .unwrap_or((0, 0))
}

/// Per-`CatalogIndex` block ring backed by the strict per-core `WSieve` cache.
pub(crate) struct BlockCache {
  cache_id: u64,
  cap: usize,
  fifo: VecDeque<u32>,
}

impl BlockCache {
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      cache_id: next_block_cache_id(),
      cap,
      fifo: VecDeque::with_capacity(cap),
    }
  }

  #[inline]
  pub(crate) fn get(&self, block_id: u32) -> Option<CachedBlock> {
    let cache_id = self.cache_id;
    CORE_BLOCK_CACHE
      .try_with(|cell| {
        cell
          .try_borrow_mut()
          .ok()
          .and_then(|mut cache| cache.get(&(cache_id, block_id)).cloned())
      })
      .ok()
      .flatten()
  }

  pub(crate) fn insert(&mut self, block_id: u32, block: CachedBlock) {
    if self.cap == 0 {
      return;
    }
    let weight = block.raw.len().max(1);
    if weight > MAX_CORE_BLOCK_CACHE_BYTES {
      return;
    }
    let cache_id = self.cache_id;
    let _ = CORE_BLOCK_CACHE.try_with(|cell| {
      let Ok(mut cache) = cell.try_borrow_mut() else {
        return;
      };
      if cache.contains(&(cache_id, block_id)) {
        return;
      }
      while self.fifo.len() >= self.cap {
        let Some(victim) = self.fifo.pop_front() else {
          break;
        };
        let _ = cache.remove(&(cache_id, victim));
      }
      self.fifo.retain(|&id| id != block_id);
      self.fifo.push_back(block_id);
      let _ = cache.insert_on_evict((cache_id, block_id), block, weight, |_, _, _| {});
    });
  }
}

impl Drop for BlockCache {
  fn drop(&mut self) {
    if self.fifo.is_empty() {
      return;
    }
    let cache_id = self.cache_id;
    let ids: Vec<u32> = self.fifo.drain(..).collect();
    let _ = CORE_BLOCK_CACHE.try_with(|cell| {
      if let Ok(mut cache) = cell.try_borrow_mut() {
        for block_id in ids {
          let _ = cache.remove(&(cache_id, block_id));
        }
        if cache.is_empty() {
          cache.shrink_to_fit();
        }
      }
    });
  }
}
