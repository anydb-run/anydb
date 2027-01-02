//! Per-core bounded `WSieve` cache for immutable catalog index blocks (`<= 8 MiB` per core).

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use ihash::{HashMap, HashMapExt};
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

struct CoreBlockCacheState {
  cache: WSieve<(u64, u32), CachedBlock>,
  inst_sieves: HashMap<u64, WSieve<u32, ()>>,
}

fn new_core_block_cache() -> CoreBlockCacheState {
  let cache = match WSieve::try_new(MAX_CORE_BLOCK_CACHE_ENTRIES, MAX_CORE_BLOCK_CACHE_BYTES) {
    Ok(cache) => cache,
    Err(_err) => WSieve::with_capacity_clamped(1),
  };
  CoreBlockCacheState {
    cache,
    inst_sieves: HashMap::new(),
  }
}

fn new_inst_sieve(cap: usize) -> WSieve<u32, ()> {
  match WSieve::try_new(cap, cap) {
    Ok(sieve) => sieve,
    Err(_err) => WSieve::with_capacity_clamped(1),
  }
}

thread_local! {
  static NEXT_BLOCK_CACHE_ID: Cell<u64> = const { Cell::new(1) };
  static CORE_BLOCK_CACHE: RefCell<CoreBlockCacheState> =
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
        .map_or((0, 0), |state| (state.cache.len(), state.cache.weight()))
    })
    .unwrap_or((0, 0))
}

/// Per-`CatalogIndex` block cache backed by `WSieve` without dual-layer FIFO eviction.
pub(crate) struct BlockCache {
  cache_id: u64,
  cap: usize,
}

impl BlockCache {
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      cache_id: next_block_cache_id(),
      cap,
    }
  }

  #[inline]
  pub(crate) fn get(&self, block_id: u32) -> Option<CachedBlock> {
    let cache_id = self.cache_id;
    CORE_BLOCK_CACHE
      .try_with(|cell| {
        let Ok(mut state) = cell.try_borrow_mut() else {
          return None;
        };
        let hit = state.cache.get(&(cache_id, block_id)).cloned();
        if hit.is_some()
          && let Some(inst) = state.inst_sieves.get_mut(&cache_id)
        {
          let _hit = inst.get(&block_id);
        }
        hit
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
    let cap = self.cap;
    // reason: thread-local access is best-effort during runtime teardown
    let _ = CORE_BLOCK_CACHE.try_with(|cell| {
      let Ok(mut state) = cell.try_borrow_mut() else {
        return;
      };
      let CoreBlockCacheState { cache, inst_sieves } = &mut *state;
      if cache.contains(&(cache_id, block_id)) {
        return;
      }
      let inst = inst_sieves
        .entry(cache_id)
        .or_insert_with(|| new_inst_sieve(cap));
      // Evict per-instance excess via SIEVE so hot blocks survive without FIFO churn.
      if let Err(_err) = inst.insert_on_evict(block_id, (), 1, |victim, (), _| {
        drop(cache.remove(&(cache_id, victim)));
      }) {
        return;
      }
      if let Err(_err) = cache.insert_on_evict(
        (cache_id, block_id),
        block,
        weight,
        |(ev_id, ev_blk), _, _| {
          if let Some(ev_inst) = inst_sieves.get_mut(&ev_id) {
            let _removed = ev_inst.remove(&ev_blk);
          }
        },
      ) && let Some(inst) = inst_sieves.get_mut(&cache_id)
      {
        let _removed = inst.remove(&block_id);
      }
    });
  }
}

impl Drop for BlockCache {
  fn drop(&mut self) {
    let cache_id = self.cache_id;
    // reason: thread-local cleanup is best-effort during runtime teardown
    let _ = CORE_BLOCK_CACHE.try_with(|cell| {
      let Ok(mut state) = cell.try_borrow_mut() else {
        return;
      };
      let CoreBlockCacheState { cache, inst_sieves } = &mut *state;
      if let Some(inst) = inst_sieves.remove(&cache_id) {
        let keys: Vec<u32> = inst.iter().map(|(&block_id, ..)| block_id).collect();
        for block_id in keys {
          drop(cache.remove(&(cache_id, block_id)));
        }
        if cache.is_empty() {
          cache.shrink_to_fit();
        }
      }
    });
  }
}
