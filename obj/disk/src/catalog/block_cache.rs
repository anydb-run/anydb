//! Per-core bounded FIFO cache for immutable catalog index blocks.

use std::{collections::VecDeque, rc::Rc};

use ihash::{HashMap, HashMapExt};

/// Maximum number of decoded blocks retained per `CatalogIndex`.
pub(crate) const BLOCK_CACHE_CAP: usize = 256;

/// One cached block payload shared without copying across lookups.
#[derive(Clone)]
pub(crate) struct CachedBlock {
  pub(crate) raw: Rc<[u8]>,
  pub(crate) payload_end: usize,
}

/// Single-core FIFO cache keyed by immutable block identifier.
pub(crate) struct BlockCache {
  cap: usize,
  map: HashMap<u32, CachedBlock>,
  fifo: VecDeque<u32>,
}

impl BlockCache {
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      cap,
      map: HashMap::with_capacity(cap),
      fifo: VecDeque::with_capacity(cap),
    }
  }

  #[inline]
  pub(crate) fn get(&self, block_id: u32) -> Option<CachedBlock> {
    self.map.get(&block_id).cloned()
  }

  pub(crate) fn insert(&mut self, block_id: u32, block: CachedBlock) {
    if self.cap == 0 || self.map.contains_key(&block_id) {
      return;
    }
    while self.map.len() >= self.cap {
      let Some(victim) = self.fifo.pop_front() else {
        break;
      };
      self.map.remove(&victim);
    }
    self.fifo.push_back(block_id);
    self.map.insert(block_id, block);
  }
}
