//! Per-core bounded `WSieve` cache for `DiskObjStore::read_catalog_page` (`<= 8 MiB` per core).

use core::{
  cell::{Cell, RefCell},
  mem::size_of,
};

use anydb_spi_obj::{ListCursor, ObjData, ReadPage};
use ihash::{HashMap, HashMapExt};
use wsieve::WSieve;

/// Maximum resident catalog pages retained per core.
pub(crate) const MAX_CORE_PAGE_CACHE_ENTRIES: usize = 1024;
/// Strict per-core memory ceiling for cached catalog pages (`8 MiB`).
pub(crate) const MAX_CORE_PAGE_CACHE_BYTES: usize = 8 * 1024 * 1024;

/// Cache statistics for the per-core catalog page cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CatalogPageCacheStats {
  /// Number of `read_catalog_page` cache hits.
  pub hits: u64,
  /// Number of `read_catalog_page` cache misses.
  pub misses: u64,
  /// Number of store-level invalidations executed.
  pub invalidations: u64,
  /// Number of entries evicted by `WSieve` capacity bounds.
  pub evictions: u64,
  /// Current resident entry count on this core.
  pub resident_entries: usize,
  /// Current resident byte weight on this core.
  pub resident_bytes: usize,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct PageCacheKey {
  pub(crate) store_id: u64,
  pub(crate) epoch: u64,
  pub(crate) prefix: Box<str>,
  pub(crate) start_after: Option<Box<str>>,
  pub(crate) limit: usize,
}

#[derive(Clone)]
struct CachedPage {
  items: Vec<ObjData>,
  next_cursor: Option<ListCursor>,
}

struct CorePageCacheState {
  sieve: WSieve<PageCacheKey, CachedPage>,
  per_store_cnt: HashMap<u64, usize>,
  hits: u64,
  misses: u64,
  invalidations: u64,
  evictions: u64,
}

impl CorePageCacheState {
  fn new() -> Self {
    let sieve = match WSieve::try_new(MAX_CORE_PAGE_CACHE_ENTRIES, MAX_CORE_PAGE_CACHE_BYTES) {
      Ok(cache) => cache,
      Err(_) => WSieve::with_capacity_clamped(1),
    };
    Self {
      sieve,
      per_store_cnt: HashMap::new(),
      hits: 0,
      misses: 0,
      invalidations: 0,
      evictions: 0,
    }
  }

  fn dec_store(&mut self, store_id: u64) {
    if let Some(cnt) = self.per_store_cnt.get_mut(&store_id) {
      if *cnt <= 1 {
        self.per_store_cnt.remove(&store_id);
      } else {
        *cnt -= 1;
      }
    }
  }

  fn inc_store(&mut self, store_id: u64) {
    *self.per_store_cnt.entry(store_id).or_insert(0) += 1;
  }
}

thread_local! {
  static NEXT_STORE_CACHE_ID: Cell<u64> = const { Cell::new(1) };
  static CORE_PAGE_CACHE: RefCell<CorePageCacheState> = RefCell::new(CorePageCacheState::new());
}

pub(crate) fn alloc_store_cache_id() -> u64 {
  NEXT_STORE_CACHE_ID
    .try_with(|cell| {
      let id = cell.get();
      cell.set(id.wrapping_add(1).max(1));
      id
    })
    .unwrap_or(1)
}

fn page_weight(key: &PageCacheKey, page: &ReadPage) -> usize {
  let key_bytes = key
    .prefix
    .len()
    .saturating_add(key.start_after.as_deref().map_or(0, str::len))
    .saturating_add(64);
  let items_bytes: usize = page
    .item_li
    .iter()
    .map(|row| {
      row
        .meta
        .key
        .as_str()
        .len()
        .saturating_add(row.data.len())
        .saturating_add(size_of::<ObjData>())
    })
    .sum();
  let cursor_bytes = page.next_cursor.as_ref().map_or(0, |c| c.as_str().len());
  key_bytes
    .saturating_add(items_bytes)
    .saturating_add(cursor_bytes)
    .max(1)
}

pub(crate) fn lookup_page_cache(key: &PageCacheKey) -> Option<ReadPage> {
  CORE_PAGE_CACHE
    .try_with(|cell| {
      let Ok(mut state) = cell.try_borrow_mut() else {
        return None;
      };
      if let Some(hit) = state.sieve.get(key).cloned() {
        state.hits = state.hits.saturating_add(1);
        Some(ReadPage {
          item_li: hit.items,
          next_cursor: hit.next_cursor,
        })
      } else {
        state.misses = state.misses.saturating_add(1);
        None
      }
    })
    .ok()
    .flatten()
}

pub(crate) fn insert_page_cache(key: PageCacheKey, page: &ReadPage) {
  let weight = page_weight(&key, page);
  if weight > MAX_CORE_PAGE_CACHE_BYTES {
    return;
  }
  let _ = CORE_PAGE_CACHE.try_with(|cell| {
    let Ok(mut state) = cell.try_borrow_mut() else {
      return;
    };
    let store_id = key.store_id;
    let val = CachedPage {
      items: page.item_li.clone(),
      next_cursor: page.next_cursor.clone(),
    };
    let mut evicted_stores = Vec::new();
    let mut evicted_cnt = 0_u64;
    let replaced = state
      .sieve
      .insert_on_evict(key, val, weight, |evicted_key, _, _| {
        evicted_stores.push(evicted_key.store_id);
        evicted_cnt = evicted_cnt.saturating_add(1);
      });
    state.evictions = state.evictions.saturating_add(evicted_cnt);
    for evicted_store in evicted_stores {
      state.dec_store(evicted_store);
    }
    if matches!(replaced, Ok(None)) {
      state.inc_store(store_id);
    }
  });
}

pub(crate) fn invalidate_store_pages(store_id: u64) {
  let _ = CORE_PAGE_CACHE.try_with(|cell| {
    let Ok(mut state) = cell.try_borrow_mut() else {
      return;
    };
    state.invalidations = state.invalidations.saturating_add(1);
    if !state.per_store_cnt.contains_key(&store_id) {
      return;
    }
    let _ = state.sieve.remove_where(|k, _| k.store_id == store_id);
    state.per_store_cnt.remove(&store_id);
    if state.sieve.is_empty() {
      state.sieve.shrink_to_fit();
    }
  });
}

pub(crate) fn core_page_cache_stats() -> CatalogPageCacheStats {
  CORE_PAGE_CACHE
    .try_with(|cell| {
      cell
        .try_borrow()
        .map_or_else(|_| CatalogPageCacheStats::default(), |state| CatalogPageCacheStats {
          hits: state.hits,
          misses: state.misses,
          invalidations: state.invalidations,
          evictions: state.evictions,
          resident_entries: state.sieve.len(),
          resident_bytes: state.sieve.weight(),
        })
    })
    .unwrap_or_default()
}
