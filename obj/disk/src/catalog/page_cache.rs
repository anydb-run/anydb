//! Per-core bounded `WSieve` cache for `DiskObjStore::read_catalog_page` (`<= 8 MiB` per core).

use core::{
  cell::{Cell, RefCell},
  hash::{Hash, Hasher},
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

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PageCacheKey {
  pub(crate) store_id: u64,
  pub(crate) epoch: u64,
  pub(crate) prefix: Box<str>,
  pub(crate) start_after: Option<Box<str>>,
  pub(crate) limit: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PageCacheKeyRef<'a> {
  pub(crate) store_id: u64,
  pub(crate) epoch: u64,
  pub(crate) prefix: &'a str,
  pub(crate) start_after: Option<&'a str>,
  pub(crate) limit: usize,
}

impl PageCacheKey {
  #[inline]
  fn as_ref(&self) -> PageCacheKeyRef<'_> {
    PageCacheKeyRef {
      store_id: self.store_id,
      epoch: self.epoch,
      prefix: self.prefix.as_ref(),
      start_after: self.start_after.as_deref(),
      limit: self.limit,
    }
  }
}

impl Hash for PageCacheKey {
  #[inline]
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.as_ref().hash(state);
  }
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

fn dec_store_cnt(per_store_cnt: &mut HashMap<u64, usize>, store_id: u64) {
  if let Some(cnt) = per_store_cnt.get_mut(&store_id) {
    if *cnt <= 1 {
      per_store_cnt.remove(&store_id);
    } else {
      *cnt -= 1;
    }
  }
}

fn inc_store_cnt(per_store_cnt: &mut HashMap<u64, usize>, store_id: u64) {
  *per_store_cnt.entry(store_id).or_insert(0) += 1;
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

pub(crate) fn lookup_page_cache(key: PageCacheKeyRef<'_>) -> Option<ReadPage> {
  let hash = WSieve::<PageCacheKey, CachedPage>::hash_key(&key);
  CORE_PAGE_CACHE
    .try_with(|cell| {
      let Ok(mut state) = cell.try_borrow_mut() else {
        return None;
      };
      if let Some(hit) = state.sieve.touch_hashed(
        hash,
        |k| k.as_ref() == key,
        |cached| ReadPage {
          item_li: cached.items.clone(),
          next_cursor: cached.next_cursor.clone(),
        },
      ) {
        state.hits = state.hits.saturating_add(1);
        Some(hit)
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
    let state_ref = &mut *state;
    let sieve = &mut state_ref.sieve;
    let per_store_cnt = &mut state_ref.per_store_cnt;
    let evictions = &mut state_ref.evictions;
    let replaced = sieve.insert_on_evict(key, val, weight, |evicted_key, _, _| {
      *evictions = evictions.saturating_add(1);
      dec_store_cnt(per_store_cnt, evicted_key.store_id);
    });
    if matches!(replaced, Ok(None)) {
      inc_store_cnt(per_store_cnt, store_id);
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
      cell.try_borrow().map_or_else(
        |_| CatalogPageCacheStats::default(),
        |state| CatalogPageCacheStats {
          hits: state.hits,
          misses: state.misses,
          invalidations: state.invalidations,
          evictions: state.evictions,
          resident_entries: state.sieve.len(),
          resident_bytes: state.sieve.weight(),
        },
      )
    })
    .unwrap_or_default()
}
