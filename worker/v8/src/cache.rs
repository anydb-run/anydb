//! Adaptive `size_lru` LHD cache storing warm `v8::Context` and resolved entry handles.

use std::{cell::Cell, rc::Rc};

use size_lru::{AdaptiveBudget, AdaptiveCfg, Lhd, MemProbe, OnRm, SysMemProbe};

/// Cache key uniquely addressing one compiled worker bundle version per tenant.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized module name (e.g. `ops/cert`).
  pub module: Box<str>,
  /// Content-addressed bundle ETag.
  pub etag: Box<str>,
}

/// Cached warm execution context and pre-resolved entry point function handles.
pub struct CachedModule {
  /// Isolated per-bundle `v8::Context`.
  pub context: v8::Global<v8::Context>,
  /// Default export object.
  pub default_export: v8::Global<v8::Object>,
  /// Optional native in-process `trigger(event, env, ctx)` handler.
  pub trigger_fn: Option<v8::Global<v8::Function>>,
  /// Optional micro-batch `triggerBatch(events, env, ctx)` handler.
  pub trigger_batch_fn: Option<v8::Global<v8::Function>>,
  /// Optional Web-standard `fetch(request, env, ctx)` handler.
  pub fetch_fn: Option<v8::Global<v8::Function>>,
  /// Optional cron `scheduled(controller, env, ctx)` handler.
  pub scheduled_fn: Option<v8::Global<v8::Function>>,
  /// Byte weight accounted in `size_lru`.
  pub weight_byte: u32,
}

/// Counters tracking LHD evictions triggered by budget pressure or adaptive shrink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EvictStats {
  /// Total cached modules evicted or explicitly removed.
  pub evict_cnt: u64,
  /// Cumulative weighted bytes released by eviction.
  pub evict_byte: u64,
}

/// Removal callback recording eviction counts and releasing V8 handles cleanly.
pub struct EvictCb {
  evict_cnt: Rc<Cell<u64>>,
  evict_byte: Rc<Cell<u64>>,
}

impl OnRm<CacheKey, Lhd<CacheKey, CachedModule, EvictCb>> for EvictCb {
  fn call(&mut self, key: &CacheKey, cache: &Lhd<CacheKey, CachedModule, EvictCb>) {
    self.evict_cnt.set(self.evict_cnt.get().saturating_add(1));
    if let Some(entry) = cache.peek(key) {
      self
        .evict_byte
        .set(self.evict_byte.get().saturating_add(u64::from(entry.weight_byte)));
    }
  }
}

/// Byte-weighted LHD module cache coupled with `size_lru::AdaptiveBudget`.
pub struct ModuleCache<P: MemProbe = SysMemProbe> {
  lhd: Lhd<CacheKey, CachedModule, EvictCb>,
  budget: AdaptiveBudget<P>,
  evict_cnt: Rc<Cell<u64>>,
  evict_byte: Rc<Cell<u64>>,
}

impl<P: MemProbe> ModuleCache<P> {
  /// Creates a module cache with initial capacity `init_max_byte` and adaptive `probe`.
  pub fn new(init_max_byte: usize, probe: P, adaptive_cfg: AdaptiveCfg) -> Self {
    let evict_cnt = Rc::new(Cell::new(0));
    let evict_byte = Rc::new(Cell::new(0));
    let cb = EvictCb {
      evict_cnt: Rc::clone(&evict_cnt),
      evict_byte: Rc::clone(&evict_byte),
    };
    let mut budget = AdaptiveBudget::new(probe, adaptive_cfg);
    let _ = budget.sample();
    Self {
      lhd: Lhd::with_on_rm(init_max_byte.max(1), cb),
      budget,
      evict_cnt,
      evict_byte,
    }
  }

  /// Looks up a cached module and updates LHD hit statistics.
  pub fn get(&mut self, key: &CacheKey) -> Option<&CachedModule> {
    self.lhd.get(key)
  }

  /// Inserts a compiled module under `key` with explicit byte weight.
  pub fn insert(&mut self, key: CacheKey, module: CachedModule) {
    let weight = module.weight_byte;
    self.lhd.set(key, module, weight);
  }

  /// Samples available memory and dynamically adjusts the cache byte budget.
  ///
  /// Returns `Some((new_max, shrunk))` when the budget actually changed.
  pub fn adjust_budget(&mut self) -> Option<(usize, bool)> {
    let prev = self.lhd.max();
    let next = self.budget.adjust(&mut self.lhd)?;
    Some((next, next < prev))
  }

  /// Number of cached warm modules.
  #[inline]
  pub fn len(&self) -> usize {
    self.lhd.len()
  }

  /// Returns `true` when no modules are cached.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.lhd.is_empty()
  }

  /// Total bytes currently accounted (including `ENTRY_OVERHEAD`).
  #[inline]
  pub fn size(&self) -> usize {
    self.lhd.size()
  }

  /// Current dynamic maximum byte budget.
  #[inline]
  pub fn max(&self) -> usize {
    self.lhd.max()
  }

  /// Snapshot of eviction counters.
  pub fn evict_stats(&self) -> EvictStats {
    EvictStats {
      evict_cnt: self.evict_cnt.get(),
      evict_byte: self.evict_byte.get(),
    }
  }
}
