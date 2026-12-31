//! LHD (Least Hit Density) cache for variable-sized entries.
//!
//! Based on Beckmann et al., "LHD: Improving Cache Hit Rate by Maximizing Hit
//! Density" (NSDI 2018). Entries are grouped into age classes; each class
//! estimates hit density from a decaying window, and eviction samples a small
//! candidate set to remove the entry with the lowest expected hits per byte.

use std::{
  borrow::Borrow,
  hash::{BuildHasher, Hash},
  iter::repeat,
};

use fastrand::Rng;
use hashbrown::HashTable;
use ihash::IBuildHasher;

use crate::{NoOnRm, OnRm, SizeLru};

/// Eviction candidate sample count.
const SAMPLE_N: usize = 256;

/// Number of recency classes derived from the last two access ages.
///
/// Accessed entries have `last_age + prev_age <= 2 * (MAX_AGE - 1) = 8190`,
/// so the logarithmic mapping below uses classes 0..=12; class 13 is reserved
/// for age zero.
const AGE_BITS: u32 = (2 * (MAX_AGE - 1)).ilog2() + 1;
const AGE_CLASS_N: usize = AGE_BITS as usize + 1;

/// Maximum age bucket index stored in `u16`.
const MAX_AGE: usize = 4096;

/// Per-entry fixed overhead accounted in the cache budget, in bytes.
pub const ENTRY_OVERHEAD: u32 = 96;

/// EWMA decay applied to bucket counters on reconfiguration.
const DECAY: f32 = 0.9;

/// Reconfiguration interval in cache operations.
const RECONFIG: u64 = 1 << 15;

/// Entry count per age-shift step.
const AGE_DIVISOR: f32 = 40.96;

/// Initial age coarsening shift before the first reconfiguration.
const INIT_SHIFT: u32 = 6;

/// Upper bound for the adaptive age shift.
const MAX_SHIFT: u32 = 20;
const MAX_OPT: u32 = 1 << MAX_SHIFT;

/// Epsilon avoids division by zero.
const EPSILON: f32 = 1e-9;

/// Hot metadata for eviction sampling, stored separately from payloads.
#[derive(Clone, Copy)]
#[repr(C)]
struct Meta {
  ts: u64,
  size: u32,
  last_age: u16,
  class: u16,
}

impl Meta {
  #[inline(always)]
  fn age(&self, now: u64, shift: u32) -> usize {
    (now.wrapping_sub(self.ts) >> shift).min((MAX_AGE - 1) as u64) as usize
  }
}

/// Cold payload.
struct Payload<K, V> {
  hash: u64,
  key: K,
  val: V,
}

// All classes share the same cold-start prior until the first decay.
static PRIOR: [f32; MAX_AGE] = {
  let mut prior = [0.0; MAX_AGE];
  let mut i = 0;
  while i < MAX_AGE {
    prior[i] = 1.0 / (i + 1) as f32;
    i += 1;
  }
  prior
};

type Bucket = [f32; MAX_AGE];

#[derive(Default)]
struct Stat {
  hit: Option<Box<Bucket>>,
  evict: Option<Box<Bucket>>,
  density: Option<Box<Bucket>>,
}

impl Stat {
  #[inline]
  fn record(counter: &mut Option<Box<Bucket>>, age: usize) {
    counter.get_or_insert_with(|| Box::new([0.0; MAX_AGE]))[age] += 1.0;
  }

  #[cold]
  fn decay(&mut self) {
    // Without hits every density is zero, even if evictions were recorded.
    let Some(hit) = &mut self.hit else {
      if let Some(evict) = &mut self.evict {
        for e in evict.iter_mut() {
          *e *= DECAY;
        }
      }
      return;
    };
    let density = self.density.get_or_insert_with(|| Box::new([0.0; MAX_AGE]));
    if let Some(evict) = &mut self.evict {
      Self::refresh(
        hit,
        density,
        evict.iter_mut().rev().map(|e| {
          *e *= DECAY;
          *e
        }),
      );
    } else {
      // Read-only classes need neither storage nor loads for eviction counts.
      Self::refresh(hit, density, repeat(0.0));
    }
  }

  fn refresh(hit: &mut Bucket, density: &mut Bucket, eviction: impl Iterator<Item = f32>) {
    let (mut event, mut hit_sum, mut life) = (0.0, 0.0, 0.0);
    for ((d, h), e) in density.iter_mut().zip(hit).rev().zip(eviction) {
      *h *= DECAY;
      hit_sum += *h;
      event += *h + e;
      life += event;
      *d = hit_sum / (life + EPSILON);
    }
  }
}

/// LHD cache with bounded-size eviction and an optional removal callback.
#[must_use]
pub struct Lhd<K, V, F = NoOnRm> {
  // Hot metadata stays contiguous for sampling locality.
  meta_li: Vec<Meta>,
  // Payloads stay out of the sampling path.
  payload_li: Vec<Payload<K, V>>,
  // Key index stores hashes and slot positions without duplicating keys.
  index: HashTable<usize>,
  build: IBuildHasher,
  stat_li: [Stat; AGE_CLASS_N],
  total: usize,
  max: usize,
  ts: u64,
  shift: u32,
  rng: Rng,
  on_rm: Option<F>,
}

impl<K, V> Lhd<K, V, NoOnRm> {
  /// Creates an empty cache with a byte budget of `max`.
  #[inline]
  pub fn new(max: usize) -> Self {
    Self::with_on_rm(max, NoOnRm)
  }
}

impl<K, V, F> Lhd<K, V, F> {
  /// Creates an empty cache with an explicit removal callback.
  #[inline]
  pub fn with_on_rm(max: usize, on_rm: F) -> Self {
    Self {
      meta_li: Vec::new(),
      payload_li: Vec::new(),
      index: HashTable::new(),
      build: IBuildHasher::new(),
      stat_li: Default::default(),
      total: 0,
      max,
      ts: 0,
      shift: INIT_SHIFT,
      rng: Rng::new(),
      on_rm: Some(on_rm),
    }
  }

  /// Peeks at a value without updating hit statistics.
  #[inline]
  pub fn peek<Q>(&self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let idx = self.lookup(self.build.hash_one(key), key)?;
    Some(&self.payload_li[idx].val)
  }

  #[inline]
  fn lookup<Q>(&self, hash: u64, key: &Q) -> Option<usize>
  where
    K: Borrow<Q>,
    Q: Eq + ?Sized,
  {
    let payload_li = &self.payload_li;
    self
      .index
      .find(hash, |&i| payload_li[i].key.borrow() == key)
      .copied()
  }

  /// Total bytes currently accounted, including per-entry overhead.
  #[inline]
  pub fn size(&self) -> usize {
    self.total
  }

  /// Current maximum byte budget.
  #[inline]
  pub fn max(&self) -> usize {
    self.max
  }

  /// Number of entries in the cache.
  #[inline]
  pub fn len(&self) -> usize {
    self.meta_li.len()
  }

  /// Returns `true` when the cache holds no entries.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.meta_li.is_empty()
  }

  #[inline(always)]
  fn class_id(age: u16) -> u16 {
    // The sum fits in AGE_BITS. Zero naturally maps to the last class.
    (age.leading_zeros() - (u16::BITS - AGE_BITS)) as u16
  }

  #[inline(always)]
  fn density_size(&self, idx: usize) -> (f32, f32) {
    let meta = &self.meta_li[idx];
    let age = meta.age(self.ts, self.shift);
    let density = if self.ts < RECONFIG {
      PRIOR[age]
    } else {
      self.stat_li[meta.class as usize]
        .density
        .as_ref()
        .map_or(0.0, |d| d[age])
    };
    (density, meta.size as f32 + ENTRY_OVERHEAD as f32)
  }

  #[inline(always)]
  fn tick(&mut self) {
    self.ts = self.ts.wrapping_add(1);
    if self.ts.is_multiple_of(RECONFIG) {
      self.reconfig();
    }
  }

  #[cold]
  fn reconfig(&mut self) {
    for stat in &mut self.stat_li {
      stat.decay();
    }
    let n = self.meta_li.len();
    if n > 0 {
      let opt = ((n as f32) / AGE_DIVISOR) as u32;
      let opt = opt.min(MAX_OPT);
      self.shift = if opt <= 1 {
        0
      } else {
        opt.next_power_of_two().trailing_zeros()
      };
    }
  }
}

impl<K: Hash + Eq, V, F> Lhd<K, V, F> {
  #[inline]
  fn remove_at(&mut self, idx: usize) -> Meta {
    let hash = self.payload_li[idx].hash;
    let last = self.payload_li.len().saturating_sub(1);
    if let Ok(entry) = self.index.find_entry(hash, |&i| i == idx) {
      entry.remove();
    }
    let meta = self.meta_li.swap_remove(idx);
    let removed = self.payload_li.swap_remove(idx);
    if idx < last {
      let moved_hash = self.payload_li[idx].hash;
      if let Some(moved) = self.index.find_mut(moved_hash, |&i| i == last) {
        *moved = idx;
      }
    }
    // Restore all invariants before user-defined destructors run.
    self.total = self
      .total
      .saturating_sub(meta.size as usize + ENTRY_OVERHEAD as usize);
    drop(removed);
    meta
  }

  #[inline]
  fn remove_entry(&mut self, idx: usize, record_evict: bool)
  where
    F: OnRm<K, Self>,
  {
    if let Some(mut on_rm) = self.on_rm.take() {
      on_rm.call(&self.payload_li[idx].key, self);
      self.on_rm = Some(on_rm);
    }
    let meta = self.remove_at(idx);
    if record_evict {
      let age = meta.age(self.ts, self.shift);
      Stat::record(&mut self.stat_li[meta.class as usize].evict, age);
    }
  }

  /// Gets a value and records an access in the LHD statistics.
  #[inline]
  pub fn get<Q>(&mut self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    self.tick();
    let idx = self.lookup(self.build.hash_one(key), key)?;
    let meta = &mut self.meta_li[idx];
    let age = meta.age(self.ts, self.shift);
    Stat::record(&mut self.stat_li[meta.class as usize].hit, age);
    meta.class = Self::class_id(meta.last_age + age as u16);
    meta.last_age = age as u16;
    meta.ts = self.ts;
    Some(&self.payload_li[idx].val)
  }

  /// Inserts or updates an entry with an explicit payload size in bytes.
  ///
  /// Entries whose total size exceeds the configured budget are not stored.
  #[inline]
  pub fn set(&mut self, key: K, val: V, size: u32)
  where
    F: OnRm<K, Self>,
  {
    self.tick();
    let hash = self.build.hash_one(&key);
    let found = self.lookup(hash, &key);
    // Subtract from the budget so neither a full-width payload nor the total can wrap.
    let Some(limit) = self
      .max
      .checked_sub(size as usize)
      .and_then(|v| v.checked_sub(ENTRY_OVERHEAD as usize))
    else {
      if let Some(idx) = found {
        self.remove_entry(idx, true);
      }
      return;
    };
    let charge = size as usize + ENTRY_OVERHEAD as usize;
    if let Some(idx) = found {
      let meta = &mut self.meta_li[idx];
      let other = self.total - (meta.size as usize + ENTRY_OVERHEAD as usize);
      if other <= limit {
        meta.size = size;
        meta.ts = self.ts;
        self.total = other + charge;
        self.payload_li[idx].val = val;
        return;
      }
      // Keep the updated entry out of the candidate set during eviction.
      self.remove_at(idx);
    }
    while self.total > limit {
      self.evict();
    }
    let idx = self.meta_li.len();
    // Reserve storage before publishing the new slot index into the table.
    self.meta_li.reserve(1);
    self.payload_li.reserve(1);
    let payload_li = &self.payload_li;
    self.index.insert_unique(hash, idx, |&i| payload_li[i].hash);
    self.meta_li.push(Meta {
      ts: self.ts,
      size,
      last_age: 0,
      class: 0,
    });
    self.payload_li.push(Payload { hash, key, val });
    self.total += charge;
  }

  /// Removes an entry, invoking the removal callback before the removal.
  #[inline]
  pub fn rm<Q>(&mut self, key: &Q)
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
    F: OnRm<K, Self>,
  {
    self.tick();
    if let Some(idx) = self.lookup(self.build.hash_one(key), key) {
      self.remove_entry(idx, false);
    }
  }

  /// Updates the byte budget, immediately evicting lowest-density entries when shrinking.
  #[inline]
  pub fn set_max(&mut self, max: usize)
  where
    F: OnRm<K, Self>,
  {
    self.max = max.max(1);
    while self.total > self.max && !self.meta_li.is_empty() {
      self.evict();
    }
  }

  #[inline]
  fn evict(&mut self)
  where
    F: OnRm<K, Self>,
  {
    let n = self.meta_li.len();
    let mut victim = if n <= SAMPLE_N {
      0
    } else {
      self.rng.usize(0..n)
    };
    let (mut min_d, mut min_s) = self.density_size(victim);
    for i in 1..n.min(SAMPLE_N) {
      // Densities are nonnegative and ties retain the first candidate.
      if min_d == 0.0 {
        break;
      }
      let idx = if n <= SAMPLE_N {
        i
      } else {
        self.rng.usize(0..n)
      };
      let (d, s) = self.density_size(idx);
      if d * min_s < min_d * s {
        victim = idx;
        (min_d, min_s) = (d, s);
      }
    }
    self.remove_entry(victim, true);
  }
}

impl<K: Hash + Eq, V, F: OnRm<K, Lhd<K, V, F>>> SizeLru<K, V> for Lhd<K, V, F> {
  #[inline]
  fn get<Q>(&mut self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    Lhd::get(self, key)
  }

  #[inline]
  fn peek<Q>(&self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    Lhd::peek(self, key)
  }

  #[inline]
  fn set(&mut self, key: K, val: V, size: u32) {
    Lhd::set(self, key, val, size);
  }

  #[inline]
  fn rm<Q>(&mut self, key: &Q)
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    Lhd::rm(self, key);
  }

  #[inline]
  fn size(&self) -> usize {
    self.total
  }

  #[inline]
  fn max(&self) -> usize {
    self.max
  }

  #[inline]
  fn set_max(&mut self, max: usize) {
    Lhd::set_max(self, max);
  }

  #[inline]
  fn len(&self) -> usize {
    self.meta_li.len()
  }

  #[inline]
  fn is_empty(&self) -> bool {
    self.meta_li.is_empty()
  }
}
