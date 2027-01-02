use alloc::vec::Vec;
use core::{
  borrow::Borrow,
  hash::{Hash, Hasher},
  iter::FusedIterator,
  mem::replace,
};

use hashbrown::HashTable;
use ihash::IHasher;

use crate::error::Error;

mod mutate;

/// Sentinel index marking an empty FIFO link, cursor, or free-list end.
const NIL: u32 = u32::MAX;
/// Maximum initial allocation before growing on demand.
const INITIAL_CAP: usize = 64;

/// Outcome returned by [`WSieve::insert`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsertOut<K, V> {
  /// Previous `(key, value, weight)` replaced when updating an existing key.
  pub replaced: Option<(K, V, usize)>,
  /// Entries evicted to satisfy `max_entry` and `max_weight`.
  pub evicted_li: Vec<(K, V, usize)>,
}

/// One resident cache entry or one recycled free slot.
#[derive(Debug)]
enum Slot<K, V> {
  /// Occupied slot storing cached hash, key, value, weight, visited flag, and FIFO links.
  Occupied {
    hash: u64,
    key: K,
    value: V,
    weight: usize,
    visited: bool,
    prev: u32,
    next: u32,
  },
  /// Recycled slot linked into the intrusive free list.
  Vacant { next_free: u32 },
}

impl<K, V> Slot<K, V> {
  #[inline]
  fn hash(&self) -> u64 {
    match self {
      Self::Occupied { hash, .. } => *hash,
      Self::Vacant { .. } => 0,
    }
  }

  #[inline]
  fn key(&self) -> Option<&K> {
    match self {
      Self::Occupied { key, .. } => Some(key),
      Self::Vacant { .. } => None,
    }
  }

  #[inline]
  fn value(&self) -> Option<&V> {
    match self {
      Self::Occupied { value, .. } => Some(value),
      Self::Vacant { .. } => None,
    }
  }

  #[inline]
  fn weight(&self) -> usize {
    match self {
      Self::Occupied { weight, .. } => *weight,
      Self::Vacant { .. } => 0,
    }
  }

  #[inline]
  fn link(&self) -> Option<(u32, u32)> {
    match self {
      Self::Occupied { prev, next, .. } => Some((*prev, *next)),
      Self::Vacant { .. } => None,
    }
  }
}

#[inline]
fn hash_of<Q: Hash + ?Sized>(key: &Q) -> u64 {
  let mut hasher = IHasher::new();
  key.hash(&mut hasher);
  hasher.finish()
}

/// Iterator over resident entries from newest to oldest without touching visited flags.
pub struct Iter<'a, K, V> {
  slot_li: &'a [Slot<K, V>],
  cur: u32,
  remaining: usize,
}

impl<'a, K, V> Iterator for Iter<'a, K, V> {
  type Item = (&'a K, &'a V, usize);

  fn next(&mut self) -> Option<Self::Item> {
    if self.cur == NIL {
      return None;
    }
    let Slot::Occupied {
      key,
      value,
      weight,
      next,
      ..
    } = self.slot_li.get(self.cur as usize)?
    else {
      self.cur = NIL;
      self.remaining = 0;
      return None;
    };
    self.cur = *next;
    self.remaining = self.remaining.saturating_sub(1);
    Some((key, value, *weight))
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    (self.remaining, Some(self.remaining))
  }
}

impl<K, V> ExactSizeIterator for Iter<'_, K, V> {}
impl<K, V> FusedIterator for Iter<'_, K, V> {}

/// Dual-limit (entry count + weight) SIEVE eviction cache.
///
/// Strictly maintains `self.len() <= self.max_entry()` and
/// `self.weight() <= self.max_weight()` at all times.
#[derive(Debug)]
pub struct WSieve<K, V> {
  max_entry: usize,
  max_weight: usize,
  weight: usize,
  slot_li: Vec<Slot<K, V>>,
  index: HashTable<u32>,
  /// Most recently inserted slot (FIFO head).
  head: u32,
  /// Oldest inserted slot (FIFO tail).
  tail: u32,
  /// Eviction cursor moving from `tail` toward `head` via `prev`.
  hand: u32,
  /// Head of the recycled slot free list.
  free: u32,
}

impl<K, V> WSieve<K, V> {
  /// Maximum number of resident entries allowed.
  #[inline]
  pub fn max_entry(&self) -> usize {
    self.max_entry
  }

  /// Maximum total weight allowed.
  #[inline]
  pub fn max_weight(&self) -> usize {
    self.max_weight
  }

  /// Current number of resident entries.
  #[inline]
  pub fn len(&self) -> usize {
    self.index.len()
  }

  /// Returns `true` when the cache contains no entries.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.index.is_empty()
  }

  /// Current total weight of resident entries.
  #[inline]
  pub fn weight(&self) -> usize {
    self.weight
  }

  /// Allocated slot arena length (resident plus vacant slots).
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.slot_li.len()
  }

  /// Iterates over resident `(key, value, weight)` entries from newest to oldest.
  #[inline]
  pub fn iter(&self) -> Iter<'_, K, V> {
    Iter {
      slot_li: &self.slot_li,
      cur: self.head,
      remaining: self.index.len(),
    }
  }

  /// Drops all entries and resets internal links and weight.
  pub fn clear(&mut self) {
    self.slot_li.clear();
    self.index.clear();
    self.weight = 0;
    self.head = NIL;
    self.tail = NIL;
    self.hand = NIL;
    self.free = NIL;
  }

  #[inline]
  fn key_at(&self, idx: u32) -> Option<&K> {
    self.slot_li.get(idx as usize).and_then(Slot::key)
  }

  #[inline]
  fn link_at(&self, idx: u32) -> Option<(u32, u32)> {
    self.slot_li.get(idx as usize).and_then(Slot::link)
  }

  /// Inserts `idx` at the FIFO head (newest position).
  fn push_front(&mut self, idx: u32) {
    let next = self.head;
    if let Some(Slot::Occupied {
      prev,
      next: slot_next,
      ..
    }) = self.slot_li.get_mut(idx as usize)
    {
      *prev = NIL;
      *slot_next = next;
    }
    if next == NIL {
      self.tail = idx;
    } else if let Some(Slot::Occupied { prev, .. }) = self.slot_li.get_mut(next as usize) {
      *prev = idx;
    }
    self.head = idx;
  }

  /// Unlinks `idx` from the FIFO queue, moving `hand` forward if it pointed at `idx`.
  fn unlink(&mut self, idx: u32) {
    let Some((prev, next)) = self.link_at(idx) else {
      return;
    };
    if self.hand == idx {
      self.hand = prev;
    }
    if prev == NIL {
      self.head = next;
    } else if let Some(Slot::Occupied {
      next: prev_next, ..
    }) = self.slot_li.get_mut(prev as usize)
    {
      *prev_next = next;
    }
    if next == NIL {
      self.tail = prev;
    } else if let Some(Slot::Occupied {
      prev: next_prev, ..
    }) = self.slot_li.get_mut(next as usize)
    {
      *next_prev = prev;
    }
    if let Some(Slot::Occupied { prev, next, .. }) = self.slot_li.get_mut(idx as usize) {
      *prev = NIL;
      *next = NIL;
    }
  }

  fn alloc_slot(&mut self) -> Result<u32, Error> {
    if self.free != NIL {
      let idx = self.free;
      self.free = match self.slot_li.get(idx as usize) {
        Some(Slot::Vacant { next_free }) => *next_free,
        _ => NIL,
      };
      return Ok(idx);
    }
    let idx = u32::try_from(self.slot_li.len()).map_err(|_| Error::CapacityOverflow)?;
    if idx == NIL {
      return Err(Error::CapacityOverflow);
    }
    self.slot_li.push(Slot::Vacant { next_free: NIL });
    Ok(idx)
  }

  fn release_slot(&mut self, idx: u32) {
    let next_free = self.free;
    if let Some(dst) = self.slot_li.get_mut(idx as usize) {
      *dst = Slot::Vacant { next_free };
    }
    self.free = idx;
  }

  fn take_occupied(&mut self, idx: u32) -> Option<(K, V, usize)> {
    let stored = self.slot_li.get_mut(idx as usize)?;
    match replace(stored, Slot::Vacant { next_free: NIL }) {
      Slot::Occupied {
        key, value, weight, ..
      } => Some((key, value, weight)),
      Slot::Vacant { .. } => None,
    }
  }
}

impl<K, V> WSieve<K, V>
where
  K: Hash + Eq,
{
  /// Creates a new cache bounded by `max_entry` and `max_weight`.
  ///
  /// Rejects zero limits and `max_entry > u32::MAX as usize`.
  pub fn try_new(max_entry: usize, max_weight: usize) -> Result<Self, Error> {
    if max_entry == 0 || max_weight == 0 {
      return Err(Error::ZeroLimit);
    }
    if max_entry > NIL as usize {
      return Err(Error::CapacityOverflow);
    }
    let initial = max_entry.min(INITIAL_CAP);
    Ok(Self {
      max_entry,
      max_weight,
      weight: 0,
      slot_li: Vec::with_capacity(initial),
      index: HashTable::with_capacity(initial),
      head: NIL,
      tail: NIL,
      hand: NIL,
      free: NIL,
    })
  }

  /// Builds an entry-bounded cache with `max_weight = usize::MAX`.
  fn with_entry_cap(max_entry: usize) -> Self {
    let initial = max_entry.min(INITIAL_CAP);
    Self {
      max_entry,
      max_weight: usize::MAX,
      weight: 0,
      slot_li: Vec::with_capacity(initial),
      index: HashTable::with_capacity(initial),
      head: NIL,
      tail: NIL,
      hand: NIL,
      free: NIL,
    }
  }

  /// Creates an entry-bounded cache whose capacity is validated at compile time.
  #[must_use]
  pub fn with_const_cap<const CAP: usize>() -> Self {
    const {
      assert!(
        CAP > 0 && CAP <= NIL as usize,
        "WSieve capacity out of range"
      );
    }
    Self::with_entry_cap(CAP)
  }

  /// Creates an entry-bounded cache clamping `cap` into `[1, u32::MAX - 1]`.
  #[must_use]
  pub fn with_capacity_clamped(cap: usize) -> Self {
    Self::with_entry_cap(cap.clamp(1, NIL as usize))
  }

  #[inline]
  fn find<Q>(&self, key: &Q) -> Option<u32>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let hash = hash_of(key);
    self
      .index
      .find(hash, |&idx| {
        self
          .key_at(idx)
          .is_some_and(|stored| stored.borrow() == key)
      })
      .copied()
  }

  /// Looks up a key, marks it visited on hit, and returns a shared reference to its value.
  #[inline]
  pub fn get<Q>(&mut self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let idx = self.find(key)?;
    match self.slot_li.get_mut(idx as usize)? {
      Slot::Occupied { value, visited, .. } => {
        *visited = true;
        Some(value)
      }
      Slot::Vacant { .. } => None,
    }
  }

  /// Looks up a key, marks it visited on hit, and returns a mutable reference to its value.
  #[inline]
  pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let idx = self.find(key)?;
    match self.slot_li.get_mut(idx as usize)? {
      Slot::Occupied { value, visited, .. } => {
        *visited = true;
        Some(value)
      }
      Slot::Vacant { .. } => None,
    }
  }

  /// Looks up a key without modifying its visited flag.
  #[inline]
  pub fn peek<Q>(&self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let idx = self.find(key)?;
    self.slot_li.get(idx as usize).and_then(Slot::value)
  }

  /// Borrows a resident value mutably without marking it visited.
  #[inline]
  pub fn peek_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let idx = self.find(key)?;
    match self.slot_li.get_mut(idx as usize)? {
      Slot::Occupied { value, .. } => Some(value),
      Slot::Vacant { .. } => None,
    }
  }

  /// Returns `true` if `key` is resident without modifying its visited flag.
  #[inline]
  pub fn contains<Q>(&self, key: &Q) -> bool
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    self.find(key).is_some()
  }

  /// Hashes `key` using the cache's internal hasher for borrowed probing via [`Self::probe_hashed`]
  /// or [`Self::touch_hashed`].
  #[inline]
  pub fn hash_key<Q: Hash + ?Sized>(key: &Q) -> u64 {
    hash_of(key)
  }

  /// Probes one resident entry by a precomputed `hash` and key predicate without updating
  /// `visited`, then passes its value to `visit`.
  pub fn probe_hashed<R>(
    &self,
    hash: u64,
    mut eq: impl FnMut(&K) -> bool,
    visit: impl FnOnce(&V) -> R,
  ) -> Option<R> {
    let idx = self
      .index
      .find(hash, |&idx| self.key_at(idx).is_some_and(&mut eq))
      .copied()?;
    self
      .slot_li
      .get(idx as usize)
      .and_then(Slot::value)
      .map(visit)
  }

  /// Probes one resident entry by a precomputed `hash` and key predicate, marks it visited on hit,
  /// and passes its value to `visit`.
  pub fn touch_hashed<R>(
    &mut self,
    hash: u64,
    mut eq: impl FnMut(&K) -> bool,
    visit: impl FnOnce(&V) -> R,
  ) -> Option<R> {
    let idx = self
      .index
      .find(hash, |&idx| self.key_at(idx).is_some_and(&mut eq))
      .copied()?;
    match self.slot_li.get_mut(idx as usize)? {
      Slot::Occupied { value, visited, .. } => {
        *visited = true;
        Some(visit(value))
      }
      Slot::Vacant { .. } => None,
    }
  }

  /// Probes one resident entry by a precomputed `hash` and key predicate, marks it visited on hit,
  /// and passes a mutable reference to its value to `visit`.
  pub fn touch_hashed_mut<R>(
    &mut self,
    hash: u64,
    mut eq: impl FnMut(&K) -> bool,
    visit: impl FnOnce(&mut V) -> R,
  ) -> Option<R> {
    let idx = self
      .index
      .find(hash, |&idx| self.key_at(idx).is_some_and(&mut eq))
      .copied()?;
    match self.slot_li.get_mut(idx as usize)? {
      Slot::Occupied { value, visited, .. } => {
        *visited = true;
        Some(visit(value))
      }
      Slot::Vacant { .. } => None,
    }
  }
}
