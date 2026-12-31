//! Single-core per-key asynchronous FIFO gate.
//!
//! Slots are created on first use and removed as soon as the last guard for a
//! key drops, so the tracked-key table only holds keys with in-flight work.

use alloc::{collections::BTreeMap, rc::Rc, vec::Vec};
use core::{
  cell::{Cell, RefCell},
  future::Future,
  hash::{Hash, Hasher},
};

use crate::{Mutex, MutexGuard};

/// One key bucket entry: the stored key and its live slot.
type KeyBucket<K> = Vec<(K, Rc<KeySlot>)>;

/// Key table split into hash buckets so a collision only scans its own bucket.
struct KeyMap<K> {
  buckets: BTreeMap<u64, KeyBucket<K>>,
  len: usize,
}

impl<K> KeyMap<K> {
  /// Creates an empty key table.
  #[inline]
  fn new() -> Self {
    Self {
      buckets: BTreeMap::new(),
      len: 0,
    }
  }
}

/// Deterministic FNV-1a hasher used only to bucket the key table.
struct KeyHasher(u64);

impl Default for KeyHasher {
  #[inline]
  fn default() -> Self {
    Self(0xcbf2_9ce4_8422_2325)
  }
}

impl Hasher for KeyHasher {
  #[inline]
  fn finish(&self) -> u64 {
    self.0
  }

  fn write(&mut self, bytes: &[u8]) {
    let mut hash = self.0;
    for &byte in bytes {
      hash ^= u64::from(byte);
      hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    self.0 = hash;
  }
}

/// Computes the bucket hash of one key.
#[inline]
fn hash_key<K: Hash>(key: &K) -> u64 {
  let mut hasher = KeyHasher::default();
  key.hash(&mut hasher);
  hasher.finish()
}

/// One per-key mutex slot tracked by [`KeyGate`].
struct KeySlot {
  mutex: Mutex<()>,
  used: Cell<bool>,
}

/// Guard keeping a per-key slot alive while an operation waits for its turn.
pub struct KeySlotGuard<K: Eq + Hash + Clone = Rc<str>> {
  map: Rc<RefCell<KeyMap<K>>>,
  key: K,
  slot: Rc<KeySlot>,
}

impl<K: Eq + Hash + Clone> KeySlotGuard<K> {
  /// Acquires the per-key FIFO mutex and returns `(guard, reused)` where
  /// `reused` reports whether a previous operation already acquired this slot.
  #[inline]
  pub async fn lock(&self) -> (MutexGuard<'_, ()>, bool) {
    let guard = self.slot.mutex.lock().await;
    let reused = self.slot.used.replace(true);
    (guard, reused)
  }
}

impl<K: Eq + Hash + Clone> Drop for KeySlotGuard<K> {
  fn drop(&mut self) {
    let hash = hash_key(&self.key);
    let mut map = self.map.borrow_mut();
    let mut removed = false;
    let mut drop_bucket = false;
    {
      let Some(bucket) = map.buckets.get_mut(&hash) else {
        return;
      };
      let Some(pos) = bucket.iter().position(|(key, _)| key == &self.key) else {
        return;
      };
      if Rc::strong_count(&self.slot) == 2 && Rc::ptr_eq(&bucket[pos].1, &self.slot) {
        bucket.remove(pos);
        removed = true;
        drop_bucket = bucket.is_empty();
      }
    }
    if removed {
      map.len = map.len.saturating_sub(1);
    }
    if drop_bucket {
      map.buckets.remove(&hash);
    }
  }
}

/// Per-key `!Send` asynchronous FIFO gate backed by [`Mutex`].
///
/// The default key type stays `Rc<str>`; any `Eq + Hash + Clone` key works.
pub struct KeyGate<K: Eq + Hash + Clone = Rc<str>> {
  map: Rc<RefCell<KeyMap<K>>>,
}

impl<K: Eq + Hash + Clone> Clone for KeyGate<K> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      map: Rc::clone(&self.map),
    }
  }
}

impl<K: Eq + Hash + Clone> Default for KeyGate<K> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<K: Eq + Hash + Clone> KeyGate<K> {
  /// Creates an empty per-key gate.
  #[inline]
  pub fn new() -> Self {
    Self {
      map: Rc::new(RefCell::new(KeyMap::new())),
    }
  }

  /// Number of keys currently retained in the gate table.
  #[inline]
  pub fn len(&self) -> usize {
    self.map.borrow().len
  }

  /// Whether no key is currently retained in the gate table.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.map.borrow().len == 0
  }

  /// Returns `(tracked_key_cnt, queued_waiter_cnt)`.
  pub fn stats(&self) -> (usize, usize) {
    let map = self.map.borrow();
    let mut waiter_cnt: usize = 0;
    for bucket in map.buckets.values() {
      for (_, slot) in bucket {
        waiter_cnt += Rc::strong_count(slot).saturating_sub(2);
      }
    }
    (map.len, waiter_cnt)
  }

  /// Returns a guard for `key`, allocating a slot when none is active.
  pub fn slot(&self, key: K) -> KeySlotGuard<K> {
    let hash = hash_key(&key);
    let existing = {
      let map = self.map.borrow();
      map.buckets.get(&hash).and_then(|bucket| {
        bucket
          .iter()
          .find(|(stored, _)| stored == &key)
          .map(|(_, slot)| Rc::clone(slot))
      })
    };
    let guard_slot = if let Some(slot) = existing {
      slot
    } else {
      let mut map = self.map.borrow_mut();
      let created = Rc::new(KeySlot {
        mutex: Mutex::new(()),
        used: Cell::new(false),
      });
      map.len += 1;
      map
        .buckets
        .entry(hash)
        .or_default()
        .push((key.clone(), Rc::clone(&created)));
      created
    };
    KeySlotGuard {
      map: Rc::clone(&self.map),
      key,
      slot: guard_slot,
    }
  }

  /// Runs `f` while holding the per-key FIFO mutex.
  pub async fn with_lock<R>(&self, key: K, f: impl Future<Output = R>) -> R {
    let slot = self.slot(key);
    let (_guard, _) = slot.lock().await;
    f.await
  }
}
