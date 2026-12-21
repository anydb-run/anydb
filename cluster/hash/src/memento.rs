//! Deterministic MementoHash consistent hashing engine.
//!
//! References `ref/base/route/consistent_hash/memento/`: starts from Jump
//! consistent hashing over the b-array and tracks removed buckets via a
//! minimal replacement table supporting LIFO restoration.

use ihash::{HashMap, HashMapExt};

use crate::error::{HashErr, HashResult};

const SPLITMIX_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
const JUMP_MULT: u64 = 2_862_933_555_777_941_757;

#[derive(Debug, Clone, Copy)]
struct Entry {
  replacer: u32,
  prev_removed: u32,
}

/// Avalanche finalizer producing well-distributed 64-bit hashes.
#[inline]
fn fmix64(mut x: u64) -> u64 {
  x ^= x >> 30;
  x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
  x ^= x >> 27;
  x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
  x ^ (x >> 31)
}

/// Deterministic seeded 64-bit mix for an integer key.
#[inline]
fn mix_u64(key: u64, seed: u64) -> u64 {
  fmix64(key.wrapping_add(seed.wrapping_mul(SPLITMIX_GAMMA)))
}

/// Deterministic cross-platform seeded 64-bit hash over arbitrary bytes.
pub fn hash64(key: &[u8], seed: u64) -> u64 {
  let mut h = seed.wrapping_add((key.len() as u64).wrapping_mul(SPLITMIX_GAMMA));
  let (chunks, tail) = key.as_chunks::<8>();
  for chunk in chunks {
    let word = u64::from_le_bytes(*chunk);
    h = fmix64(h ^ word.wrapping_mul(SPLITMIX_GAMMA));
  }
  if !tail.is_empty() {
    let mut last = [0u8; 8];
    last[..tail.len()].copy_from_slice(tail);
    let word = u64::from_le_bytes(last);
    h = fmix64(h ^ word.wrapping_mul(0x94D0_49BB_1331_11EB));
  }
  fmix64(h)
}

/// Jump consistent hash mapping `key` into `[0, n_bin)`.
///
/// Precondition: `n_bin >= 1`.
#[inline]
fn jump_hash_unchecked(mut key: u64, n_bin: u32) -> u32 {
  let n = i64::from(n_bin);
  let mut b: i64 = -1;
  let mut j: i64 = 0;
  while j < n {
    b = j;
    key = key.wrapping_mul(JUMP_MULT).wrapping_add(1);
    let denom = ((key >> 33) + 1) as f64;
    j = (((b + 1) as f64) * ((1_i64 << 31) as f64 / denom)) as i64;
  }
  u32::try_from(b.max(0)).unwrap_or(0)
}

/// Jump consistent hash mapping a 64-bit key into `[0, n_bin)`.
pub fn jump_hash(key: u64, n_bin: u32) -> HashResult<u32> {
  if n_bin == 0 {
    return Err(HashErr::InvalidBinCount);
  }
  Ok(jump_hash_unchecked(key, n_bin))
}

/// Maps arbitrary byte `key` into `[0, n_bin)` using deterministic hashing + JumpHash.
pub fn bucket_in(key: &[u8], n_bin: u32) -> HashResult<u32> {
  jump_hash(hash64(key, 0), n_bin)
}

/// MementoHash engine supporting minimal-disruption bucket add and remove.
#[derive(Debug, Clone)]
pub struct MementoHash {
  b_array_size: u32,
  last_removed: u32,
  memento: HashMap<u32, Entry>,
}

impl MementoHash {
  /// Creates a new MementoHash engine with `init_size` active buckets `[0, init_size)`.
  pub fn new(init_size: u32) -> HashResult<Self> {
    if init_size == 0 {
      return Err(HashErr::EmptyRing);
    }
    Ok(Self {
      b_array_size: init_size,
      last_removed: init_size,
      memento: HashMap::new(),
    })
  }

  /// Returns the number of currently active buckets.
  #[inline]
  pub fn active_len(&self) -> u32 {
    let removed = u32::try_from(self.memento.len()).unwrap_or(u32::MAX);
    self.b_array_size.saturating_sub(removed)
  }

  /// Returns the current b-array capacity including removed slots.
  #[inline]
  pub const fn capacity_len(&self) -> u32 {
    self.b_array_size
  }

  /// Returns whether `bucket` is currently active.
  #[inline]
  pub fn is_active(&self, bucket: u32) -> bool {
    bucket < self.b_array_size && !self.memento.contains_key(&bucket)
  }

  /// Restores the most recently removed bucket or expands the b-array by one.
  pub fn add_bucket(&mut self) -> HashResult<u32> {
    let bucket = self.last_removed;
    let next_size = bucket.checked_add(1).ok_or(HashErr::BucketOverflow)?;
    if self.memento.is_empty() {
      self.last_removed = next_size;
      self.b_array_size = self.b_array_size.max(next_size);
      return Ok(bucket);
    }
    if let Some(entry) = self.memento.remove(&bucket) {
      self.last_removed = entry.prev_removed;
    } else {
      self.last_removed = next_size;
    }
    self.b_array_size = self.b_array_size.max(next_size);
    Ok(bucket)
  }

  /// Removes `bucket` from the active set, keeping at least one active bucket.
  pub fn remove_bucket(&mut self, bucket: u32) -> HashResult<()> {
    if !self.is_active(bucket) {
      return Err(HashErr::BucketNotFound(bucket));
    }
    let active = self.active_len();
    if active <= 1 {
      return Err(HashErr::CannotRemoveLastBucket);
    }
    // Fast-path tail shrink when no interior buckets are remembered.
    if self.last_removed == self.b_array_size && bucket == self.b_array_size - 1 {
      self.b_array_size = bucket;
      self.last_removed = bucket;
      return Ok(());
    }
    self.memento.insert(
      bucket,
      Entry {
        replacer: active - 1,
        prev_removed: self.last_removed,
      },
    );
    self.last_removed = bucket;
    Ok(())
  }

  #[inline]
  fn replacer(&self, bucket: u32) -> Option<u32> {
    self.memento.get(&bucket).map(|entry| entry.replacer)
  }

  /// Resolves a 64-bit key to an active bucket index.
  pub fn bucket_u64(&self, key_u64: u64) -> u32 {
    let mut b = jump_hash_unchecked(key_u64, self.b_array_size);
    while let Some(replacer) = self.replacer(b) {
      let h = mix_u64(key_u64, u64::from(b).wrapping_add(1));
      b = u32::try_from(h % u64::from(replacer)).unwrap_or(0);
      while let Some(next_r) = self.replacer(b) {
        if next_r < replacer {
          break;
        }
        b = next_r;
      }
    }
    b
  }

  /// Resolves an arbitrary byte key to an active bucket index.
  pub fn bucket(&self, key: &[u8]) -> u32 {
    let mut b = jump_hash_unchecked(hash64(key, 0), self.b_array_size);
    while let Some(replacer) = self.replacer(b) {
      let h = hash64(key, u64::from(b).wrapping_add(1));
      b = u32::try_from(h % u64::from(replacer)).unwrap_or(0);
      while let Some(next_r) = self.replacer(b) {
        if next_r < replacer {
          break;
        }
        b = next_r;
      }
    }
    b
  }
}
