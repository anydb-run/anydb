//! Zero-copy borrowed view over an owned `PtrMph` or serialized wire bytes.

use core::fmt;

use eliasfano::EliasFanoRef;
use ihash::hash64;

use crate::{
  codec::validate_and_parse,
  error::Error,
  hash::{BucketFn, mix64, slot_of},
  simd::{self, prefetch_pilot},
};

/// Default prefetch lookahead window for batched lookups (`index_batch`).
pub const DEFAULT_BATCH_WINDOW: usize = 16;
/// Default prefetch lookahead depth for streaming lookups (`index_stream`).
pub const DEFAULT_STREAM_WINDOW: usize = 32;

/// Zero-copy borrowed view over a serialized or owned PtrHash table.
#[derive(Clone, Copy)]
pub struct PtrMphRef<'a> {
  pub(crate) len: usize,
  pub(crate) slot_count: u64,
  pub(crate) seed: u64,
  pub(crate) bucket_fn: BucketFn,
  pub(crate) pilot_li: &'a [u8],
  pub(crate) remap: EliasFanoRef<'a>,
}

impl<'a> PtrMphRef<'a> {
  /// Strictly validates and borrows a view directly over serialized wire bytes.
  pub fn from_bytes(buf: &'a [u8]) -> Result<Self, Error> {
    let parsed = validate_and_parse(buf)?;
    Ok(Self {
      len: parsed.len,
      slot_count: parsed.slot_count as u64,
      seed: parsed.seed,
      bucket_fn: BucketFn::new(parsed.bucket_count as u64),
      pilot_li: parsed.pilot_li,
      remap: parsed.remap,
    })
  }

  /// Returns the number of indexed keys.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` if the table contains no keys.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Maps a pre-hashed 64-bit key to its slot index in `0..len` (or `0` when empty).
  #[inline]
  pub fn index_hash(&self, hash: u64) -> usize {
    if self.len <= 1 {
      return 0;
    }
    let h = mix64(hash ^ self.seed);
    let bucket = self.bucket_fn.bucket(h);
    let pilot = self.pilot_li[bucket];
    let slot = slot_of(h, pilot, self.slot_count);
    self.remap_slot(slot)
  }

  /// Hashes `key` with `ihash::hash64` and maps it to its slot index in `0..len`.
  #[inline]
  pub fn index_key(&self, key: &[u8]) -> usize {
    self.index_hash(hash64(key))
  }

  /// Maps the common prefix of `hash_li` and `out` using SIMD batch mixing and a 16-key prefetch pipeline.
  #[inline]
  pub fn index_batch(&self, hash_li: &[u64], out: &mut [usize]) {
    self.index_batch_window::<DEFAULT_BATCH_WINDOW>(hash_li, out);
  }

  /// Maps the common prefix of `hash_li` and `out` with a configurable `W`-key software prefetch window.
  pub fn index_batch_window<const W: usize>(&self, hash_li: &[u64], out: &mut [usize]) {
    let count = hash_li.len().min(out.len());
    if self.len <= 1 {
      out[..count].fill(0);
      return;
    }
    if W == 0 {
      for (&hash, dst) in hash_li[..count].iter().zip(out[..count].iter_mut()) {
        *dst = self.index_hash(hash);
      }
      return;
    }
    simd::index_batch_window::<W>(self, &hash_li[..count], &mut out[..count]);
  }

  /// Streams slot indices for `hash_li` through a 32-key software prefetch ring buffer without heap allocation.
  #[inline]
  pub fn index_stream<I>(
    &self,
    hash_li: I,
  ) -> HashIndexStream<'a, I::IntoIter, DEFAULT_STREAM_WINDOW>
  where
    I: IntoIterator<Item = u64>,
  {
    self.index_stream_window::<DEFAULT_STREAM_WINDOW, I>(hash_li)
  }

  /// Streams slot indices for `hash_li` through a `W`-key software prefetch ring buffer without heap allocation.
  #[inline]
  pub fn index_stream_window<const W: usize, I>(
    &self,
    hash_li: I,
  ) -> HashIndexStream<'a, I::IntoIter, W>
  where
    I: IntoIterator<Item = u64>,
  {
    HashIndexStream::new(*self, hash_li.into_iter())
  }

  #[inline(always)]
  pub(crate) fn remap_slot(&self, slot: usize) -> usize {
    if slot < self.len {
      slot
    } else {
      // `validate_and_parse` enforces every `remap` entry is strictly `< self.len`.
      // Trailing unused overflow slots beyond `remap.len()` map safely to slot `0`.
      self
        .remap
        .get(slot - self.len)
        .map_or(0, |idx| idx as usize)
    }
  }
}

/// Zero-allocation streaming iterator resolving pre-hashed keys with a `W`-entry prefetch lookahead.
pub struct HashIndexStream<'a, I, const W: usize> {
  table: PtrMphRef<'a>,
  hashes: I,
  next_hashes: [u64; W],
  next_buckets: [usize; W],
  head: usize,
  filled: usize,
}

impl<'a, I: Iterator<Item = u64>, const W: usize> HashIndexStream<'a, I, W> {
  fn new(table: PtrMphRef<'a>, mut hashes: I) -> Self {
    let mut next_hashes = [0u64; W];
    let mut next_buckets = [0usize; W];
    let mut filled = 0usize;
    if table.len > 1 && W > 0 {
      while filled < W {
        let Some(raw) = hashes.next() else {
          break;
        };
        let h = mix64(raw ^ table.seed);
        let b = table.bucket_fn.bucket(h);
        prefetch_pilot(table.pilot_li, b);
        next_hashes[filled] = h;
        next_buckets[filled] = b;
        filled += 1;
      }
    }
    Self {
      table,
      hashes,
      next_hashes,
      next_buckets,
      head: 0,
      filled,
    }
  }

  #[inline(always)]
  fn resolve_in(table: PtrMphRef<'a>, h: u64, bucket: usize) -> usize {
    let pilot = table.pilot_li[bucket];
    let slot = slot_of(h, pilot, table.slot_count);
    table.remap_slot(slot)
  }

  #[inline(always)]
  fn resolve(&self, h: u64, bucket: usize) -> usize {
    Self::resolve_in(self.table, h, bucket)
  }

  #[inline(always)]
  fn advance_head(head: usize) -> usize {
    let next = head + 1;
    if next == W { 0 } else { next }
  }
}

impl<I: Iterator<Item = u64>, const W: usize> Iterator for HashIndexStream<'_, I, W> {
  type Item = usize;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.table.len <= 1 {
      return self.hashes.next().map(|_| 0);
    }
    if W == 0 {
      return self.hashes.next().map(|raw| self.table.index_hash(raw));
    }
    if self.filled == 0 {
      return None;
    }
    let cur_h = self.next_hashes[self.head];
    let cur_b = self.next_buckets[self.head];
    if let Some(raw) = self.hashes.next() {
      let next_h = mix64(raw ^ self.table.seed);
      let next_b = self.table.bucket_fn.bucket(next_h);
      prefetch_pilot(self.table.pilot_li, next_b);
      self.next_hashes[self.head] = next_h;
      self.next_buckets[self.head] = next_b;
    } else {
      self.filled -= 1;
    }
    self.head = Self::advance_head(self.head);
    Some(self.resolve(cur_h, cur_b))
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    let (lo, hi) = self.hashes.size_hint();
    if self.table.len <= 1 || W == 0 {
      return (lo, hi);
    }
    (
      lo.saturating_add(self.filled),
      hi.and_then(|upper| upper.checked_add(self.filled)),
    )
  }

  #[inline]
  fn fold<B, F>(self, init: B, mut f: F) -> B
  where
    Self: Sized,
    F: FnMut(B, Self::Item) -> B,
  {
    let Self {
      table,
      hashes,
      mut next_hashes,
      mut next_buckets,
      mut head,
      filled,
    } = self;
    if table.len <= 1 {
      return hashes.fold(init, |acc, _| f(acc, 0));
    }
    if W == 0 {
      return hashes.fold(init, |acc, raw| f(acc, table.index_hash(raw)));
    }
    let mut acc = if filled == W {
      hashes.fold(init, |acc, raw| {
        let cur_h = next_hashes[head];
        let cur_b = next_buckets[head];
        let next_h = mix64(raw ^ table.seed);
        let next_b = table.bucket_fn.bucket(next_h);
        prefetch_pilot(table.pilot_li, next_b);
        next_hashes[head] = next_h;
        next_buckets[head] = next_b;
        head = Self::advance_head(head);
        f(acc, Self::resolve_in(table, cur_h, cur_b))
      })
    } else {
      init
    };
    for _ in 0..filled {
      let cur_h = next_hashes[head];
      let cur_b = next_buckets[head];
      head = Self::advance_head(head);
      acc = f(acc, Self::resolve_in(table, cur_h, cur_b));
    }
    acc
  }
}

impl fmt::Debug for PtrMphRef<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PtrMphRef")
      .field("len", &self.len)
      .field("slot_count", &self.slot_count)
      .field("bucket_count", &self.pilot_li.len())
      .finish()
  }
}
