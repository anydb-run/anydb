//! Compact prefix-range digest.
//!
//! A Grafite/Memento-inspired summary that answers "may this SST hold a key in
//! `[lo, hi)`?" without touching the index or data pages. The builder inserts,
//! for every key, its prefixes at power-of-two lengths `1, 2, 4, ...` up to
//! `max_len` into one cache-line Bloom filter. A query needs only one probe per
//! candidate prefix, because the largest power-of-two prefix length `t` of a
//! query prefix `P` is enough: any key starting with `P` also starts with
//! `P[..t]`, which was inserted.
//!
//! Arbitrary closed-open ranges are decomposed into a bounded set of trie
//! prefixes. Every key in the range starts with one of them, so the answer is
//! conservative: false means empty, true may be a false positive. This is the
//! usual range-filter contract.

use alloc::vec::Vec;
use core::cmp::Ordering;

use crate::{
  Error, Result,
  fast_bloom::{FastLocalBloom, FastLocalBloomRef, LocalDesc},
};

/// Default longest prefix considered by a range digest.
pub const DEFAULT_MAX_LEN: u8 = 8;
/// Bound on trie nodes visited by one range probe.
const COVER_BUDGET: usize = 2048;

/// Records the prefix hashes of `key` at power-of-two lengths.
///
/// An empty key inserts the hash of `b""` so `[b"", hi)` range probes never
/// suffer a false negative when a standalone digest indexes an empty key.
/// The caller appends to `out`, sorts and deduplicates it, then calls
/// [`RangeDigest::from_prefix_hash_li`].
pub fn push_prefix_hash(key: &[u8], max_len: u8, out: &mut Vec<u64>) {
  if key.is_empty() {
    out.push(ihash::hash64(b""));
    return;
  }
  let limit = key.len().min(max_len as usize);
  let mut len = 1usize;
  while len <= limit {
    out.push(ihash::hash64(&key[..len]));
    len <<= 1;
  }
}

/// Records only the power-of-two prefixes of `key` not already covered by sorted
/// predecessor `prev`.
///
/// When keys arrive in lexicographical order, every shorter prefix `key[..len]`
/// with `len <= lcp(prev, key)` was already emitted for `prev`, so skipping them
/// avoids redundant hashing and yields a deduplicated hash list for
/// [`RangeDigest::from_unique_prefix_hash_li`].
pub fn push_prefix_hash_after(prev: Option<&[u8]>, key: &[u8], max_len: u8, out: &mut Vec<u64>) {
  if key.is_empty() {
    if prev.is_none() {
      out.push(ihash::hash64(b""));
    }
    return;
  }
  let limit = key.len().min(max_len as usize);
  let lcp = match prev {
    Some(prev) => {
      let cap = limit.min(prev.len());
      let mut i = 0usize;
      while i < cap && prev[i] == key[i] {
        i += 1;
      }
      i
    }
    None => 0,
  };
  let mut len = 1usize;
  while len <= limit {
    if len > lcp {
      out.push(ihash::hash64(&key[..len]));
    }
    len <<= 1;
  }
}

/// Owned prefix-range digest.
#[derive(Debug, Clone)]
pub struct RangeDigest {
  bloom: FastLocalBloom,
  n: u32,
  max_len: u8,
}

/// Borrowed prefix-range digest over caller-owned blocks.
#[derive(Debug, Clone, Copy)]
pub struct RangeDigestRef<'a> {
  bloom: FastLocalBloomRef<'a>,
  max_len: u8,
}

impl RangeDigest {
  /// Builds from the prefix hashes produced by [`push_prefix_hash`].
  pub fn from_prefix_hash_li(hash_li: &[u64], max_len: u8) -> Result<Self> {
    if max_len == 0 {
      return Err(Error::InvalidLayout);
    }
    let n = u32::try_from(hash_li.len()).map_err(|_| Error::TooLarge)?;
    Ok(Self {
      bloom: FastLocalBloom::try_from_hashes(hash_li)?,
      n,
      max_len,
    })
  }

  /// Builds directly in one pass from already-deduplicated prefix hashes,
  /// such as sorted-order output from [`push_prefix_hash_after`].
  pub fn from_unique_prefix_hash_li(hash_li: &[u64], max_len: u8) -> Result<Self> {
    if max_len == 0 {
      return Err(Error::InvalidLayout);
    }
    let n = u32::try_from(hash_li.len()).map_err(|_| Error::TooLarge)?;
    Ok(Self {
      bloom: FastLocalBloom::from_hashes(hash_li)?,
      n,
      max_len,
    })
  }

  /// Builds a range digest directly from lexicographically sorted byte keys
  /// using [`push_prefix_hash_after`] to skip redundant shared prefixes.
  pub fn from_sorted_keys<K: AsRef<[u8]>>(key_li: &[K], max_len: u8) -> Result<Self> {
    if max_len == 0 {
      return Err(Error::InvalidLayout);
    }
    let mut hash_li = Vec::with_capacity(key_li.len());
    let mut prev: Option<&[u8]> = None;
    for key in key_li {
      let bytes = key.as_ref();
      push_prefix_hash_after(prev, bytes, max_len, &mut hash_li);
      prev = Some(bytes);
    }
    Self::from_unique_prefix_hash_li(&hash_li, max_len)
  }

  /// Longest prefix considered.
  #[inline(always)]
  pub fn max_len(&self) -> u8 {
    self.max_len
  }

  /// Raw digest bytes.
  #[inline(always)]
  pub fn as_bytes(&self) -> &[u8] {
    self.bloom.as_bytes()
  }

  /// Layout descriptor of the underlying cache-line Bloom.
  #[inline(always)]
  pub fn desc(&self) -> LocalDesc {
    self.bloom.desc()
  }

  /// Number of inserted prefix hashes.
  #[inline(always)]
  pub fn len(&self) -> usize {
    self.n as usize
  }

  /// True when no prefix was inserted.
  #[inline(always)]
  pub fn is_empty(&self) -> bool {
    self.n == 0
  }

  /// Whether some key may start with `prefix`.
  #[inline]
  pub fn contains_prefix(&self, prefix: &[u8]) -> bool {
    if self.is_empty() {
      return false;
    }
    self.as_ref().contains_prefix(prefix)
  }

  /// Whether `[lo, hi)` may hold a key.
  #[inline]
  pub fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    if self.is_empty() {
      return false;
    }
    self.as_ref().may_have_range(lo, hi)
  }

  /// Borrows the range digest without copying.
  #[inline(always)]
  pub fn as_ref(&self) -> RangeDigestRef<'_> {
    RangeDigestRef {
      bloom: self.bloom.as_ref(),
      max_len: self.max_len,
    }
  }
}

impl<'a> RangeDigestRef<'a> {
  /// Borrows a digest from its descriptor and raw bytes.
  pub fn from_parts(seed: u64, block_n: u32, max_len: u8, data: &'a [u8]) -> Result<Self> {
    if max_len == 0 {
      return Err(Error::InvalidLayout);
    }
    Ok(Self {
      bloom: FastLocalBloomRef::from_parts(seed, block_n, data)?,
      max_len,
    })
  }

  /// Whether some key may start with `prefix`.
  ///
  /// The longest power-of-two prefix length below the query length is enough:
  /// a key starting with the full query also starts with that shorter prefix.
  /// Borrowed views always wrap a non-empty persisted digest, so an empty
  /// prefix returns `true`.
  #[inline]
  pub fn contains_prefix(&self, prefix: &[u8]) -> bool {
    let limit = prefix.len().min(self.max_len as usize);
    if limit == 0 {
      return true;
    }
    let mut len = 1usize;
    while len << 1 <= limit {
      len <<= 1;
    }
    self.bloom.contains(ihash::hash64(&prefix[..len]))
  }

  /// Whether `[lo, hi)` may hold a key. False means definitely empty.
  pub fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    if lo >= hi {
      return false;
    }
    // `max_len` is `u8`, so recursion stops at or before depth 255.
    let mut prefix = [0u8; 256];
    let mut budget = COVER_BUDGET;
    self.cover(&mut prefix, 0, lo, hi, &mut budget)
  }

  /// Returns true when some key under `prefix[..depth]` may fall inside `[lo, hi)`.
  /// `false` means this whole trie node is disjoint from the range.
  fn cover(
    &self,
    prefix: &mut [u8; 256],
    depth: usize,
    lo: &[u8],
    hi: &[u8],
    budget: &mut usize,
  ) -> bool {
    if *budget == 0 {
      return true;
    }
    *budget -= 1;
    let cur = &prefix[..depth];
    if cur >= hi {
      return false;
    }
    if succ_le(cur, lo) {
      return false;
    }
    // Early-prune any power-of-two prefix already absent from the digest.
    if depth > 0
      && depth.is_power_of_two()
      && depth <= self.max_len as usize
      && !self.bloom.contains(ihash::hash64(cur))
    {
      return false;
    }
    // Stop expanding past `max_len`; no deeper prefix is recorded in the digest.
    if depth == self.max_len as usize {
      return self.contains_prefix(cur);
    }
    let at_or_above_lo = cur >= lo;
    let fully = at_or_above_lo && succ_le(cur, hi);
    if fully {
      return self.contains_prefix(cur);
    }
    // The node string itself is a key candidate even when the node extends
    // past `hi`; children alone would miss the exact key (including `b""`).
    if at_or_above_lo {
      let hit = if cur.is_empty() {
        self.bloom.contains(ihash::hash64(b""))
      } else {
        self.contains_prefix(cur)
      };
      if hit {
        return true;
      }
    }
    let in_lo = lo.len() > depth && lo.starts_with(cur);
    let in_hi = hi.len() > depth && hi.starts_with(cur);
    let c_lo = if in_lo { lo[depth] } else { 0 };
    let c_hi = if in_hi { hi[depth] } else { 255 };
    for c in c_lo..=c_hi {
      prefix[depth] = c;
      let may = self.cover(prefix, depth + 1, lo, hi, budget);
      if may {
        return true;
      }
      if *budget == 0 {
        return true;
      }
    }
    false
  }
}

/// Whether the successor of `prefix` is at or below `bound`.
#[inline]
fn succ_le(prefix: &[u8], bound: &[u8]) -> bool {
  let Some(k) = last_incrementable(prefix) else {
    return false;
  };
  let head = &prefix[..k];
  let m = head.len().min(bound.len());
  match head[..m].cmp(&bound[..m]) {
    Ordering::Less => true,
    Ordering::Greater => false,
    Ordering::Equal => {
      if m < head.len() || bound.len() <= k {
        false
      } else {
        prefix[k] < bound[k]
      }
    }
  }
}

/// Last byte that can be incremented, or `None` when every byte is `0xFF`.
#[inline]
fn last_incrementable(prefix: &[u8]) -> Option<usize> {
  prefix.iter().rposition(|&b| b != 0xFF)
}
