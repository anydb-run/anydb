//! Streaming, budget-aware cache-line Bloom filter builder.
//!
//! The filter layout is identical to `xor_filter::FastLocalBloom`, so
//! serialized spill blobs remain readable by the borrowed probe types, but
//! construction writes probe bits directly and never materializes a full hash
//! array.

use xor_filter::{BLOCK_BYTES, LocalDesc, test_block};

/// Fixed seed of the cache-line Bloom layout.
const BLOOM_SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;
/// Bits reserved per inserted key at the default space budget.
const BITS_PER_KEY: usize = 10;

/// Owned raw cache-line Bloom filter.
pub(super) struct BloomFilter {
  desc: LocalDesc,
  data: Vec<u8>,
}

impl BloomFilter {
  /// Descriptor of this filter.
  pub(super) const fn desc(&self) -> LocalDesc {
    self.desc
  }

  /// Raw fingerprint bytes.
  pub(super) fn as_bytes(&self) -> &[u8] {
    &self.data
  }

  /// Returns whether `hash` is probably present.
  pub(super) fn contains(&self, hash: u64) -> bool {
    let probe = self.desc.probe(hash);
    let at = probe.byte_off as usize;
    let Some(block) = self.data.get(at..at + BLOCK_BYTES) else {
      return true;
    };
    test_block(block, &probe.bit_li)
  }

  /// Builds a filter from unordered hashes in one pass.
  pub(super) fn from_hashes(hash_li: &[u64]) -> Option<Self> {
    let mut builder = BloomBuilder::with_key_count(hash_li.len())?;
    for &hash in hash_li {
      builder.push_hash(hash);
    }
    builder.finish()
  }
}

/// Streaming Bloom builder sized from an upper bound of keys.
pub(super) struct BloomBuilder {
  desc: LocalDesc,
  data: Vec<u8>,
  key_cnt: usize,
}

impl BloomBuilder {
  /// Allocates a filter for at most `key_cnt` inserted hashes.
  pub(super) fn with_key_count(key_cnt: usize) -> Option<Self> {
    let block_n = u32::try_from(bloom_block_cnt(key_cnt)).ok()?;
    let byte_len = usize::try_from(block_n).ok()?.checked_mul(BLOCK_BYTES)?;
    let desc = LocalDesc::new(BLOOM_SEED, block_n, byte_len).ok()?;
    Some(Self {
      desc,
      data: vec![0; byte_len],
      key_cnt: 0,
    })
  }

  /// Inserts one canonical key hash without buffering it.
  pub(super) fn push_hash(&mut self, hash: u64) {
    self.key_cnt = self.key_cnt.saturating_add(1);
    let probe = self.desc.probe(hash);
    let block_start = probe.byte_off as usize;
    for bit in probe.bit_li {
      let offset = block_start + (bit >> 3) as usize;
      if let Some(slot) = self.data.get_mut(offset) {
        *slot |= 1_u8 << (bit & 7);
      }
    }
  }

  /// Returns the finished filter, or `None` when no key was inserted.
  pub(super) fn finish(self) -> Option<BloomFilter> {
    (self.key_cnt > 0).then_some(BloomFilter {
      desc: self.desc,
      data: self.data,
    })
  }
}

/// Allocated bytes of a Bloom filter sized for `key_cnt` keys.
pub(super) fn bloom_byte_for_keys(key_cnt: usize) -> Option<usize> {
  let block_cnt = bloom_block_cnt(key_cnt);
  block_cnt.checked_mul(BLOCK_BYTES)
}

/// Number of 64-byte cache-line blocks for `key_cnt` keys.
fn bloom_block_cnt(key_cnt: usize) -> usize {
  let total = key_cnt.saturating_mul(BITS_PER_KEY);
  total.div_ceil(BLOCK_BYTES * 8).max(1)
}
