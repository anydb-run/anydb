//! Tagged, uncompressed, CRC32C-protected chunked SST filters backed by `xor_filter`.

mod wire;

use core::cmp::Ordering;

use ihash::hash64;
use xor_filter::{
  Bf8, DEFAULT_BITS_PER_KEY, DEFAULT_MAX_LEN, DEFAULT_RESULT_BITS, FastLocalBloom, RangeDigest,
  Ribbon, Scratch, push_prefix_hash_after,
};

use crate::{
  codec::{read_u32_le, read_u64_le},
  error::{FormatErr, FormatResult},
};

pub use wire::{FILTER_HEADER_LEN, FILTER_MAGIC, FilterKind, SstFilterRef};
use wire::{FilterInner, OwnedChunk, OwnedRangeDigest, encode_filter_frame};

/// Key count below which `FastLocalBloom` avoids Binary Fuse fixed header overhead.
pub const SMALL_FILTER_KEY_LIMIT: usize = 128;
/// Default number of keys per filter chunk (32 Ki).
pub const FILTER_CHUNK_KEYS: usize = 32 * 1024;
/// Maximum allowed keys per filter chunk (64 Ki).
pub const MAX_FILTER_CHUNK_KEYS: usize = 64 * 1024;

/// Level-aware static filter construction policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterPolicy {
  /// Intentionally omit filter construction (readers never prune).
  Omit,
  /// Single-pass cache-line Bloom filter (recommended for L0 hot flushes).
  FastLocalBloom {
    /// Target bits per key in `1..=64`.
    bits_per_key: u8,
  },
  /// 8-bit Binary Fuse filter with explicit `FastLocalBloom` fallback (recommended for L1).
  Bf8 {
    /// Fallback Bloom bits per key in `1..=64`.
    fallback_bits_per_key: u8,
  },
  /// Compact Ribbon filter (recommended for cold L2+ tables).
  Ribbon {
    /// Result width in bits (`1..=8`).
    result_bits: u8,
  },
}

impl Default for FilterPolicy {
  fn default() -> Self {
    Self::Bf8 {
      fallback_bits_per_key: DEFAULT_BITS_PER_KEY,
    }
  }
}

impl FilterPolicy {
  /// Selects the recommended static filter policy for an LSM `level`.
  #[inline]
  pub const fn for_level(level: u8) -> Self {
    match level {
      0 => Self::FastLocalBloom {
        bits_per_key: DEFAULT_BITS_PER_KEY,
      },
      1 => Self::Bf8 {
        fallback_bits_per_key: DEFAULT_BITS_PER_KEY,
      },
      _ => Self::Ribbon {
        result_bits: DEFAULT_RESULT_BITS,
      },
    }
  }

  fn validate(self) -> FormatResult<()> {
    match self {
      Self::Omit => Ok(()),
      Self::FastLocalBloom { bits_per_key }
      | Self::Bf8 {
        fallback_bits_per_key: bits_per_key,
      } => validate_bits_per_key(usize::from(bits_per_key)),
      Self::Ribbon { result_bits } => validate_ribbon_bits(result_bits),
    }
  }
}

fn validate_bits_per_key(bits_per_key: usize) -> FormatResult<()> {
  if !(1..=64).contains(&bits_per_key) {
    return Err(FormatErr::InvalidBlock(
      format!("bits_per_key {bits_per_key} out of range 1..=64").into(),
    ));
  }
  Ok(())
}

fn validate_ribbon_bits(result_bits: u8) -> FormatResult<()> {
  if !(1..=8).contains(&result_bits) {
    return Err(FormatErr::InvalidBlock(
      format!("ribbon result_bits {result_bits} out of range 1..=8").into(),
    ));
  }
  Ok(())
}

/// Incremental chunked SST filter builder reusing a single per-core `Scratch`.
#[derive(Debug)]
pub struct SstFilterBuilder {
  policy: FilterPolicy,
  chunk_keys: usize,
  small_sst_omit: bool,
  range_max_len: u8,
  scratch: Scratch,
  hash_buf: Vec<u64>,
  prefix_hashes: Vec<u64>,
  chunk_first: Vec<u8>,
  chunk_last: Vec<u8>,
  has_chunk_key: bool,
  total_keys: u64,
  chunks: Vec<OwnedChunk>,
}

impl SstFilterBuilder {
  pub(crate) fn new_default() -> Self {
    Self {
      policy: FilterPolicy::default(),
      chunk_keys: FILTER_CHUNK_KEYS,
      small_sst_omit: false,
      range_max_len: DEFAULT_MAX_LEN,
      scratch: Scratch::new(),
      hash_buf: Vec::new(),
      prefix_hashes: Vec::new(),
      chunk_first: Vec::new(),
      chunk_last: Vec::new(),
      has_chunk_key: false,
      total_keys: 0,
      chunks: Vec::new(),
    }
  }

  /// Creates a new incremental filter builder with 32 Ki chunk size and `DEFAULT_MAX_LEN` ranges.
  pub fn new(policy: FilterPolicy) -> FormatResult<Self> {
    policy.validate()?;
    let mut b = Self::new_default();
    b.policy = policy;
    Ok(b)
  }

  /// Sets the maximum number of keys per filter chunk (clamped into `1..=64 Ki`).
  #[inline]
  pub fn with_chunk_keys(mut self, chunk_keys: usize) -> Self {
    self.chunk_keys = chunk_keys.clamp(1, MAX_FILTER_CHUNK_KEYS);
    self
  }

  /// When `true`, SSTs with fewer than [`SMALL_FILTER_KEY_LIMIT`] keys omit the filter entirely.
  #[inline]
  pub const fn with_small_sst_omit(mut self, omit: bool) -> Self {
    self.small_sst_omit = omit;
    self
  }

  /// Sets the `RangeDigest` prefix cap (`0` disables range digests).
  #[inline]
  pub const fn with_range_max_len(mut self, max_len: u8) -> Self {
    self.range_max_len = max_len;
    self
  }

  /// Current retained capacity of the reusable `xor_filter::Scratch` buffers.
  #[inline]
  pub fn scratch_bytes(&self) -> usize {
    self.scratch.bytes()
  }

  /// Appends one sorted key and its precomputed `ihash::hash64` digest.
  pub fn push(&mut self, key: &[u8], hash: u64) -> FormatResult<()> {
    if self.has_chunk_key {
      if key < self.chunk_last.as_slice() {
        return Err(FormatErr::InvalidBlock(Box::from("filter keys not sorted")));
      }
      if self.range_max_len > 0 {
        push_prefix_hash_after(
          Some(self.chunk_last.as_slice()),
          key,
          self.range_max_len,
          &mut self.prefix_hashes,
        );
      }
    } else {
      self.chunk_first.clear();
      self.chunk_first.extend_from_slice(key);
      self.has_chunk_key = true;
      // Each independent chunk resets prev=None so shared prefixes are never dropped.
      if self.range_max_len > 0 {
        push_prefix_hash_after(None, key, self.range_max_len, &mut self.prefix_hashes);
      }
    }
    self.chunk_last.clear();
    self.chunk_last.extend_from_slice(key);
    self.hash_buf.push(hash);
    self.total_keys = self.total_keys.saturating_add(1);

    if self.hash_buf.len() >= self.chunk_keys && !matches!(self.policy, FilterPolicy::Omit) {
      self.flush_chunk()?;
    }
    Ok(())
  }

  fn flush_chunk(&mut self) -> FormatResult<()> {
    if self.hash_buf.is_empty() {
      return Ok(());
    }
    self.hash_buf.sort_unstable();
    self.hash_buf.dedup();
    let inner = build_chunk_filter(self.policy, &mut self.scratch, &self.hash_buf)?;

    let range_digest = if self.range_max_len > 0 && !self.prefix_hashes.is_empty() {
      self.prefix_hashes.sort_unstable();
      self.prefix_hashes.dedup();
      let digest =
        RangeDigest::from_unique_prefix_hash_li(&self.prefix_hashes, self.range_max_len)
          .map_err(|e| FormatErr::InvalidBlock(format!("range digest build failed: {e}").into()))?;
      Some(OwnedRangeDigest::from_digest(&digest))
    } else {
      None
    };

    self.chunks.push(OwnedChunk {
      first_key: self.chunk_first.clone(),
      last_key: self.chunk_last.clone(),
      inner,
      range_digest,
    });
    self.hash_buf.clear();
    self.prefix_hashes.clear();
    self.has_chunk_key = false;
    Ok(())
  }

  /// Finalizes all accumulated chunks into an [`SstFilter`].
  pub fn finish(mut self) -> FormatResult<SstFilter> {
    if self.total_keys == 0 {
      return Ok(SstFilter {
        omitted: false,
        has_bounds: false,
        has_range: false,
        chunk_li: Vec::new(),
      });
    }
    if matches!(self.policy, FilterPolicy::Omit)
      || (self.small_sst_omit
        && self.chunks.is_empty()
        && self.hash_buf.len() < SMALL_FILTER_KEY_LIMIT)
    {
      return Ok(SstFilter {
        omitted: true,
        has_bounds: false,
        has_range: false,
        chunk_li: Vec::new(),
      });
    }
    self.flush_chunk()?;
    let has_range = self.range_max_len > 0;
    Ok(SstFilter {
      omitted: false,
      has_bounds: true,
      has_range,
      chunk_li: self.chunks,
    })
  }
}

fn build_chunk_filter(
  policy: FilterPolicy,
  scratch: &mut Scratch,
  sorted_hashes: &[u64],
) -> FormatResult<FilterInner> {
  if sorted_hashes.is_empty() {
    return Ok(FilterInner::Empty);
  }
  if sorted_hashes.len() < SMALL_FILTER_KEY_LIMIT {
    let bits = match policy {
      FilterPolicy::FastLocalBloom { bits_per_key }
      | FilterPolicy::Bf8 {
        fallback_bits_per_key: bits_per_key,
      } => bits_per_key,
      FilterPolicy::Omit | FilterPolicy::Ribbon { .. } => DEFAULT_BITS_PER_KEY,
    };
    let bloom = FastLocalBloom::from_sorted_hashes_with_bits(sorted_hashes, bits)
      .map_err(|e| FormatErr::InvalidBlock(format!("bloom build failed: {e}").into()))?;
    return Ok(FilterInner::Bloom(bloom));
  }
  match policy {
    FilterPolicy::Omit => Ok(FilterInner::Empty),
    FilterPolicy::FastLocalBloom { bits_per_key } => {
      let bloom = FastLocalBloom::from_sorted_hashes_with_bits(sorted_hashes, bits_per_key)
        .map_err(|e| FormatErr::InvalidBlock(format!("bloom build failed: {e}").into()))?;
      Ok(FilterInner::Bloom(bloom))
    }
    FilterPolicy::Bf8 {
      fallback_bits_per_key,
    } => {
      if let Ok(bf8) = Bf8::from_sorted_hashes_with(scratch, sorted_hashes) {
        Ok(FilterInner::Bf8(bf8))
      } else {
        let bloom =
          FastLocalBloom::from_sorted_hashes_with_bits(sorted_hashes, fallback_bits_per_key)
            .map_err(|e| FormatErr::InvalidBlock(format!("bloom fallback failed: {e}").into()))?;
        Ok(FilterInner::Bloom(bloom))
      }
    }
    FilterPolicy::Ribbon { result_bits } => {
      if let Ok(ribbon) = Ribbon::try_from_hashes_with(scratch, sorted_hashes, result_bits) {
        Ok(FilterInner::Ribbon(ribbon))
      } else {
        let bloom =
          FastLocalBloom::from_sorted_hashes_with_bits(sorted_hashes, DEFAULT_BITS_PER_KEY)
            .map_err(|e| FormatErr::InvalidBlock(format!("bloom fallback failed: {e}").into()))?;
        Ok(FilterInner::Bloom(bloom))
      }
    }
  }
}

/// Owned static SST filter supporting chunked point lookups and optional range digests.
#[derive(Debug, Clone)]
pub struct SstFilter {
  omitted: bool,
  has_bounds: bool,
  has_range: bool,
  chunk_li: Vec<OwnedChunk>,
}

impl SstFilter {
  /// Returns `true` when this filter was intentionally omitted for a small SST.
  #[inline]
  pub const fn is_omitted(&self) -> bool {
    self.omitted
  }

  /// Number of independent filter chunks contained in this filter.
  #[inline]
  pub fn chunk_cnt(&self) -> usize {
    self.chunk_li.len()
  }

  /// Returns the explicit algorithm tag of the first chunk (or `Empty` if empty/omitted).
  #[inline]
  pub fn kind(&self) -> FilterKind {
    self
      .chunk_li
      .first()
      .map_or(FilterKind::Empty, |c| c.inner.kind())
  }

  /// Returns the algorithm tag of chunk `idx`.
  #[inline]
  pub fn chunk_kind(&self, idx: usize) -> Option<FilterKind> {
    self.chunk_li.get(idx).map(|c| c.inner.kind())
  }

  /// Builds the default single-chunk SST filter (`FastLocalBloom` below 128 keys, `Bf8` above).
  pub fn build(key_li: &[&[u8]], bits_per_key: usize) -> FormatResult<Self> {
    validate_bits_per_key(bits_per_key)?;
    if key_li.is_empty() {
      return Ok(Self {
        omitted: false,
        has_bounds: false,
        has_range: false,
        chunk_li: Vec::new(),
      });
    }
    let mut hash_li: Vec<u64> = key_li.iter().map(|k| hash64(k)).collect();
    hash_li.sort_unstable();
    hash_li.dedup();
    Self::build_from_sorted_hashes(&hash_li, bits_per_key)
  }

  /// Builds a single-chunk filter from strictly increasing, deduplicated `ihash::hash64` values.
  pub fn build_from_sorted_hashes(hash_li: &[u64], bits_per_key: usize) -> FormatResult<Self> {
    validate_bits_per_key(bits_per_key)?;
    if hash_li.is_empty() {
      return Ok(Self {
        omitted: false,
        has_bounds: false,
        has_range: false,
        chunk_li: Vec::new(),
      });
    }
    let mut scratch = Scratch::new();
    let policy = FilterPolicy::Bf8 {
      fallback_bits_per_key: bits_per_key as u8,
    };
    let inner = build_chunk_filter(policy, &mut scratch, hash_li)?;
    Ok(Self {
      omitted: false,
      has_bounds: false,
      has_range: false,
      chunk_li: vec![OwnedChunk {
        first_key: Vec::new(),
        last_key: Vec::new(),
        inner,
        range_digest: None,
      }],
    })
  }

  /// Builds a compact cold-layer Ribbon filter, rejecting `result_bits` outside `1..=8`.
  pub fn build_ribbon(key_li: &[&[u8]], result_bits: u8) -> FormatResult<Self> {
    validate_ribbon_bits(result_bits)?;
    if key_li.is_empty() {
      return Ok(Self {
        omitted: false,
        has_bounds: false,
        has_range: false,
        chunk_li: Vec::new(),
      });
    }
    let mut hash_li: Vec<u64> = key_li.iter().map(|k| hash64(k)).collect();
    hash_li.sort_unstable();
    hash_li.dedup();
    let mut scratch = Scratch::new();
    let ribbon = Ribbon::try_from_hashes_with(&mut scratch, &hash_li, result_bits)
      .map_err(|e| FormatErr::InvalidBlock(format!("ribbon build failed: {e}").into()))?;
    Ok(Self {
      omitted: false,
      has_bounds: false,
      has_range: false,
      chunk_li: vec![OwnedChunk {
        first_key: Vec::new(),
        last_key: Vec::new(),
        inner: FilterInner::Ribbon(ribbon),
        range_digest: None,
      }],
    })
  }

  /// Probes a precomputed `ihash::hash64` value with zero false negatives.
  #[inline]
  pub fn may_contain_hash(&self, hash: u64) -> bool {
    if self.omitted {
      return true;
    }
    self.chunk_li.iter().any(|c| c.inner.may_contain_hash(hash))
  }

  /// Probes a raw key by hashing once with `ihash::hash64`.
  #[inline]
  pub fn may_contain(&self, key: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    let hash = hash64(key);
    if self.has_bounds {
      let idx = self.chunk_li.binary_search_by(|c| {
        if key < c.first_key.as_slice() {
          Ordering::Greater
        } else if key > c.last_key.as_slice() {
          Ordering::Less
        } else {
          Ordering::Equal
        }
      });
      return idx
        .ok()
        .is_some_and(|i| self.chunk_li[i].inner.may_contain_hash(hash));
    }
    self.may_contain_hash(hash)
  }

  /// Probes whether any chunk may contain keys starting with `prefix`.
  pub fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    self.chunk_li.iter().any(|c| match &c.range_digest {
      Some(d) => d.as_ref().map_or(true, |r| r.contains_prefix(prefix)),
      None => true,
    })
  }

  /// Probes whether any chunk may contain keys in `[lo, hi]`.
  pub fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    self.chunk_li.iter().any(|c| {
      if self.has_bounds && (c.last_key.as_slice() < lo || c.first_key.as_slice() > hi) {
        return false;
      }
      match &c.range_digest {
        Some(d) => d.as_ref().map_or(true, |r| r.may_have_range(lo, hi)),
        None => true,
      }
    })
  }

  /// Serializes into an uncompressed, CRC32C-protected `AFLT` frame.
  pub fn encode(&self) -> Vec<u8> {
    self.try_encode().unwrap_or_default()
  }

  /// Serializes into an uncompressed, CRC32C-protected `AFLT` frame with checked `u32` bounds.
  pub fn try_encode(&self) -> FormatResult<Vec<u8>> {
    encode_filter_frame(self.omitted, self.has_bounds, self.has_range, &self.chunk_li)
  }

  /// Verifies CRC32C first, rejects unknown tags or malformed layouts, and decodes into an owned filter.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    let view = SstFilterRef::decode(raw)?;
    let _ = view;
    // Decode owned representation from the verified frame body.
    decode_owned_after_verify(raw)
  }
}

fn decode_owned_after_verify(raw: &[u8]) -> FormatResult<SstFilter> {
  let crc_off = raw.len() - 4;
  let flags = raw[6];
  let has_bounds = flags & wire::FLAG_HAS_BOUNDS != 0;
  let has_range = flags & wire::FLAG_HAS_RANGE_DIGEST != 0;
  let omitted = flags & wire::FLAG_OMITTED != 0;
  let chunk_cnt = read_u32_le(raw, 8)? as usize;
  let body = &raw[..crc_off];
  let mut pos = FILTER_HEADER_LEN;
  let mut chunk_li = Vec::with_capacity(chunk_cnt.min(1024));

  for _ in 0..chunk_cnt {
    let (first_key, last_key) = if has_bounds {
      let fk = read_len_prefixed_owned(body, &mut pos)?;
      let lk = read_len_prefixed_owned(body, &mut pos)?;
      (fk, lk)
    } else {
      (Vec::new(), Vec::new())
    };
    let inner = decode_filter_owned(body, &mut pos)?;
    let range_digest = if has_range {
      decode_range_digest_owned(body, &mut pos)?
    } else {
      None
    };
    chunk_li.push(OwnedChunk {
      first_key,
      last_key,
      inner,
      range_digest,
    });
  }
  Ok(SstFilter {
    omitted,
    has_bounds,
    has_range,
    chunk_li,
  })
}

fn read_len_prefixed_owned(buf: &[u8], pos: &mut usize) -> FormatResult<Vec<u8>> {
  let len = read_u32_le(buf, *pos)? as usize;
  let start = pos.checked_add(4).ok_or(FormatErr::Truncated)?;
  let end = start.checked_add(len).ok_or(FormatErr::Truncated)?;
  let slice = buf.get(start..end).ok_or(FormatErr::Truncated)?;
  *pos = end;
  Ok(slice.to_vec())
}

fn decode_filter_owned(buf: &[u8], pos: &mut usize) -> FormatResult<FilterInner> {
  let &tag = buf.get(*pos).ok_or(FormatErr::Truncated)?;
  let sec_len = read_u32_le(buf, pos.checked_add(1).ok_or(FormatErr::Truncated)?)? as usize;
  let start = pos.checked_add(5).ok_or(FormatErr::Truncated)?;
  let end = start.checked_add(sec_len).ok_or(FormatErr::Truncated)?;
  let sec = buf.get(start..end).ok_or(FormatErr::Truncated)?;
  *pos = end;

  match tag {
    0 => Ok(FilterInner::Empty),
    1 => {
      let seed = read_u64_le(sec, 0)?;
      let block_n = read_u32_le(sec, 8)?;
      let owned = FastLocalBloom::from_parts(seed, block_n, sec[16..].into())
        .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid FastLocalBloom layout")))?;
      Ok(FilterInner::Bloom(owned))
    }
    2 => {
      let n = read_u32_le(sec, 0)?;
      let seed = read_u64_le(sec, 4)?;
      let seg_len = read_u32_le(sec, 12)?;
      let seg_count_len = read_u32_le(sec, 16)?;
      let owned = Bf8::from_parts(n, seed, seg_len, seg_count_len, sec[24..].into())
        .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Bf8 layout")))?;
      Ok(FilterInner::Bf8(owned))
    }
    3 => {
      let slot_n = read_u32_le(sec, 0)?;
      let seed = read_u64_le(sec, 4)?;
      let bits = sec[12];
      let owned = Ribbon::from_parts(seed, slot_n, bits, sec[17..].into())
        .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Ribbon layout")))?;
      Ok(FilterInner::Ribbon(owned))
    }
    other => Err(FormatErr::InvalidBlock(
      format!("unknown filter kind {other}").into(),
    )),
  }
}

fn decode_range_digest_owned(buf: &[u8], pos: &mut usize) -> FormatResult<Option<OwnedRangeDigest>> {
  let &present = buf.get(*pos).ok_or(FormatErr::Truncated)?;
  *pos = pos.checked_add(1).ok_or(FormatErr::Truncated)?;
  if present == 0 {
    return Ok(None);
  }
  if present != 1 {
    return Err(FormatErr::InvalidBlock(
      format!("invalid range digest tag {present}").into(),
    ));
  }
  let header_end = pos.checked_add(17).ok_or(FormatErr::Truncated)?;
  if header_end > buf.len() {
    return Err(FormatErr::Truncated);
  }
  let max_len = buf[*pos];
  let seed = read_u64_le(buf, *pos + 1)?;
  let block_n = read_u32_le(buf, *pos + 9)?;
  let byte_len = read_u32_le(buf, *pos + 13)? as usize;
  let data_end = header_end.checked_add(byte_len).ok_or(FormatErr::Truncated)?;
  let data = buf.get(header_end..data_end).ok_or(FormatErr::Truncated)?;
  *pos = data_end;
  OwnedRangeDigest::from_parts(seed, block_n, max_len, data.into()).map(Some)
}
