//! Tagged, uncompressed, CRC32C-protected chunked SST filters backed by `xor_filter`.

mod section;
mod wire;

use core::cmp::Ordering;

use ihash::hash64;
pub use section::FilterKind;
use section::{
  FilterInner, OwnedChunk, OwnedRangeDigest, encoded_range_digest_bytes, encoded_section_bytes,
};
pub use wire::{FILTER_HEADER_LEN, FILTER_MAGIC, SstFilterRef, parse_filter_header_key_domain};
use wire::{decode_filter_frame_owned, encode_filter_frame};
use xor_filter::{
  Bf8, DEFAULT_BITS_PER_KEY, DEFAULT_MAX_LEN, DEFAULT_RESULT_BITS, FastLocalBloom, RangeDigest,
  RangeDigestRef, Ribbon, Scratch, push_prefix_hash_after,
};

use crate::error::{FormatErr, FormatResult};

/// Extracts the byte prefix `[..split(key)]` hashed by point filters (e.g. `user_key` without TS).
pub type KeySplitFn = fn(&[u8]) -> usize;

/// Default key splitter hashing the full internal key unchanged.
#[inline]
pub const fn full_key_split(key: &[u8]) -> usize {
  key.len()
}

/// Canonical MVCC key splitter stripping the fixed 13-byte trailer
/// (`!physical_ms: u64_be || !logical: u32_be || kind_flags: u8`).
#[inline]
pub const fn mvcc_user_key_split(key: &[u8]) -> usize {
  key.len().saturating_sub(13)
}

/// Self-describing point-filter hash domain recorded inside every `AFLT` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum FilterKeyDomain {
  /// Point filter hashes the full internal key bytes (`full_key_split`).
  #[default]
  FullKey = 0,
  /// Point filter hashes the stripped `user_key` prefix (`mvcc_user_key_split`).
  UserKeyPrefix = 1,
}

impl FilterKeyDomain {
  /// Decodes a wire `key_domain` tag byte, rejecting unknown values.
  #[inline]
  pub fn from_tag(tag: u8) -> FormatResult<Self> {
    match tag {
      0 => Ok(Self::FullKey),
      1 => Ok(Self::UserKeyPrefix),
      other => Err(FormatErr::InvalidBlock(
        format!("unknown filter key_domain {other}").into(),
      )),
    }
  }

  /// Extracts the point-filtered key slice for `key` under this domain.
  #[inline]
  pub fn split_key(self, key: &[u8]) -> &[u8] {
    let end = self.split_fn()(key).min(key.len());
    &key[..end]
  }

  /// Computes the `ihash::hash64` digest matching this key domain.
  #[inline]
  pub fn hash_key(self, key: &[u8]) -> u64 {
    hash64(self.split_key(key))
  }

  /// Compares two keys under this domain (`FullKey` uses raw bytes; `UserKeyPrefix` orders by `user_key` then trailer).
  #[inline]
  pub fn cmp_keys(self, a: &[u8], b: &[u8]) -> Ordering {
    match self {
      Self::FullKey => a.cmp(b),
      Self::UserKeyPrefix => {
        let sa = mvcc_user_key_split(a);
        let sb = mvcc_user_key_split(b);
        a[..sa].cmp(&b[..sb]).then_with(|| a[sa..].cmp(&b[sb..]))
      }
    }
  }

  fn may_have_range<'a>(
    self,
    lo: &[u8],
    hi: &[u8],
    chunk_cnt: usize,
    bounds: impl Fn(usize) -> Option<(&'a [u8], &'a [u8])>,
    digest: impl Fn(usize) -> Option<RangeDigestRef<'a>>,
  ) -> bool {
    if chunk_cnt == 0 || self.cmp_keys(lo, hi).is_gt() {
      return false;
    }
    let mut candidates = (0..chunk_cnt).filter(|&idx| {
      bounds(idx).is_none_or(|(first, last)| {
        !self.cmp_keys(last, lo).is_lt() && !self.cmp_keys(first, hi).is_gt()
      })
    });
    // Raw byte prefixes do not cover split-key intervals, even for byte-ordered endpoints.
    if self == Self::UserKeyPrefix {
      return candidates.next().is_some();
    }

    let mut stack_hi = [0_u8; 256];
    let mut heap_hi = Vec::new();
    let hi_excl: &[u8] = if hi.len() < stack_hi.len() {
      stack_hi[..hi.len()].copy_from_slice(hi);
      &stack_hi[..=hi.len()]
    } else {
      heap_hi.reserve_exact(hi.len() + 1);
      heap_hi.extend_from_slice(hi);
      heap_hi.push(0);
      &heap_hi
    };
    candidates.any(|idx| digest(idx).is_none_or(|d| d.may_have_range(lo, hi_excl)))
  }

  /// Returns the canonical split function for this key domain.
  #[inline]
  pub const fn split_fn(self) -> KeySplitFn {
    match self {
      Self::FullKey => full_key_split,
      Self::UserKeyPrefix => mvcc_user_key_split,
    }
  }
}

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
  key_domain: FilterKeyDomain,
  custom_split: Option<KeySplitFn>,
  config_changed: bool,
  scratch: Scratch,
  hash_buf: Vec<u64>,
  prefix_hashes: Vec<u64>,
  chunk_first: Vec<u8>,
  chunk_last: Vec<u8>,
  has_chunk_key: bool,
  total_keys: u64,
  chunks: Vec<OwnedChunk>,
  chunks_body_bytes: usize,
}

impl SstFilterBuilder {
  pub(crate) fn new_default() -> Self {
    Self {
      policy: FilterPolicy::default(),
      chunk_keys: FILTER_CHUNK_KEYS,
      small_sst_omit: false,
      range_max_len: DEFAULT_MAX_LEN,
      key_domain: FilterKeyDomain::FullKey,
      custom_split: None,
      config_changed: false,
      scratch: Scratch::new(),
      hash_buf: Vec::new(),
      prefix_hashes: Vec::new(),
      chunk_first: Vec::new(),
      chunk_last: Vec::new(),
      has_chunk_key: false,
      total_keys: 0,
      chunks: Vec::new(),
      chunks_body_bytes: 0,
    }
  }

  /// Creates a new incremental filter builder with 32 Ki chunk size and `DEFAULT_MAX_LEN` ranges.
  pub fn new(policy: FilterPolicy) -> FormatResult<Self> {
    policy.validate()?;
    let mut b = Self::new_default();
    b.policy = policy;
    Ok(b)
  }

  pub(crate) fn set_policy(&mut self, policy: FilterPolicy) -> FormatResult<()> {
    policy.validate()?;
    self.policy = policy;
    Ok(())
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
  /// Changing the cap after the first key invalidates the builder.
  #[inline]
  pub const fn with_range_max_len(mut self, max_len: u8) -> Self {
    self.config_changed |= self.total_keys != 0 && self.range_max_len != max_len;
    self.range_max_len = max_len;
    self
  }

  /// Configures both the wire `FilterKeyDomain` tag and matching key splitter.
  #[inline]
  pub const fn with_key_domain(mut self, domain: FilterKeyDomain) -> Self {
    // An existing chunk may already hold hashes and bounds in the old domain.
    self.config_changed |= self.total_keys != 0 && self.key_domain as u8 != domain as u8;
    self.key_domain = domain;
    self.custom_split = None;
    self
  }

  /// Sets a splitter for [`FilterKeyDomain::UserKeyPrefix`]. Each key must split at
  /// [`mvcc_user_key_split`], the only prefix offset recoverable from the wire tag.
  #[inline]
  pub fn with_key_split(mut self, key_split: KeySplitFn) -> Self {
    self = self.with_key_domain(FilterKeyDomain::UserKeyPrefix);
    self.custom_split = Some(key_split);
    self
  }

  /// Current retained capacity of the reusable `xor_filter::Scratch` buffers.
  #[inline]
  pub fn scratch_bytes(&self) -> usize {
    self.scratch.bytes()
  }

  fn check_config(&self) -> FormatResult<()> {
    if self.config_changed {
      return Err(FormatErr::InvalidBlock(
        "filter domain or range prefix cap changed after first key".into(),
      ));
    }
    Ok(())
  }

  fn checked_hash(&self, key: &[u8]) -> FormatResult<u64> {
    self.check_config()?;
    let prefix = self.key_domain.split_key(key);
    if self
      .custom_split
      .is_some_and(|split| split(key) != prefix.len())
    {
      return Err(FormatErr::InvalidBlock(
        "filter split differs from wire domain".into(),
      ));
    }
    Ok(hash64(prefix))
  }

  /// Appends a sorted key using the exact same prefix as the on-disk reader.
  pub fn push_key(&mut self, key: &[u8]) -> FormatResult<()> {
    let hash = self.checked_hash(key)?;
    self.push_verified(key, hash, false)
  }

  /// SST entries must strictly increase, including across filter and data block boundaries.
  pub(crate) fn push_sst_key(&mut self, key: &[u8]) -> FormatResult<()> {
    let hash = self.checked_hash(key)?;
    self.push_verified(key, hash, true)
  }

  /// Appends a sorted key after validating its supplied digest against the wire domain.
  pub fn push(&mut self, key: &[u8], hash: u64) -> FormatResult<()> {
    if self.checked_hash(key)? != hash {
      return Err(FormatErr::InvalidBlock(
        "filter hash differs from wire domain".into(),
      ));
    }
    self.push_verified(key, hash, false)
  }

  fn push_verified(&mut self, key: &[u8], hash: u64, strict: bool) -> FormatResult<()> {
    // Flushing a chunk resets its prefix digest, but leaves the global last key intact.
    if self.total_keys != 0 {
      match self.key_domain.cmp_keys(key, &self.chunk_last) {
        Ordering::Less => return Err(FormatErr::InvalidBlock("filter keys not sorted".into())),
        Ordering::Equal if strict => {
          return Err(FormatErr::InvalidBlock("duplicate SST key".into()));
        }
        // A standalone filter accepts duplicates, but two wire chunks may never overlap.
        Ordering::Equal if !self.has_chunk_key => return Ok(()),
        _ => {}
      }
    }
    if self.has_chunk_key {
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
      let digest = RangeDigest::from_unique_prefix_hash_li(&self.prefix_hashes, self.range_max_len)
        .map_err(|e| FormatErr::InvalidBlock(format!("range digest build failed: {e}").into()))?;
      Some(OwnedRangeDigest::from_digest(&digest))
    } else {
      None
    };

    let chunk_bytes = 4_usize
      .saturating_add(self.chunk_first.len())
      .saturating_add(4)
      .saturating_add(self.chunk_last.len())
      .saturating_add(encoded_section_bytes(&inner))
      .saturating_add(if self.range_max_len > 0 {
        encoded_range_digest_bytes(range_digest.as_ref())
      } else {
        0
      });
    self.chunks_body_bytes = self.chunks_body_bytes.saturating_add(chunk_bytes);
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
    self.check_config()?;
    if self.total_keys == 0 {
      return Ok(SstFilter {
        omitted: false,
        has_bounds: false,
        has_range: false,
        key_domain: self.key_domain,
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
        key_domain: self.key_domain,
        chunk_li: Vec::new(),
      });
    }
    self.flush_chunk()?;
    let has_range = self.range_max_len > 0;
    Ok(SstFilter {
      omitted: false,
      has_bounds: true,
      has_range,
      key_domain: self.key_domain,
      chunk_li: self.chunks,
    })
  }
}

fn build_bloom(sorted_hashes: &[u64], bits: u8, err_prefix: &str) -> FormatResult<FilterInner> {
  FastLocalBloom::from_sorted_hashes_with_bits(sorted_hashes, bits)
    .map(FilterInner::Bloom)
    .map_err(|e| FormatErr::InvalidBlock(format!("{err_prefix}: {e}").into()))
}

fn build_chunk_filter(
  policy: FilterPolicy,
  scratch: &mut Scratch,
  sorted_hashes: &[u64],
) -> FormatResult<FilterInner> {
  if sorted_hashes.is_empty() {
    return Ok(FilterInner::Empty);
  }
  match policy {
    FilterPolicy::Omit => Ok(FilterInner::Empty),
    FilterPolicy::FastLocalBloom { bits_per_key } => {
      build_bloom(sorted_hashes, bits_per_key, "bloom build failed")
    }
    FilterPolicy::Bf8 {
      fallback_bits_per_key: bits_per_key,
    } => {
      if sorted_hashes.len() < SMALL_FILTER_KEY_LIMIT {
        build_bloom(sorted_hashes, bits_per_key, "bloom build failed")
      } else {
        Bf8::from_sorted_hashes_with(scratch, sorted_hashes)
          .map(FilterInner::Bf8)
          .or_else(|_| build_bloom(sorted_hashes, bits_per_key, "bloom fallback failed"))
      }
    }
    FilterPolicy::Ribbon { result_bits } => {
      if sorted_hashes.len() < SMALL_FILTER_KEY_LIMIT {
        build_bloom(sorted_hashes, DEFAULT_BITS_PER_KEY, "bloom build failed")
      } else {
        Ribbon::try_from_hashes_with(scratch, sorted_hashes, result_bits)
          .map(FilterInner::Ribbon)
          .or_else(|_| build_bloom(sorted_hashes, DEFAULT_BITS_PER_KEY, "bloom fallback failed"))
      }
    }
  }
}

/// Builds a chunk filter for `policy` and returns its resulting [`FilterKind`].
#[doc(hidden)]
pub fn build_chunk_filter_kind(
  policy: FilterPolicy,
  sorted_hashes: &[u64],
) -> FormatResult<FilterKind> {
  let mut scratch = Scratch::new();
  Ok(build_chunk_filter(policy, &mut scratch, sorted_hashes)?.kind())
}

/// Owned static SST filter supporting chunked point lookups and optional range digests.
#[derive(Debug, Clone)]
pub struct SstFilter {
  omitted: bool,
  has_bounds: bool,
  has_range: bool,
  key_domain: FilterKeyDomain,
  chunk_li: Vec<OwnedChunk>,
}

impl SstFilter {
  /// Returns `true` when this filter was intentionally omitted for a small SST.
  #[inline]
  pub const fn is_omitted(&self) -> bool {
    self.omitted
  }

  /// Returns the point-hash key domain recorded in the `AFLT` header.
  #[inline]
  pub const fn key_domain(&self) -> FilterKeyDomain {
    self.key_domain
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
        key_domain: FilterKeyDomain::FullKey,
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
        key_domain: FilterKeyDomain::FullKey,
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
      key_domain: FilterKeyDomain::FullKey,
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
        key_domain: FilterKeyDomain::FullKey,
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
      key_domain: FilterKeyDomain::FullKey,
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

  /// Probes a raw key using `self.key_domain` hashing and `O(log C)` chunk narrowing.
  #[inline]
  pub fn may_contain(&self, key: &[u8]) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    let hash = self.key_domain.hash_key(key);
    if self.has_bounds {
      let idx = self.chunk_li.binary_search_by(|c| {
        if self.key_domain.cmp_keys(key, c.first_key.as_slice()) == Ordering::Less {
          Ordering::Greater
        } else if self.key_domain.cmp_keys(key, c.last_key.as_slice()) == Ordering::Greater {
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

  /// Probes whether any chunk overlapping `[prefix, end)` may contain `prefix` (`hash64(prefix)`).
  pub fn may_contain_prefix_hash(&self, prefix: &[u8], end: &[u8], prefix_hash: u64) -> bool {
    if self.omitted {
      return true;
    }
    if self.chunk_li.is_empty() {
      return false;
    }
    if self.has_bounds {
      let start_idx = self
        .chunk_li
        .partition_point(|c| self.key_domain.split_key(c.last_key.as_slice()) < prefix);
      for chunk in &self.chunk_li[start_idx..] {
        if !end.is_empty() && self.key_domain.split_key(chunk.first_key.as_slice()) >= end {
          break;
        }
        if chunk.inner.may_contain_hash(prefix_hash) {
          return true;
        }
      }
      return false;
    }
    self.may_contain_hash(prefix_hash)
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

  /// Probes whether any chunk may contain keys in inclusive `[lo, hi]`.
  pub fn may_have_range(&self, lo: &[u8], hi: &[u8]) -> bool {
    self.omitted
      || self.key_domain.may_have_range(
        lo,
        hi,
        self.chunk_li.len(),
        |idx| {
          self.has_bounds.then(|| {
            let chunk = &self.chunk_li[idx];
            (chunk.first_key.as_slice(), chunk.last_key.as_slice())
          })
        },
        |idx| self.chunk_li[idx].range_digest.as_ref()?.as_ref().ok(),
      )
  }

  /// Serializes into an uncompressed, CRC32C-protected `AFLT` frame.
  pub fn encode(&self) -> FormatResult<Vec<u8>> {
    self.try_encode()
  }

  /// Serializes into an uncompressed, CRC32C-protected `AFLT` frame with checked `u32` bounds.
  pub fn try_encode(&self) -> FormatResult<Vec<u8>> {
    encode_filter_frame(
      self.omitted,
      self.has_bounds,
      self.has_range,
      self.key_domain,
      &self.chunk_li,
    )
  }

  /// Verifies CRC32C first, rejects unknown tags or malformed layouts, and decodes in a single pass.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    let decoded = decode_filter_frame_owned(raw)?;
    Ok(Self {
      omitted: decoded.omitted,
      has_bounds: decoded.has_bounds,
      has_range: decoded.has_range,
      key_domain: decoded.key_domain,
      chunk_li: decoded.chunk_li,
    })
  }
}
