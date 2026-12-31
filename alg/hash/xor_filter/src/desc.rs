use crate::{
  Error, Result,
  build::MAX_KEYS,
  filter::Fingerprint,
  hash::{hash_of_hash, mix_key, seg_len, size_factor},
};

/// Smallest segment length (2^2).
const MIN_SEG_LEN: u32 = 4;

/// Cap on `for_size`-derived segment length; larger `n` keeps widening
/// `seg_count_len` instead.
const MAX_BUILD_SEG_LEN: u32 = 1 << 18;

/// Largest segment length accepted from an untrusted descriptor.
const MAX_SEG_LEN: u32 = 1 << 20;

/// Binary Fuse layout descriptor.
///
/// `seg_count_len` is `seg_count * seg_len`, the span of the valid segments.
/// The fingerprint array has `seg_count_len + 2 * seg_len` entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Desc {
  pub seed: u64,
  pub seg_len: u32,
  pub seg_count_len: u32,
}

/// Three fingerprint slots and the expected fingerprint for one key.
///
/// The storage layer maps each index to its slot and offset, loads only the
/// slots that cover the three index_li, then compares the XOR of the three
/// fingerprint_li with `fingerprint`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Probe<T: Fingerprint> {
  pub fingerprint: T,
  pub index_li: [u32; 3],
}

impl Default for Desc {
  #[inline]
  fn default() -> Self {
    Self {
      seed: 0,
      seg_len: MIN_SEG_LEN,
      seg_count_len: 0,
    }
  }
}

impl Desc {
  /// Builds and validates a descriptor.
  #[inline]
  pub fn new(seed: u64, seg_len: u32, seg_count_len: u32) -> Result<Self> {
    if !(MIN_SEG_LEN..=MAX_SEG_LEN).contains(&seg_len)
      || !seg_len.is_power_of_two()
      || seg_count_len == 0
      || !seg_count_len.is_multiple_of(seg_len)
      || seg_count_len.checked_add(seg_len * 2).is_none()
    {
      return Err(Error::InvalidLayout);
    }
    Ok(Self {
      seed,
      seg_len,
      seg_count_len,
    })
  }

  /// True when this descriptor can address `fp_len` fingerprint_li.
  ///
  /// Empty filters have `n == 0` and use [`Desc::default`]; that descriptor is
  /// intentionally rejected here and handled separately by the constructors.
  #[inline]
  pub fn validate(&self, fp_len: usize) -> bool {
    self.seg_len >= MIN_SEG_LEN
      && self.seg_len <= MAX_SEG_LEN
      && self.seg_len.is_power_of_two()
      && self.seg_count_len != 0
      && self.seg_count_len.is_multiple_of(self.seg_len)
      && self
        .seg_count_len
        .checked_add(self.seg_len.saturating_mul(2))
        .is_some_and(|min| fp_len >= min as usize)
  }

  /// Layout for a key count.
  #[inline]
  pub fn for_size(size: usize) -> Result<Self> {
    // Shared with the builder: the fingerprint count must stay addressable.
    if size > MAX_KEYS {
      return Err(Error::TooLarge);
    }
    if size == 0 {
      return Ok(Self::default());
    }
    let size = size as u32;
    let seg_len = seg_len(size).min(MAX_BUILD_SEG_LEN);
    let capacity = if size > 1 {
      (libm::round(size as f64 * size_factor(size))) as u32
    } else {
      0
    };
    let init_count = capacity.div_ceil(seg_len);
    let seg_count = init_count.saturating_sub(2).max(1);
    let seg_count_len = seg_count.checked_mul(seg_len).ok_or(Error::TooLarge)?;
    Self::new(0, seg_len, seg_count_len)
  }

  /// Computes the three fingerprint slots and expected fingerprint for `hash`.
  ///
  /// The `hash` must be the caller's `ihash::hash64` value. The three index_li
  /// fall in three consecutive aligned segments, so a query only touches a
  /// `3 * seg_len` window of the fingerprint array. The descriptor must be
  /// validated and non-empty, as returned by [`Desc::new`] or [`Desc::for_size`]
  /// for a non-zero key count.
  ///
  /// An empty descriptor (`seg_count_len == 0`) yields zero index_li. Callers
  /// must validate the descriptor and check [`Desc::fingerprint_len`] before
  /// using the result; a malformed descriptor produces unspecified index_li.
  #[inline(always)]
  pub fn probe<T: Fingerprint>(&self, hash: u64) -> Probe<T> {
    let mixed = mix_key(hash, self.seed);
    if self.seg_count_len == 0 {
      return Probe {
        fingerprint: T::from_hash(mixed),
        index_li: [0; 3],
      };
    }
    // `saturating_sub` keeps a malformed zero `seg_len` from panicking.
    let mask = self.seg_len.saturating_sub(1);
    let (h0, h1, h2) = hash_of_hash(mixed, self.seg_len, mask, self.seg_count_len);
    Probe {
      fingerprint: T::from_hash(mixed),
      index_li: [h0, h1, h2],
    }
  }

  /// Number of fingerprint_li addressed by this descriptor.
  ///
  /// Returns 0 for an empty descriptor.
  #[inline(always)]
  pub fn fingerprint_len(&self) -> usize {
    if self.seg_count_len == 0 {
      0
    } else {
      self.seg_count_len as usize + 2 * self.seg_len as usize
    }
  }
}
