use alloc::{boxed::Box, vec, vec::Vec};
use core::{
  mem::{size_of, size_of_val, take},
  ops::{BitXor, BitXorAssign},
};

use crate::{Desc, Error, Result, Scratch, build, query};

/// Fingerprint width used by a filter.
pub trait Fingerprint:
  Copy + Default + Eq + BitXor<Output = Self> + BitXorAssign + 'static
{
  /// Width in bits: 8 or 16.
  const BITS: u8;

  /// Derives a fingerprint from a mixed hash.
  fn from_hash(hash: u64) -> Self;
}

macro_rules! impl_fingerprint {
  ($ty:ty, $bits:expr, $rotate:expr) => {
    impl Fingerprint for $ty {
      const BITS: u8 = $bits;

      #[inline(always)]
      fn from_hash(hash: u64) -> Self {
        // Avoid reusing the low bits that select h2; overlapping them with the
        // fingerprint raises the false-positive rate.
        (hash.rotate_left($rotate)) as Self
      }
    }
  };
}

impl_fingerprint!(u8, 8, 48);
impl_fingerprint!(u16, 16, 32);

/// An owned Binary Fuse filter.
#[derive(Debug, Clone)]
pub struct Filter<T: Fingerprint> {
  n: u32,
  desc: Desc,
  fingerprint_li: Box<[T]>,
}

/// A borrowed Binary Fuse filter, usable directly from a cached block.
///
/// The caller owns framing and integrity. It stores [`Desc`], the key count
/// and the fingerprint array, validates the enclosing storage block, then
/// rebuilds a view with [`Ref::from_parts`]. `Ref` validates layout only, not
/// fingerprint content.
#[derive(Debug, Clone, Copy)]
pub struct Ref<'a, T: Fingerprint> {
  n: u32,
  desc: Desc,
  fingerprint_li: &'a [T],
}

/// 8-bit fingerprint_li: about 9 bits per key at one million key_li, 0.4% false positives.
pub type Bf8 = Filter<u8>;
/// 16-bit fingerprint_li: about 18 bits per key, 0.0015% false positives.
pub type Bf16 = Filter<u16>;

/// Borrowed 8-bit filter.
pub type Bf8Ref<'a> = Ref<'a, u8>;
/// Borrowed 16-bit filter.
pub type Bf16Ref<'a> = Ref<'a, u16>;

impl<T: Fingerprint> Default for Filter<T> {
  #[inline]
  fn default() -> Self {
    Self {
      n: 0,
      desc: Desc::default(),
      fingerprint_li: Box::new([]),
    }
  }
}

impl<T: Fingerprint> Filter<T> {
  /// Builds a filter from byte key_li, hashing each key with `ihash::hash64`.
  ///
  /// Duplicate key_li are removed before construction. If the caller already
  /// has hash_li, use [`Filter::try_from_hashes`] or
  /// [`Filter::from_sorted_hashes`] to avoid hashing twice.
  pub fn from_keys<K: AsRef<[u8]>>(key_li: &[K]) -> Result<Self> {
    let mut scratch = Scratch::new();
    Self::from_keys_with(&mut scratch, key_li)
  }

  /// Builds a filter from byte key_li, reusing `scratch`.
  ///
  /// The hash buffer inside `scratch` is reused across partitions.
  pub fn from_keys_with<K: AsRef<[u8]>>(scratch: &mut Scratch, key_li: &[K]) -> Result<Self> {
    let mut hash_li = take(&mut scratch.hash_li);
    hash_li.clear();
    hash_li.extend(key_li.iter().map(|key| ihash::hash64(key.as_ref())));
    hash_li.sort_unstable();
    hash_li.dedup();
    let result = Self::from_sorted_hashes_with(scratch, &hash_li);
    scratch.hash_li = hash_li;
    result
  }

  /// Builds a filter from arbitrary hash_li.
  ///
  /// The input is sorted and deduplicated, so callers may pass raw hash_li.
  pub fn try_from_hashes(hash_li: impl AsRef<[u64]>) -> Result<Self> {
    let mut scratch = Scratch::new();
    Self::try_from_hashes_with(&mut scratch, hash_li)
  }

  /// Builds a filter from arbitrary hash_li, reusing `scratch`.
  pub fn try_from_hashes_with(scratch: &mut Scratch, hash_li: impl AsRef<[u64]>) -> Result<Self> {
    let mut buf = take(&mut scratch.hash_li);
    buf.clear();
    buf.extend_from_slice(hash_li.as_ref());
    buf.sort_unstable();
    buf.dedup();
    let result = Self::from_sorted_hashes_with(scratch, &buf);
    scratch.hash_li = buf;
    result
  }

  /// Builds a filter from strictly increasing hash_li, without copying them.
  pub fn from_sorted_hashes(hash_li: &[u64]) -> Result<Self> {
    let mut scratch = Scratch::new();
    Self::from_sorted_hashes_with(&mut scratch, hash_li)
  }

  /// Builds a filter from strictly increasing hash_li, reusing `scratch`.
  pub fn from_sorted_hashes_with(scratch: &mut Scratch, hash_li: &[u64]) -> Result<Self> {
    if hash_li.windows(2).any(|w| w[0] >= w[1]) {
      return Err(Error::NotSorted);
    }
    let (desc, fingerprint_li) = build::build(scratch, hash_li)?;
    Self::from_boxed(hash_li.len() as u32, desc, fingerprint_li)
  }

  /// Returns whether `hash` is probably present.
  ///
  /// `hash` must be the `ihash::hash64` of the key. For byte key_li, use
  /// [`Filter::contains_key`].
  #[inline(always)]
  pub fn contains(&self, hash: u64) -> bool {
    query::contains(hash, &self.desc, &self.fingerprint_li)
  }

  /// Returns whether `key` is probably present, hashing it with `ihash::hash64`.
  #[inline(always)]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains(ihash::hash64(key))
  }

  /// Reconstructs an owned filter from a caller-supplied descriptor and fingerprint box.
  ///
  /// The caller must verify the enclosing block checksum before calling this.
  /// Only layout and length are validated.
  pub fn from_parts(
    n: u32,
    seed: u64,
    seg_len: u32,
    seg_count_len: u32,
    fingerprint_li: Box<[T]>,
  ) -> Result<Self> {
    let desc = desc_for(n, seed, seg_len, seg_count_len, fingerprint_li.len())?;
    Self::from_boxed(n, desc, fingerprint_li)
  }

  /// Batch query over raw byte keys using 4-way interleaving without temporary allocation.
  ///
  /// The common prefix of `key_li` and `out` is processed; entries beyond it
  /// are left untouched.
  #[inline]
  pub fn contains_keys<K: AsRef<[u8]>>(&self, key_li: &[K], out: &mut [bool]) {
    query::contains_keys(key_li, out, &self.desc, &self.fingerprint_li);
  }

  /// Batch query. Results are written to `out`.
  ///
  /// The common prefix of `hash_li` and `out` is processed; entries beyond it
  /// are left untouched.
  #[inline]
  pub fn contains_batch(&self, hash_li: &[u64], out: &mut [bool]) {
    query::contains_batch(hash_li, out, &self.desc, &self.fingerprint_li);
  }

  /// Batch query returning a fresh vector.
  #[inline]
  pub fn contains_batch_vec(&self, hash_li: &[u64]) -> Vec<bool> {
    let mut out = vec![false; hash_li.len()];
    self.contains_batch(hash_li, &mut out);
    out
  }

  /// Borrows the filter without copying.
  #[inline(always)]
  pub fn as_ref(&self) -> Ref<'_, T> {
    Ref {
      n: self.n,
      desc: self.desc,
      fingerprint_li: &self.fingerprint_li,
    }
  }

  /// Number of inserted hash_li.
  #[inline(always)]
  pub fn len(&self) -> usize {
    self.n as usize
  }

  /// True when the filter holds no hash_li.
  #[inline(always)]
  pub fn is_empty(&self) -> bool {
    self.n == 0
  }

  /// Descriptor used by the filter.
  #[inline(always)]
  pub fn desc(&self) -> Desc {
    self.desc
  }

  /// Raw fingerprint_li.
  #[inline(always)]
  pub fn fingerprint_li(&self) -> &[T] {
    &self.fingerprint_li
  }

  /// Fingerprint bits per inserted hash.
  #[inline]
  pub fn bits_per_key(&self) -> f64 {
    if self.n == 0 {
      return 0.0;
    }
    (size_of_val(&*self.fingerprint_li) * 8) as f64 / self.n as f64
  }

  /// Exposed fingerprint bytes, excluding caller-owned framing and checksum.
  #[inline(always)]
  pub fn bytes(&self) -> usize {
    size_of_val(&*self.fingerprint_li)
  }

  /// Peak bytes allocated while building a filter for `key_cnt` keys.
  ///
  /// Covers the owned fingerprint array and construction scratch buffers but
  /// excludes any caller-owned input hash slice. Returns `None` when the key
  /// count exceeds the supported layout range.
  pub fn build_peak_bytes(key_cnt: usize) -> Option<usize> {
    if key_cnt == 0 {
      return Some(0);
    }
    let desc = Desc::for_size(key_cnt).ok()?;
    let fp_len = desc.fingerprint_len();
    let seg_count = usize::try_from(desc.seg_count_len / desc.seg_len).ok()?;
    let block_bits = seg_count
      .checked_mul(2)?
      .checked_add(2)?
      .checked_next_power_of_two()?
      .trailing_zeros()
      .max(1);
    let start_pos_len = 1usize.checked_shl(block_bits)?;
    let scratch_byte = fp_len
      .checked_mul(size_of::<u32>() + 1 + size_of::<u64>())?
      .checked_add(key_cnt.checked_mul(2)?.checked_add(1)?)?
      .checked_add(key_cnt.checked_add(1)?.checked_mul(size_of::<u64>())?)?
      .checked_add(start_pos_len.checked_mul(size_of::<usize>())?)?;
    scratch_byte.checked_add(fp_len.checked_mul(size_of::<T>())?)
  }

  #[inline]
  fn from_boxed(n: u32, desc: Desc, fingerprint_li: Box<[T]>) -> Result<Self> {
    validate_parts(n, &desc, fingerprint_li.len())?;
    Ok(Self {
      n,
      desc,
      fingerprint_li,
    })
  }
}

impl<'a, T: Fingerprint> Ref<'a, T> {
  /// Borrows a filter from a caller-owned descriptor and fingerprint slice.
  ///
  /// The caller must verify the enclosing block before calling this. Only
  /// layout and length are checked.
  pub fn from_parts(
    n: u32,
    seed: u64,
    seg_len: u32,
    seg_count_len: u32,
    fingerprint_li: &'a [T],
  ) -> Result<Self> {
    let desc = desc_for(n, seed, seg_len, seg_count_len, fingerprint_li.len())?;
    validate_parts(n, &desc, fingerprint_li.len())?;
    Ok(Self {
      n,
      desc,
      fingerprint_li,
    })
  }

  /// Returns whether `hash` is probably present.
  ///
  /// `hash` must be the `ihash::hash64` of the key. For byte key_li, use
  /// [`Ref::contains_key`].
  #[inline(always)]
  pub fn contains(&self, hash: u64) -> bool {
    query::contains(hash, &self.desc, self.fingerprint_li)
  }

  /// Returns whether `key` is probably present, hashing it with `ihash::hash64`.
  #[inline(always)]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains(ihash::hash64(key))
  }

  /// Batch query over raw byte keys using 4-way interleaving without temporary allocation.
  ///
  /// The common prefix of `key_li` and `out` is processed; entries beyond it
  /// are left untouched.
  #[inline]
  pub fn contains_keys<K: AsRef<[u8]>>(&self, key_li: &[K], out: &mut [bool]) {
    query::contains_keys(key_li, out, &self.desc, self.fingerprint_li);
  }

  /// Exposed fingerprint bytes, excluding caller-owned framing and checksum.
  #[inline(always)]
  pub fn bytes(&self) -> usize {
    size_of_val(self.fingerprint_li)
  }

  /// Batch query. Results are written to `out`.
  #[inline]
  pub fn contains_batch(&self, hash_li: &[u64], out: &mut [bool]) {
    query::contains_batch(hash_li, out, &self.desc, self.fingerprint_li);
  }

  /// Number of inserted hash_li.
  #[inline(always)]
  pub fn len(&self) -> usize {
    self.n as usize
  }

  /// True when the filter holds no hash_li.
  #[inline(always)]
  pub fn is_empty(&self) -> bool {
    self.n == 0
  }

  /// Descriptor used by the filter.
  #[inline(always)]
  pub fn desc(&self) -> Desc {
    self.desc
  }

  /// Raw fingerprint_li.
  #[inline(always)]
  pub fn fingerprint_li(&self) -> &'a [T] {
    self.fingerprint_li
  }

  /// Fingerprint bits per inserted hash.
  #[inline]
  pub fn bits_per_key(&self) -> f64 {
    if self.n == 0 {
      return 0.0;
    }
    (size_of_val(self.fingerprint_li) * 8) as f64 / self.n as f64
  }
}

#[inline]
fn desc_for(n: u32, seed: u64, seg_len: u32, seg_count_len: u32, fp_len: usize) -> Result<Desc> {
  if n == 0 {
    if fp_len != 0 {
      return Err(Error::LengthMismatch);
    }
    return Ok(Desc::default());
  }
  Desc::new(seed, seg_len, seg_count_len)
}

#[inline]
fn validate_parts(n: u32, desc: &Desc, fp_len: usize) -> Result<()> {
  if n == 0 {
    if fp_len != 0 {
      return Err(Error::LengthMismatch);
    }
    return Ok(());
  }
  if !desc.validate(fp_len) {
    return Err(Error::InvalidLayout);
  }
  let expected = desc.fingerprint_len();
  if fp_len != expected {
    return Err(Error::LengthMismatch);
  }
  if n as usize > fp_len {
    return Err(Error::LengthMismatch);
  }
  Ok(())
}
