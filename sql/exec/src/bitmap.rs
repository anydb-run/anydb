//! Packed `Vec<u64>` / `[u64]` word-bitmap helpers shared across executor operators.

#[inline]
pub(crate) fn bitmap_get(bits: &[u64], idx: usize) -> bool {
  bits
    .get(idx >> 6)
    .is_some_and(|word| (word & (1_u64 << (idx & 63))) != 0)
}

#[inline]
pub(crate) fn bitmap_set(bits: &mut [u64], idx: usize) {
  if let Some(word) = bits.get_mut(idx >> 6) {
    *word |= 1_u64 << (idx & 63);
  }
}

#[inline]
pub(crate) fn bitmap_clear(bits: &mut [u64], idx: usize) {
  if let Some(word) = bits.get_mut(idx >> 6) {
    *word &= !(1_u64 << (idx & 63));
  }
}

#[inline]
pub(crate) fn bitmap_resize_clear(bits: &mut Vec<u64>, bit_len: usize) {
  let words = bit_len.div_ceil(64);
  bits.clear();
  bits.resize(words, 0);
}

#[inline]
pub(crate) fn bitmap_grow_zero(bits: &mut Vec<u64>, bit_len: usize) {
  let words = bit_len.div_ceil(64);
  if bits.len() < words {
    bits.resize(words, 0);
  }
}

#[inline]
pub(crate) fn bitmap_all_ones(bit_len: usize) -> Vec<u64> {
  let words = bit_len.div_ceil(64);
  let mut mask = vec![u64::MAX; words];
  let tail = bit_len & 63;
  if tail != 0
    && let Some(last) = mask.last_mut()
  {
    *last = (1_u64 << tail) - 1;
  }
  mask
}
