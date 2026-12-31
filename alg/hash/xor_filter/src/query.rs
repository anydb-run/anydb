use crate::{
  Desc,
  filter::Fingerprint,
  hash::{hash_of_hash, mix_key},
};

/// Returns whether `hash` is probably present.
#[inline(always)]
pub(crate) fn contains<T: Fingerprint>(hash: u64, desc: &Desc, fingerprint_li: &[T]) -> bool {
  if fingerprint_li.is_empty() {
    return false;
  }
  let mixed = mix_key(hash, desc.seed);
  let fp = T::from_hash(mixed);
  let (h0, h1, h2) = hash_of_hash(mixed, desc.seg_len, desc.seg_len - 1, desc.seg_count_len);
  // SAFETY: the descriptor is validated against the fingerprint length at
  // construction, so all three slots are in bounds.
  let got = unsafe {
    *fingerprint_li.get_unchecked(h0 as usize)
      ^ *fingerprint_li.get_unchecked(h1 as usize)
      ^ *fingerprint_li.get_unchecked(h2 as usize)
  };
  fp == got
}

/// Four-way interleaved batch query, hiding memory latency.
#[inline(always)]
pub(crate) fn contains_4<T: Fingerprint>(
  hash_li: [u64; 4],
  desc: &Desc,
  fingerprint_li: &[T],
) -> [bool; 4] {
  let [a, b, c, d] = hash_li;
  let ha = mix_key(a, desc.seed);
  let hb = mix_key(b, desc.seed);
  let hc = mix_key(c, desc.seed);
  let hd = mix_key(d, desc.seed);
  let fa = T::from_hash(ha);
  let fb = T::from_hash(hb);
  let fc = T::from_hash(hc);
  let fd = T::from_hash(hd);

  let (a0, a1, a2) = hash_of_hash(ha, desc.seg_len, desc.seg_len - 1, desc.seg_count_len);
  let (b0, b1, b2) = hash_of_hash(hb, desc.seg_len, desc.seg_len - 1, desc.seg_count_len);
  let (c0, c1, c2) = hash_of_hash(hc, desc.seg_len, desc.seg_len - 1, desc.seg_count_len);
  let (d0, d1, d2) = hash_of_hash(hd, desc.seg_len, desc.seg_len - 1, desc.seg_count_len);

  // SAFETY: same bounds argument as `contains`.
  unsafe {
    let a0 = *fingerprint_li.get_unchecked(a0 as usize);
    let b0 = *fingerprint_li.get_unchecked(b0 as usize);
    let c0 = *fingerprint_li.get_unchecked(c0 as usize);
    let d0 = *fingerprint_li.get_unchecked(d0 as usize);
    let a1 = *fingerprint_li.get_unchecked(a1 as usize);
    let b1 = *fingerprint_li.get_unchecked(b1 as usize);
    let c1 = *fingerprint_li.get_unchecked(c1 as usize);
    let d1 = *fingerprint_li.get_unchecked(d1 as usize);
    let a2 = *fingerprint_li.get_unchecked(a2 as usize);
    let b2 = *fingerprint_li.get_unchecked(b2 as usize);
    let c2 = *fingerprint_li.get_unchecked(c2 as usize);
    let d2 = *fingerprint_li.get_unchecked(d2 as usize);
    [
      fa == (a0 ^ a1 ^ a2),
      fb == (b0 ^ b1 ^ b2),
      fc == (c0 ^ c1 ^ c2),
      fd == (d0 ^ d1 ^ d2),
    ]
  }
}

/// Batch query with four-way interleaving and a scalar tail.
#[inline]
pub(crate) fn contains_batch<T: Fingerprint>(
  hash_li: &[u64],
  out: &mut [bool],
  desc: &Desc,
  fingerprint_li: &[T],
) {
  let n = hash_li.len().min(out.len());
  if fingerprint_li.is_empty() {
    out[..n].fill(false);
    return;
  }
  let (head, tail) = hash_li[..n].as_chunks::<4>();
  let (out_head, out_tail) = out[..n].as_chunks_mut::<4>();
  for (chunk, result) in head.iter().zip(out_head.iter_mut()) {
    *result = contains_4(*chunk, desc, fingerprint_li);
  }
  for (hash, result) in tail.iter().zip(out_tail.iter_mut()) {
    *result = contains(*hash, desc, fingerprint_li);
  }
}

/// Four-way interleaved batch query over raw byte keys.
#[inline]
pub(crate) fn contains_keys<K: AsRef<[u8]>, T: Fingerprint>(
  key_li: &[K],
  out: &mut [bool],
  desc: &Desc,
  fingerprint_li: &[T],
) {
  let n = key_li.len().min(out.len());
  if fingerprint_li.is_empty() {
    out[..n].fill(false);
    return;
  }
  let (head, tail) = key_li[..n].as_chunks::<4>();
  let (out_head, out_tail) = out[..n].as_chunks_mut::<4>();
  for (chunk, result) in head.iter().zip(out_head.iter_mut()) {
    let hash_li = [
      ihash::hash64(chunk[0].as_ref()),
      ihash::hash64(chunk[1].as_ref()),
      ihash::hash64(chunk[2].as_ref()),
      ihash::hash64(chunk[3].as_ref()),
    ];
    *result = contains_4(hash_li, desc, fingerprint_li);
  }
  for (key, result) in tail.iter().zip(out_tail.iter_mut()) {
    *result = contains(ihash::hash64(key.as_ref()), desc, fingerprint_li);
  }
}
