//! Portable safe SIMD GF(2^8) slice kernels powered by `fearless_simd`.
//!
//! Uses split-nibble 128-bit in-block shuffles (`swizzle_dyn_within_blocks`),
//! mapping directly to `pshufb` on SSE/AVX2/AVX-512, `tbl` on ARM NEON, and
//! `i8x16.swizzle` on Wasm SIMD128 with zero `unsafe` code.

use fearless_simd::{Level, Simd, SimdBase, dispatch, u8x16, u8x32};

use crate::gf::{NIBBLE_HI, NIBBLE_LO};

#[inline(always)]
fn lookup_xor_chunk<S: Simd>(
  lo_lut: u8x32<S>,
  hi_lut: u8x32<S>,
  mask: u8x32<S>,
  x: u8x32<S>,
) -> u8x32<S> {
  let lo_idx = x & mask;
  let hi_idx = x >> 4;
  lo_lut.swizzle_dyn_within_blocks(lo_idx) ^ hi_lut.swizzle_dyn_within_blocks(hi_idx)
}

#[inline(always)]
fn mul_slice_impl<const ADD: bool, S: Simd>(
  simd: S,
  lo_tbl: &[u8; 16],
  hi_tbl: &[u8; 16],
  input: &[u8],
  out: &mut [u8],
) {
  let lo_lut = u8x32::block_splat(u8x16::load_array_ref(simd, lo_tbl));
  let hi_lut = u8x32::block_splat(u8x16::load_array_ref(simd, hi_tbl));
  let mask = u8x32::splat(simd, 0x0f);

  let (in_chunks, in_rem) = input.as_chunks::<32>();
  let (out_chunks, out_rem) = out.as_chunks_mut::<32>();

  for (src, dst) in in_chunks.iter().zip(out_chunks.iter_mut()) {
    let v = u8x32::load_array_ref(simd, src);
    let r = lookup_xor_chunk(lo_lut, hi_lut, mask, v);
    let result = if ADD {
      r ^ u8x32::load_array_ref(simd, dst)
    } else {
      r
    };
    result.store_array(dst);
  }

  mul_tail::<ADD>(lo_tbl, hi_tbl, in_rem, out_rem);
}

#[inline(always)]
fn mul_tail<const ADD: bool>(lo_tbl: &[u8; 16], hi_tbl: &[u8; 16], input: &[u8], out: &mut [u8]) {
  for (dst, &byte) in out.iter_mut().zip(input) {
    let lo = lo_tbl[(byte & 0x0f) as usize];
    let hi = hi_tbl[(byte >> 4) as usize];
    *dst = if ADD { *dst ^ lo ^ hi } else { lo ^ hi };
  }
}

#[inline(always)]
fn xor_slice_impl<S: Simd>(simd: S, input: &[u8], out: &mut [u8]) {
  let (in_chunks, in_rem) = input.as_chunks::<32>();
  let (out_chunks, out_rem) = out.as_chunks_mut::<32>();

  for (src, dst) in in_chunks.iter().zip(out_chunks.iter_mut()) {
    let v = u8x32::load_array_ref(simd, src);
    let acc = u8x32::load_array_ref(simd, dst);
    (acc ^ v).store_array(dst);
  }

  for (dst, &byte) in out_rem.iter_mut().zip(in_rem) {
    *dst ^= byte;
  }
}

/// Computes `out[i] = coeff * input[i]` over GF(2^8) for the overlapping prefix.
pub fn mul_slice(coeff: u8, input: &[u8], out: &mut [u8]) {
  apply::<false>(coeff, input, out);
}

/// Computes `out[i] ^= coeff * input[i]` over GF(2^8) for the overlapping prefix.
pub fn mul_add_slice(coeff: u8, input: &[u8], out: &mut [u8]) {
  apply::<true>(coeff, input, out);
}

#[inline(always)]
pub(crate) fn apply_with<const ADD: bool, S: Simd>(
  simd: S,
  coeff: u8,
  input: &[u8],
  out: &mut [u8],
) {
  let len = input.len().min(out.len());
  let input = &input[..len];
  let out = &mut out[..len];
  match coeff {
    0 if ADD => {}
    0 => out.fill(0),
    1 if ADD => xor_slice_with(simd, input, out),
    1 => out.copy_from_slice(input),
    c => {
      let lo_tbl = &NIBBLE_LO[c as usize];
      let hi_tbl = &NIBBLE_HI[c as usize];
      if len < 32 {
        return mul_tail::<ADD>(lo_tbl, hi_tbl, input, out);
      }
      mul_slice_impl::<ADD, _>(simd, lo_tbl, hi_tbl, input, out);
    }
  }
}

#[inline]
fn apply<const ADD: bool>(coeff: u8, input: &[u8], out: &mut [u8]) {
  let len = input.len().min(out.len());
  let input = &input[..len];
  let out = &mut out[..len];
  match coeff {
    0 if ADD => {}
    0 => out.fill(0),
    1 if ADD => xor_slice(input, out),
    1 => out.copy_from_slice(input),
    c => {
      let lo_tbl = &NIBBLE_LO[c as usize];
      let hi_tbl = &NIBBLE_HI[c as usize];
      if len < 32 {
        return mul_tail::<ADD>(lo_tbl, hi_tbl, input, out);
      }
      let level = Level::new();
      dispatch!(level, simd => mul_slice_impl::<ADD, _>(simd, lo_tbl, hi_tbl, input, out));
    }
  }
}

#[inline(always)]
fn xor_slice_with<S: Simd>(simd: S, input: &[u8], out: &mut [u8]) {
  if input.len() < 32 {
    for (dst, &byte) in out.iter_mut().zip(input) {
      *dst ^= byte;
    }
    return;
  }
  xor_slice_impl(simd, input, out);
}

/// Computes `out[i] ^= input[i]` over the overlapping prefix.
pub fn xor_slice(input: &[u8], out: &mut [u8]) {
  let len = input.len().min(out.len());
  let input = &input[..len];
  let out = &mut out[..len];

  if len < 32 {
    for (dst, &byte) in out.iter_mut().zip(input) {
      *dst ^= byte;
    }
    return;
  }
  let level = Level::new();
  dispatch!(level, simd => xor_slice_impl(simd, input, out));
}

/// L1d tile size keeping multi-parity accumulators and active source slice L1d-hot.
pub(crate) const L1_TILE_BYTES: usize = 4096;

#[inline(always)]
pub(crate) fn load_lut_pair<S: Simd>(simd: S, coeff: u8) -> (u8x32<S>, u8x32<S>) {
  let lo = u8x32::block_splat(u8x16::load_array_ref(simd, &NIBBLE_LO[coeff as usize]));
  let hi = u8x32::block_splat(u8x16::load_array_ref(simd, &NIBBLE_HI[coeff as usize]));
  (lo, hi)
}

#[inline(always)]
pub(crate) fn nibble_lut_apply<S: Simd>(
  lo_lut: u8x32<S>,
  hi_lut: u8x32<S>,
  lo_idx: u8x32<S>,
  hi_idx: u8x32<S>,
) -> u8x32<S> {
  lo_lut.swizzle_dyn_within_blocks(lo_idx) ^ hi_lut.swizzle_dyn_within_blocks(hi_idx)
}

#[inline(always)]
pub(crate) fn scalar_mul_byte(coeff: u8, byte: u8) -> u8 {
  NIBBLE_LO[coeff as usize][(byte & 0x0f) as usize]
    ^ NIBBLE_HI[coeff as usize][(byte >> 4) as usize]
}

#[inline(always)]
fn eval_term<S: Simd, const XOR: bool>(
  simd: S,
  lut: Option<(u8x32<S>, u8x32<S>)>,
  mask: u8x32<S>,
  src: &[u8; 32],
) -> u8x32<S> {
  let v = u8x32::load_array_ref(simd, src);
  match lut {
    None => v,
    Some((lo, hi)) => {
      if XOR {
        v
      } else {
        lookup_xor_chunk(lo, hi, mask, v)
      }
    }
  }
}

pub(crate) fn dot2_impl<S: Simd, const XOR: bool, const ADD: bool>(
  simd: S,
  term: [(u8, &[u8]); 2],
  dst: &mut [u8],
) {
  let mask = u8x32::splat(simd, 0x0f);
  let lut = (!XOR).then(|| term.map(|(c, _)| load_lut_pair(simd, c)));
  let [a, b] = term.map(|(_, s)| s.as_chunks::<32>().0);
  let (chunk, tail) = dst.as_chunks_mut::<32>();
  for ((out, a), b) in chunk.iter_mut().zip(a).zip(b) {
    let v = eval_term::<_, XOR>(simd, lut.map(|l| l[0]), mask, a)
      ^ eval_term::<_, XOR>(simd, lut.map(|l| l[1]), mask, b);
    let result = if ADD {
      v ^ u8x32::load_array_ref(simd, out)
    } else {
      v
    };
    result.store_array(out);
  }
  if !tail.is_empty() {
    let offset = chunk.len() * 32;
    if !ADD {
      tail.fill(0);
    }
    for (coeff, src) in term {
      apply_with::<true, _>(simd, coeff, &src[offset..], tail);
    }
  }
}

pub(crate) fn dot3_impl<S: Simd, const XOR: bool, const ADD: bool>(
  simd: S,
  term: [(u8, &[u8]); 3],
  dst: &mut [u8],
) {
  let mask = u8x32::splat(simd, 0x0f);
  let lut = (!XOR).then(|| term.map(|(c, _)| load_lut_pair(simd, c)));
  let [a, b, c] = term.map(|(_, s)| s.as_chunks::<32>().0);
  let (chunk, tail) = dst.as_chunks_mut::<32>();
  for (((out, a), b), c) in chunk.iter_mut().zip(a).zip(b).zip(c) {
    let v = eval_term::<_, XOR>(simd, lut.map(|l| l[0]), mask, a)
      ^ eval_term::<_, XOR>(simd, lut.map(|l| l[1]), mask, b)
      ^ eval_term::<_, XOR>(simd, lut.map(|l| l[2]), mask, c);
    let result = if ADD {
      v ^ u8x32::load_array_ref(simd, out)
    } else {
      v
    };
    result.store_array(out);
  }
  if !tail.is_empty() {
    let offset = chunk.len() * 32;
    if !ADD {
      tail.fill(0);
    }
    for (coeff, src) in term {
      apply_with::<true, _>(simd, coeff, &src[offset..], tail);
    }
  }
}

pub(crate) fn dot4_impl<S: Simd, const XOR: bool, const ADD: bool>(
  simd: S,
  term: [(u8, &[u8]); 4],
  dst: &mut [u8],
) {
  let mask = u8x32::splat(simd, 0x0f);
  let lut = (!XOR).then(|| term.map(|(c, _)| load_lut_pair(simd, c)));
  let [a, b, c, d] = term.map(|(_, s)| s.as_chunks::<32>().0);
  let (chunk, tail) = dst.as_chunks_mut::<32>();
  for ((((out, a), b), c), d) in chunk.iter_mut().zip(a).zip(b).zip(c).zip(d) {
    let v = eval_term::<_, XOR>(simd, lut.map(|l| l[0]), mask, a)
      ^ eval_term::<_, XOR>(simd, lut.map(|l| l[1]), mask, b)
      ^ eval_term::<_, XOR>(simd, lut.map(|l| l[2]), mask, c)
      ^ eval_term::<_, XOR>(simd, lut.map(|l| l[3]), mask, d);
    let result = if ADD {
      v ^ u8x32::load_array_ref(simd, out)
    } else {
      v
    };
    result.store_array(out);
  }
  if !tail.is_empty() {
    let offset = chunk.len() * 32;
    if !ADD {
      tail.fill(0);
    }
    for (coeff, src) in term {
      apply_with::<true, _>(simd, coeff, &src[offset..], tail);
    }
  }
}
