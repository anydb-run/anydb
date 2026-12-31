//! Register-accumulated L1d-tiled 4-parity Cauchy Reed-Solomon kernel.
//!
//! Batches 2 source columns per parity RMW pass (halving parity load/store
//! traffic compared to single-column accumulation) and splits each data byte's
//! nibbles once across all 4 parity outputs.

use fearless_simd::{Simd, SimdBase, u8x32};

use crate::simd::{L1_TILE_BYTES, load_lut_pair, nibble_lut_apply, scalar_mul_byte};

type LutPair<S> = (u8x32<S>, u8x32<S>);
type LutQuad<S> = (Option<LutPair<S>>, LutPair<S>, LutPair<S>, LutPair<S>);

#[inline(always)]
fn load_luts_4<S: Simd, const FIRST_XOR: bool>(simd: S, c: [u8; 4]) -> LutQuad<S> {
  (
    (!FIRST_XOR).then(|| load_lut_pair(simd, c[0])),
    load_lut_pair(simd, c[1]),
    load_lut_pair(simd, c[2]),
    load_lut_pair(simd, c[3]),
  )
}

#[inline(always)]
fn acc_col_4<S: Simd>(
  simd: S,
  mask: u8x32<S>,
  luts: LutQuad<S>,
  src: &[u8; 32],
) -> (u8x32<S>, u8x32<S>, u8x32<S>, u8x32<S>) {
  let v = u8x32::load_array_ref(simd, src);
  let lo = v & mask;
  let hi = v >> 4;
  let r0 = match luts.0 {
    None => v,
    Some((l, h)) => nibble_lut_apply(l, h, lo, hi),
  };
  let r1 = nibble_lut_apply(luts.1.0, luts.1.1, lo, hi);
  let r2 = nibble_lut_apply(luts.2.0, luts.2.1, lo, hi);
  let r3 = nibble_lut_apply(luts.3.0, luts.3.1, lo, hi);
  (r0, r1, r2, r3)
}

#[inline(always)]
fn store_quad<S: Simd, const ADD: bool>(
  simd: S,
  r: (u8x32<S>, u8x32<S>, u8x32<S>, u8x32<S>),
  d0: &mut [u8; 32],
  d1: &mut [u8; 32],
  d2: &mut [u8; 32],
  d3: &mut [u8; 32],
) {
  if ADD {
    (r.0 ^ u8x32::load_array_ref(simd, d0)).store_array(d0);
    (r.1 ^ u8x32::load_array_ref(simd, d1)).store_array(d1);
    (r.2 ^ u8x32::load_array_ref(simd, d2)).store_array(d2);
    (r.3 ^ u8x32::load_array_ref(simd, d3)).store_array(d3);
  } else {
    r.0.store_array(d0);
    r.1.store_array(d1);
    r.2.store_array(d2);
    r.3.store_array(d3);
  }
}

#[inline(always)]
fn tail_4<const FIRST_XOR: bool, const ADD: bool>(
  src: &[u8],
  c: [u8; 4],
  p0: &mut [u8],
  p1: &mut [u8],
  p2: &mut [u8],
  p3: &mut [u8],
) {
  for ((((&b, o0), o1), o2), o3) in src
    .iter()
    .zip(p0.iter_mut())
    .zip(p1.iter_mut())
    .zip(p2.iter_mut())
    .zip(p3.iter_mut())
  {
    let v0 = if FIRST_XOR {
      b
    } else {
      scalar_mul_byte(c[0], b)
    };
    let v1 = scalar_mul_byte(c[1], b);
    let v2 = scalar_mul_byte(c[2], b);
    let v3 = scalar_mul_byte(c[3], b);
    if ADD {
      *o0 ^= v0;
      *o1 ^= v1;
      *o2 ^= v2;
      *o3 ^= v3;
    } else {
      *o0 = v0;
      *o1 = v1;
      *o2 = v2;
      *o3 = v3;
    }
  }
}

#[inline(always)]
fn batch_1x4<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s0: &[u8],
  c0: [u8; 4],
  p: &mut [&mut [u8]; 4],
) {
  let l0 = load_luts_4::<_, FIRST_XOR>(simd, c0);
  let (sc0, st0) = s0.as_chunks::<32>();
  let [p0, p1, p2, p3] = p;
  let (dc0, dt0) = p0.as_chunks_mut::<32>();
  let (dc1, dt1) = p1.as_chunks_mut::<32>();
  let (dc2, dt2) = p2.as_chunks_mut::<32>();
  let (dc3, dt3) = p3.as_chunks_mut::<32>();
  for ((((s, o0), o1), o2), o3) in sc0
    .iter()
    .zip(dc0.iter_mut())
    .zip(dc1.iter_mut())
    .zip(dc2.iter_mut())
    .zip(dc3.iter_mut())
  {
    let r = acc_col_4(simd, mask, l0, s);
    store_quad::<_, ADD>(simd, r, o0, o1, o2, o3);
  }
  tail_4::<FIRST_XOR, ADD>(st0, c0, dt0, dt1, dt2, dt3);
}

#[inline(always)]
fn batch_2x4<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: [&[u8]; 2],
  c: [[u8; 4]; 2],
  p: &mut [&mut [u8]; 4],
) {
  let l0 = load_luts_4::<_, FIRST_XOR>(simd, c[0]);
  let l1 = load_luts_4::<_, FIRST_XOR>(simd, c[1]);
  let (sc0, st0) = s[0].as_chunks::<32>();
  let (sc1, st1) = s[1].as_chunks::<32>();
  let [p0, p1, p2, p3] = p;
  let (dc0, dt0) = p0.as_chunks_mut::<32>();
  let (dc1, dt1) = p1.as_chunks_mut::<32>();
  let (dc2, dt2) = p2.as_chunks_mut::<32>();
  let (dc3, dt3) = p3.as_chunks_mut::<32>();
  for (((((a, b), o0), o1), o2), o3) in sc0
    .iter()
    .zip(sc1.iter())
    .zip(dc0.iter_mut())
    .zip(dc1.iter_mut())
    .zip(dc2.iter_mut())
    .zip(dc3.iter_mut())
  {
    let r0 = acc_col_4(simd, mask, l0, a);
    let r1 = acc_col_4(simd, mask, l1, b);
    store_quad::<_, ADD>(
      simd,
      (r0.0 ^ r1.0, r0.1 ^ r1.1, r0.2 ^ r1.2, r0.3 ^ r1.3),
      o0,
      o1,
      o2,
      o3,
    );
  }
  tail_4::<FIRST_XOR, ADD>(st0, c[0], dt0, dt1, dt2, dt3);
  tail_4::<FIRST_XOR, true>(st1, c[1], dt0, dt1, dt2, dt3);
}

/// Fused L1d-tiled encoder producing 4 parity shards in register-accumulated batches of up to 2.
pub(crate) fn encode_4_tiled_impl<S: Simd, const FIRST_XOR: bool>(
  simd: S,
  data_li: &[&[u8]],
  coeff_li: &[[u8; 4]],
  p: [&mut [u8]; 4],
) {
  let [p0, p1, p2, p3] = p;
  let len = p0.len();
  let total = data_li.len();
  let mask = u8x32::splat(simd, 0x0f);
  for off in (0..len).step_by(L1_TILE_BYTES) {
    let end = (off + L1_TILE_BYTES).min(len);
    let mut dst: [&mut [u8]; 4] = [
      &mut p0[off..end],
      &mut p1[off..end],
      &mut p2[off..end],
      &mut p3[off..end],
    ];
    let mut pos = 0_usize;
    while pos + 2 <= total {
      let s = [&data_li[pos][off..end], &data_li[pos + 1][off..end]];
      let c = [coeff_li[pos], coeff_li[pos + 1]];
      if pos == 0 {
        batch_2x4::<_, FIRST_XOR, false>(simd, mask, s, c, &mut dst);
      } else {
        batch_2x4::<_, FIRST_XOR, true>(simd, mask, s, c, &mut dst);
      }
      pos += 2;
    }
    if pos < total {
      if pos == 0 {
        batch_1x4::<_, FIRST_XOR, false>(
          simd,
          mask,
          &data_li[pos][off..end],
          coeff_li[pos],
          &mut dst,
        );
      } else {
        batch_1x4::<_, FIRST_XOR, true>(
          simd,
          mask,
          &data_li[pos][off..end],
          coeff_li[pos],
          &mut dst,
        );
      }
    }
  }
}
