//! Register-accumulated L1d-tiled multi-parity Cauchy Reed-Solomon kernels.
//!
//! Batches 2..=4 source columns in SIMD registers per parity group so each
//! data byte is loaded and nibble-split once, and parity tiles are written
//! with minimal read-modify-write traffic (`0` RMW for `k <= 4`).

use fearless_simd::{Simd, SimdBase, u8x32};

use crate::simd::{L1_TILE_BYTES, load_lut_pair, nibble_lut_apply, scalar_mul_byte};

type LutPair<S> = (u8x32<S>, u8x32<S>);

#[inline(always)]
fn acc_col_2<S: Simd>(
  simd: S,
  mask: u8x32<S>,
  luts: (Option<LutPair<S>>, LutPair<S>),
  src: &[u8; 32],
) -> (u8x32<S>, u8x32<S>) {
  let v = u8x32::load_array_ref(simd, src);
  let lo = v & mask;
  let hi = v >> 4;
  let r0 = match luts.0 {
    None => v,
    Some((l, h)) => nibble_lut_apply(l, h, lo, hi),
  };
  let r1 = nibble_lut_apply(luts.1.0, luts.1.1, lo, hi);
  (r0, r1)
}

#[inline(always)]
fn acc_col_3<S: Simd>(
  simd: S,
  mask: u8x32<S>,
  luts: (Option<LutPair<S>>, LutPair<S>, LutPair<S>),
  src: &[u8; 32],
) -> (u8x32<S>, u8x32<S>, u8x32<S>) {
  let v = u8x32::load_array_ref(simd, src);
  let lo = v & mask;
  let hi = v >> 4;
  let r0 = match luts.0 {
    None => v,
    Some((l, h)) => nibble_lut_apply(l, h, lo, hi),
  };
  let r1 = nibble_lut_apply(luts.1.0, luts.1.1, lo, hi);
  let r2 = nibble_lut_apply(luts.2.0, luts.2.1, lo, hi);
  (r0, r1, r2)
}

#[inline(always)]
fn store_pair<S: Simd, const ADD: bool>(
  simd: S,
  r0: u8x32<S>,
  r1: u8x32<S>,
  d0: &mut [u8; 32],
  d1: &mut [u8; 32],
) {
  if ADD {
    (r0 ^ u8x32::load_array_ref(simd, d0)).store_array(d0);
    (r1 ^ u8x32::load_array_ref(simd, d1)).store_array(d1);
  } else {
    r0.store_array(d0);
    r1.store_array(d1);
  }
}

#[inline(always)]
fn store_triple<S: Simd, const ADD: bool>(
  simd: S,
  r0: u8x32<S>,
  r1: u8x32<S>,
  r2: u8x32<S>,
  d0: &mut [u8; 32],
  d1: &mut [u8; 32],
  d2: &mut [u8; 32],
) {
  if ADD {
    (r0 ^ u8x32::load_array_ref(simd, d0)).store_array(d0);
    (r1 ^ u8x32::load_array_ref(simd, d1)).store_array(d1);
    (r2 ^ u8x32::load_array_ref(simd, d2)).store_array(d2);
  } else {
    r0.store_array(d0);
    r1.store_array(d1);
    r2.store_array(d2);
  }
}

#[inline(always)]
fn tail_2<const FIRST_XOR: bool, const ADD: bool>(
  src: &[u8],
  c: [u8; 2],
  p0: &mut [u8],
  p1: &mut [u8],
) {
  for ((&b, o0), o1) in src.iter().zip(p0.iter_mut()).zip(p1.iter_mut()) {
    let v0 = if FIRST_XOR {
      b
    } else {
      scalar_mul_byte(c[0], b)
    };
    let v1 = scalar_mul_byte(c[1], b);
    if ADD {
      *o0 ^= v0;
      *o1 ^= v1;
    } else {
      *o0 = v0;
      *o1 = v1;
    }
  }
}

#[inline(always)]
fn tail_3<const FIRST_XOR: bool, const ADD: bool>(
  src: &[u8],
  c: [u8; 3],
  p0: &mut [u8],
  p1: &mut [u8],
  p2: &mut [u8],
) {
  for (((&b, o0), o1), o2) in src
    .iter()
    .zip(p0.iter_mut())
    .zip(p1.iter_mut())
    .zip(p2.iter_mut())
  {
    let v0 = if FIRST_XOR {
      b
    } else {
      scalar_mul_byte(c[0], b)
    };
    let v1 = scalar_mul_byte(c[1], b);
    let v2 = scalar_mul_byte(c[2], b);
    if ADD {
      *o0 ^= v0;
      *o1 ^= v1;
      *o2 ^= v2;
    } else {
      *o0 = v0;
      *o1 = v1;
      *o2 = v2;
    }
  }
}

#[inline(always)]
fn luts2<S: Simd, const FIRST_XOR: bool>(simd: S, c: [u8; 2]) -> (Option<LutPair<S>>, LutPair<S>) {
  (
    (!FIRST_XOR).then(|| load_lut_pair(simd, c[0])),
    load_lut_pair(simd, c[1]),
  )
}

#[inline(always)]
fn luts3<S: Simd, const FIRST_XOR: bool>(
  simd: S,
  c: [u8; 3],
) -> (Option<LutPair<S>>, LutPair<S>, LutPair<S>) {
  (
    (!FIRST_XOR).then(|| load_lut_pair(simd, c[0])),
    load_lut_pair(simd, c[1]),
    load_lut_pair(simd, c[2]),
  )
}

#[inline(always)]
fn batch_1x2<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: &[u8],
  c: [u8; 2],
  p0: &mut [u8],
  p1: &mut [u8],
) {
  let l0 = luts2::<_, FIRST_XOR>(simd, c);
  let (c0, t0) = s.as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  for ((a, o0), o1) in c0.iter().zip(d0.iter_mut()).zip(d1.iter_mut()) {
    let (r0, r1) = acc_col_2(simd, mask, l0, a);
    store_pair::<_, ADD>(simd, r0, r1, o0, o1);
  }
  tail_2::<FIRST_XOR, ADD>(t0, c, td0, td1);
}

#[inline(always)]
fn batch_2x2<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: [&[u8]; 2],
  c: [[u8; 2]; 2],
  p0: &mut [u8],
  p1: &mut [u8],
) {
  let (l0, l1) = (
    luts2::<_, FIRST_XOR>(simd, c[0]),
    luts2::<_, FIRST_XOR>(simd, c[1]),
  );
  let (c0, t0) = s[0].as_chunks::<32>();
  let (c1, t1) = s[1].as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  for (((a, b), o0), o1) in c0.iter().zip(c1).zip(d0.iter_mut()).zip(d1.iter_mut()) {
    let (a0, a1) = acc_col_2(simd, mask, l0, a);
    let (b0, b1) = acc_col_2(simd, mask, l1, b);
    store_pair::<_, ADD>(simd, a0 ^ b0, a1 ^ b1, o0, o1);
  }
  tail_2::<FIRST_XOR, ADD>(t0, c[0], td0, td1);
  tail_2::<FIRST_XOR, true>(t1, c[1], td0, td1);
}

#[inline(always)]
fn batch_3x2<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: [&[u8]; 3],
  c: [[u8; 2]; 3],
  p0: &mut [u8],
  p1: &mut [u8],
) {
  let (l0, l1, l2) = (
    luts2::<_, FIRST_XOR>(simd, c[0]),
    luts2::<_, FIRST_XOR>(simd, c[1]),
    luts2::<_, FIRST_XOR>(simd, c[2]),
  );
  let (c0, t0) = s[0].as_chunks::<32>();
  let (c1, t1) = s[1].as_chunks::<32>();
  let (c2, t2) = s[2].as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  for ((((a, b), cc), o0), o1) in c0
    .iter()
    .zip(c1)
    .zip(c2)
    .zip(d0.iter_mut())
    .zip(d1.iter_mut())
  {
    let (a0, a1) = acc_col_2(simd, mask, l0, a);
    let (b0, b1) = acc_col_2(simd, mask, l1, b);
    let (e0, e1) = acc_col_2(simd, mask, l2, cc);
    store_pair::<_, ADD>(simd, a0 ^ b0 ^ e0, a1 ^ b1 ^ e1, o0, o1);
  }
  tail_2::<FIRST_XOR, ADD>(t0, c[0], td0, td1);
  tail_2::<FIRST_XOR, true>(t1, c[1], td0, td1);
  tail_2::<FIRST_XOR, true>(t2, c[2], td0, td1);
}

#[inline(always)]
fn batch_4x2<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: [&[u8]; 4],
  c: [[u8; 2]; 4],
  p0: &mut [u8],
  p1: &mut [u8],
) {
  let (l0, l1, l2, l3) = (
    luts2::<_, FIRST_XOR>(simd, c[0]),
    luts2::<_, FIRST_XOR>(simd, c[1]),
    luts2::<_, FIRST_XOR>(simd, c[2]),
    luts2::<_, FIRST_XOR>(simd, c[3]),
  );
  let (c0, t0) = s[0].as_chunks::<32>();
  let (c1, t1) = s[1].as_chunks::<32>();
  let (c2, t2) = s[2].as_chunks::<32>();
  let (c3, t3) = s[3].as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  for (((((a, b), cc), dd), o0), o1) in c0
    .iter()
    .zip(c1)
    .zip(c2)
    .zip(c3)
    .zip(d0.iter_mut())
    .zip(d1.iter_mut())
  {
    let (a0, a1) = acc_col_2(simd, mask, l0, a);
    let (b0, b1) = acc_col_2(simd, mask, l1, b);
    let (e0, e1) = acc_col_2(simd, mask, l2, cc);
    let (f0, f1) = acc_col_2(simd, mask, l3, dd);
    store_pair::<_, ADD>(simd, a0 ^ b0 ^ e0 ^ f0, a1 ^ b1 ^ e1 ^ f1, o0, o1);
  }
  tail_2::<FIRST_XOR, ADD>(t0, c[0], td0, td1);
  tail_2::<FIRST_XOR, true>(t1, c[1], td0, td1);
  tail_2::<FIRST_XOR, true>(t2, c[2], td0, td1);
  tail_2::<FIRST_XOR, true>(t3, c[3], td0, td1);
}

#[inline(always)]
fn batch_1x3<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: &[u8],
  c: [u8; 3],
  p0: &mut [u8],
  p1: &mut [u8],
  p2: &mut [u8],
) {
  let l0 = luts3::<_, FIRST_XOR>(simd, c);
  let (c0, t0) = s.as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  let (d2, td2) = p2.as_chunks_mut::<32>();
  for (((a, o0), o1), o2) in c0
    .iter()
    .zip(d0.iter_mut())
    .zip(d1.iter_mut())
    .zip(d2.iter_mut())
  {
    let (r0, r1, r2) = acc_col_3(simd, mask, l0, a);
    store_triple::<_, ADD>(simd, r0, r1, r2, o0, o1, o2);
  }
  tail_3::<FIRST_XOR, ADD>(t0, c, td0, td1, td2);
}

#[inline(always)]
fn batch_2x3<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: [&[u8]; 2],
  c: [[u8; 3]; 2],
  p0: &mut [u8],
  p1: &mut [u8],
  p2: &mut [u8],
) {
  let (l0, l1) = (
    luts3::<_, FIRST_XOR>(simd, c[0]),
    luts3::<_, FIRST_XOR>(simd, c[1]),
  );
  let (c0, t0) = s[0].as_chunks::<32>();
  let (c1, t1) = s[1].as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  let (d2, td2) = p2.as_chunks_mut::<32>();
  for ((((a, b), o0), o1), o2) in c0
    .iter()
    .zip(c1)
    .zip(d0.iter_mut())
    .zip(d1.iter_mut())
    .zip(d2.iter_mut())
  {
    let (a0, a1, a2) = acc_col_3(simd, mask, l0, a);
    let (b0, b1, b2) = acc_col_3(simd, mask, l1, b);
    store_triple::<_, ADD>(simd, a0 ^ b0, a1 ^ b1, a2 ^ b2, o0, o1, o2);
  }
  tail_3::<FIRST_XOR, ADD>(t0, c[0], td0, td1, td2);
  tail_3::<FIRST_XOR, true>(t1, c[1], td0, td1, td2);
}

#[inline(always)]
fn batch_3x3<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: [&[u8]; 3],
  c: [[u8; 3]; 3],
  p0: &mut [u8],
  p1: &mut [u8],
  p2: &mut [u8],
) {
  let (l0, l1, l2) = (
    luts3::<_, FIRST_XOR>(simd, c[0]),
    luts3::<_, FIRST_XOR>(simd, c[1]),
    luts3::<_, FIRST_XOR>(simd, c[2]),
  );
  let (c0, t0) = s[0].as_chunks::<32>();
  let (c1, t1) = s[1].as_chunks::<32>();
  let (c2, t2) = s[2].as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  let (d2, td2) = p2.as_chunks_mut::<32>();
  for (((((a, b), cc), o0), o1), o2) in c0
    .iter()
    .zip(c1)
    .zip(c2)
    .zip(d0.iter_mut())
    .zip(d1.iter_mut())
    .zip(d2.iter_mut())
  {
    let (a0, a1, a2) = acc_col_3(simd, mask, l0, a);
    let (b0, b1, b2) = acc_col_3(simd, mask, l1, b);
    let (e0, e1, e2) = acc_col_3(simd, mask, l2, cc);
    store_triple::<_, ADD>(simd, a0 ^ b0 ^ e0, a1 ^ b1 ^ e1, a2 ^ b2 ^ e2, o0, o1, o2);
  }
  tail_3::<FIRST_XOR, ADD>(t0, c[0], td0, td1, td2);
  tail_3::<FIRST_XOR, true>(t1, c[1], td0, td1, td2);
  tail_3::<FIRST_XOR, true>(t2, c[2], td0, td1, td2);
}

#[inline(always)]
fn batch_4x3<S: Simd, const FIRST_XOR: bool, const ADD: bool>(
  simd: S,
  mask: u8x32<S>,
  s: [&[u8]; 4],
  c: [[u8; 3]; 4],
  p0: &mut [u8],
  p1: &mut [u8],
  p2: &mut [u8],
) {
  let (l0, l1, l2, l3) = (
    luts3::<_, FIRST_XOR>(simd, c[0]),
    luts3::<_, FIRST_XOR>(simd, c[1]),
    luts3::<_, FIRST_XOR>(simd, c[2]),
    luts3::<_, FIRST_XOR>(simd, c[3]),
  );
  let (c0, t0) = s[0].as_chunks::<32>();
  let (c1, t1) = s[1].as_chunks::<32>();
  let (c2, t2) = s[2].as_chunks::<32>();
  let (c3, t3) = s[3].as_chunks::<32>();
  let (d0, td0) = p0.as_chunks_mut::<32>();
  let (d1, td1) = p1.as_chunks_mut::<32>();
  let (d2, td2) = p2.as_chunks_mut::<32>();
  for ((((((a, b), cc), dd), o0), o1), o2) in c0
    .iter()
    .zip(c1)
    .zip(c2)
    .zip(c3)
    .zip(d0.iter_mut())
    .zip(d1.iter_mut())
    .zip(d2.iter_mut())
  {
    let (a0, a1, a2) = acc_col_3(simd, mask, l0, a);
    let (b0, b1, b2) = acc_col_3(simd, mask, l1, b);
    let (e0, e1, e2) = acc_col_3(simd, mask, l2, cc);
    let (f0, f1, f2) = acc_col_3(simd, mask, l3, dd);
    store_triple::<_, ADD>(
      simd,
      a0 ^ b0 ^ e0 ^ f0,
      a1 ^ b1 ^ e1 ^ f1,
      a2 ^ b2 ^ e2 ^ f2,
      o0,
      o1,
      o2,
    );
  }
  tail_3::<FIRST_XOR, ADD>(t0, c[0], td0, td1, td2);
  tail_3::<FIRST_XOR, true>(t1, c[1], td0, td1, td2);
  tail_3::<FIRST_XOR, true>(t2, c[2], td0, td1, td2);
  tail_3::<FIRST_XOR, true>(t3, c[3], td0, td1, td2);
}

/// Fused L1d-tiled encoder producing 2 parity shards in register-accumulated batches of up to 4.
pub(crate) fn encode_2_tiled_impl<S: Simd, const FIRST_XOR: bool>(
  simd: S,
  data_li: &[&[u8]],
  coeff_li: &[[u8; 2]],
  p0: &mut [u8],
  p1: &mut [u8],
) {
  let len = p0.len();
  let total = data_li.len();
  let mask = u8x32::splat(simd, 0x0f);
  for off in (0..len).step_by(L1_TILE_BYTES) {
    let end = (off + L1_TILE_BYTES).min(len);
    let d0 = &mut p0[off..end];
    let d1 = &mut p1[off..end];
    let mut pos = 0_usize;
    while pos + 4 <= total {
      let s = [
        &data_li[pos][off..end],
        &data_li[pos + 1][off..end],
        &data_li[pos + 2][off..end],
        &data_li[pos + 3][off..end],
      ];
      let c = [
        coeff_li[pos],
        coeff_li[pos + 1],
        coeff_li[pos + 2],
        coeff_li[pos + 3],
      ];
      if pos == 0 {
        batch_4x2::<_, FIRST_XOR, false>(simd, mask, s, c, d0, d1);
      } else {
        batch_4x2::<_, FIRST_XOR, true>(simd, mask, s, c, d0, d1);
      }
      pos += 4;
    }
    match total - pos {
      3 => {
        let s = [
          &data_li[pos][off..end],
          &data_li[pos + 1][off..end],
          &data_li[pos + 2][off..end],
        ];
        let c = [coeff_li[pos], coeff_li[pos + 1], coeff_li[pos + 2]];
        if pos == 0 {
          batch_3x2::<_, FIRST_XOR, false>(simd, mask, s, c, d0, d1);
        } else {
          batch_3x2::<_, FIRST_XOR, true>(simd, mask, s, c, d0, d1);
        }
      }
      2 => {
        let s = [&data_li[pos][off..end], &data_li[pos + 1][off..end]];
        let c = [coeff_li[pos], coeff_li[pos + 1]];
        if pos == 0 {
          batch_2x2::<_, FIRST_XOR, false>(simd, mask, s, c, d0, d1);
        } else {
          batch_2x2::<_, FIRST_XOR, true>(simd, mask, s, c, d0, d1);
        }
      }
      1 => {
        if pos == 0 {
          batch_1x2::<_, FIRST_XOR, false>(
            simd,
            mask,
            &data_li[pos][off..end],
            coeff_li[pos],
            d0,
            d1,
          );
        } else {
          batch_1x2::<_, FIRST_XOR, true>(
            simd,
            mask,
            &data_li[pos][off..end],
            coeff_li[pos],
            d0,
            d1,
          );
        }
      }
      _ => {}
    }
  }
}

/// Fused L1d-tiled encoder producing 3 parity shards in register-accumulated batches of up to 4.
pub(crate) fn encode_3_tiled_impl<S: Simd, const FIRST_XOR: bool>(
  simd: S,
  data_li: &[&[u8]],
  coeff_li: &[[u8; 3]],
  p0: &mut [u8],
  p1: &mut [u8],
  p2: &mut [u8],
) {
  let len = p0.len();
  let total = data_li.len();
  let mask = u8x32::splat(simd, 0x0f);
  for off in (0..len).step_by(L1_TILE_BYTES) {
    let end = (off + L1_TILE_BYTES).min(len);
    let d0 = &mut p0[off..end];
    let d1 = &mut p1[off..end];
    let d2 = &mut p2[off..end];
    let mut pos = 0_usize;
    while pos + 4 <= total {
      let s = [
        &data_li[pos][off..end],
        &data_li[pos + 1][off..end],
        &data_li[pos + 2][off..end],
        &data_li[pos + 3][off..end],
      ];
      let c = [
        coeff_li[pos],
        coeff_li[pos + 1],
        coeff_li[pos + 2],
        coeff_li[pos + 3],
      ];
      if pos == 0 {
        batch_4x3::<_, FIRST_XOR, false>(simd, mask, s, c, d0, d1, d2);
      } else {
        batch_4x3::<_, FIRST_XOR, true>(simd, mask, s, c, d0, d1, d2);
      }
      pos += 4;
    }
    match total - pos {
      3 => {
        let s = [
          &data_li[pos][off..end],
          &data_li[pos + 1][off..end],
          &data_li[pos + 2][off..end],
        ];
        let c = [coeff_li[pos], coeff_li[pos + 1], coeff_li[pos + 2]];
        if pos == 0 {
          batch_3x3::<_, FIRST_XOR, false>(simd, mask, s, c, d0, d1, d2);
        } else {
          batch_3x3::<_, FIRST_XOR, true>(simd, mask, s, c, d0, d1, d2);
        }
      }
      2 => {
        let s = [&data_li[pos][off..end], &data_li[pos + 1][off..end]];
        let c = [coeff_li[pos], coeff_li[pos + 1]];
        if pos == 0 {
          batch_2x3::<_, FIRST_XOR, false>(simd, mask, s, c, d0, d1, d2);
        } else {
          batch_2x3::<_, FIRST_XOR, true>(simd, mask, s, c, d0, d1, d2);
        }
      }
      1 => {
        if pos == 0 {
          batch_1x3::<_, FIRST_XOR, false>(
            simd,
            mask,
            &data_li[pos][off..end],
            coeff_li[pos],
            d0,
            d1,
            d2,
          );
        } else {
          batch_1x3::<_, FIRST_XOR, true>(
            simd,
            mask,
            &data_li[pos][off..end],
            coeff_li[pos],
            d0,
            d1,
            d2,
          );
        }
      }
      _ => {}
    }
  }
}
