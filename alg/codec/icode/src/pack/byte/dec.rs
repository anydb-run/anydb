//! Byte column decoder.

use std::{
  mem::{MaybeUninit, transmute},
  ptr::from_mut,
};

use super::{BIT1, BIT2, BIT4, CONST, ESC, LO, PFOR, RAW, SMALL, SPARSE, count_packed_bit};
use crate::{
  Error, Result,
  coder::{In, varint_get_with},
  fast::Col,
  simd,
};

const fn spread1(mut x: u64) -> u64 {
  x = (x | x << 28) & 0x0000_000F_0000_000F;
  x = (x | x << 14) & 0x0003_0003_0003_0003;
  (x | x << 7) & 0x0101_0101_0101_0101
}

const LUT1: [u64; 256] = {
  let mut t = [0u64; 256];
  let mut i = 0;
  while i < 256 {
    t[i] = spread1(i as u64);
    i += 1;
  }
  t
};

#[inline(always)]
fn write_u64_uninit(dst: &mut [MaybeUninit<u8>; 8], x: u64) {
  // SAFETY: `[u8; 8]` and `[MaybeUninit<u8>; 8]` share size, alignment, and representation.
  *dst = unsafe { transmute::<[u8; 8], [MaybeUninit<u8>; 8]>(x.to_le_bytes()) };
}

#[inline(always)]
fn spread2(mut x: u64) -> u64 {
  x = (x | x << 24) & 0x0000_00FF_0000_00FF;
  x = (x | x << 12) & 0x000F_000F_000F_000F;
  (x | x << 6) & 0x0303_0303_0303_0303
}

/// Returns `(borrowed_slice, max_bound)`: when `borrowed_slice` is `None`, `dst` was
/// filled; `max_bound` gives a free proven upper bound when known without scanning.
pub(crate) fn unpack<'a>(
  inp: &mut In<'a>,
  n: usize,
  dst: &mut Vec<u8>,
) -> Result<(Option<&'a [u8]>, Option<u8>)> {
  if n < SMALL {
    return Ok((Some(inp.take(n)?), None));
  }
  let mode = inp.byte()?;
  if mode == RAW {
    return Ok((Some(inp.take(n)?), None));
  }
  let cap = n.checked_add(8).ok_or(Error::Len)?;
  inp.charge_bytes(cap)?;
  dst.clear();
  dst.reserve(cap);
  let spare = &mut dst.spare_capacity_mut()[..cap];
  let bound = match mode {
    CONST => {
      let v = inp.byte()?;
      spare[..n].fill(MaybeUninit::new(v));
      Some(v)
    }
    BIT1 => Some(unbit1(inp, n, spare)?),
    BIT2 => Some(unbit2(inp, n, spare)?),
    BIT4 => {
      let base = inp.byte()?;
      let packed = packed_read::<4>(inp, n)?;
      let max_nib = unnibble(packed, base, n, spare);
      Some(base.checked_add(max_nib).ok_or(Error::Packing)?)
    }
    PFOR => {
      unpfor(inp, n, spare)?;
      None
    }
    SPARSE => Some(unsparse(inp, n, spare)?),
    _ => return Err(Error::Packing),
  };
  // SAFETY: every branch initialized `n` bytes.
  unsafe { dst.set_len(n) };
  Ok((None, bound))
}

/// Unpacks `n` bytes into `col` (borrowing or materializing) and returns `(slice, max_bound)`.
#[inline(always)]
pub(crate) fn unpack_col<'a, 'c>(
  inp: &mut In<'a>,
  n: usize,
  col: &'c mut Col<'a, u8>,
) -> Result<(&'c [u8], Option<u8>)>
where
  'a: 'c,
{
  let (bor, bound) = unpack(inp, n, col.owned())?;
  let s = match bor {
    Some(b) => {
      // SAFETY: caller validates values as needed; `u8` accepts any bit pattern.
      unsafe { col.borrow(b) };
      b
    }
    None => {
      col.seal();
      // SAFETY: `n` bytes were materialized and `u8` has alignment 1.
      unsafe { col.as_slice(n) }
    }
  };
  Ok((s, bound))
}

/// Unpacks `w <= W` byte planes into `plane_li` and returns slice views of each plane.
#[inline(always)]
pub(crate) fn unpack_plane<'a, 'p, const W: usize>(
  inp: &mut In<'a>,
  n: usize,
  plane_li: &'p mut Vec<Vec<u8>>,
  w: usize,
) -> Result<[&'p [u8]; W]>
where
  'a: 'p,
{
  plane_li.resize_with(w, Vec::new);
  let mut bor: [Option<&'a [u8]>; W] = [None; W];
  for (b, p) in bor.iter_mut().zip(plane_li.iter_mut()) {
    *b = unpack(inp, n, p)?.0;
  }
  let mut view: [&'p [u8]; W] = [&[]; W];
  for ((v, b), p) in view.iter_mut().zip(bor).zip(plane_li.iter()) {
    *v = b.unwrap_or(p);
  }
  Ok(view)
}

/// Unpacks `n` booleans (validating `0 / 1`) into `col` and returns the count of `true` values.
pub(crate) fn unpack_bool_count<'a>(
  inp: &mut In<'a>,
  n: usize,
  col: &mut Col<'a, u8>,
) -> Result<usize> {
  if n >= SMALL
    && let Some(&mode) = inp.buf.first()
  {
    if mode == BIT1 && inp.buf.get(1) == Some(&0) {
      let _ = inp.byte()?;
      let _ = inp.byte()?;
      let packed = packed_read::<1>(inp, n)?;
      let cap = n.checked_add(8).ok_or(Error::Len)?;
      inp.charge_bytes(cap)?;
      let dst = col.owned();
      dst.clear();
      dst.reserve(cap);
      // SAFETY: `unbit1_packed` initializes all `n` bytes of `spare[..n]`.
      unsafe {
        unbit1_packed(0, packed, n, &mut dst.spare_capacity_mut()[..cap]);
        dst.set_len(n);
      }
      col.seal();
      return Ok(count_packed_bit(packed));
    }
    if mode == CONST {
      let _ = inp.byte()?;
      let v = inp.byte()?;
      if v > 1 {
        return Err(Error::BitPattern);
      }
      inp.charge_bytes(n)?;
      let dst = col.owned();
      dst.clear();
      dst.resize(n, v);
      col.seal();
      return Ok(if v == 1 { n } else { 0 });
    }
  }
  let (s, bound) = unpack_col(inp, n, col)?;
  if n == 0 {
    return Ok(0);
  }
  let (sum, max_b) = simd::sum_and_max(s);
  if bound.is_none_or(|m| m > 1) && max_b > 1 {
    return Err(Error::BitPattern);
  }
  Ok(sum as usize)
}

#[inline]
fn packed_read<'a, const BIT: usize>(inp: &mut In<'a>, n: usize) -> Result<&'a [u8]> {
  let per_byte = 8 / BIT;
  let packed = inp.take(n.div_ceil(per_byte))?;
  let used = (n % per_byte) * BIT;
  if used != 0 && packed[n / per_byte] >> used != 0 {
    return Err(Error::Packing);
  }
  Ok(packed)
}

/// Prove lane independence before word-wide addition or deferred f32 expansion.
#[inline]
pub(crate) fn delta_read<'a, const BIT: usize>(
  inp: &mut In<'a>,
  n: usize,
) -> Result<(u8, &'a [u8])> {
  let base = inp.byte()?;
  let packed = packed_read::<BIT>(inp, n)?;
  let mask = (1u8 << BIT) - 1;
  let room = u8::MAX - base;
  if room < mask
    && packed.iter().any(|&b| {
      (0..8)
        .step_by(BIT)
        .any(|shift| ((b >> shift) & mask) > room)
    })
  {
    return Err(Error::Packing);
  }
  Ok((base, packed))
}

fn unbit1(inp: &mut In<'_>, n: usize, dst: &mut [MaybeUninit<u8>]) -> Result<u8> {
  let (base, packed) = delta_read::<1>(inp, n)?;
  unbit1_packed(base, packed, n, dst);
  Ok(base.saturating_add(1))
}

#[inline(always)]
fn unbit1_packed(base: u8, packed: &[u8], n: usize, dst: &mut [MaybeUninit<u8>]) {
  let full = n / 8;
  if base == 0 {
    let (chunk_li, rem) = packed[..full].as_chunks::<4>();
    let (dst4_li, dst_rem) = dst[..full * 8].as_chunks_mut::<32>();
    for (c, d) in chunk_li.iter().zip(dst4_li) {
      // SAFETY: `[MaybeUninit<u8>; 32]` and `[[MaybeUninit<u8>; 8]; 4]` share layout.
      let d4 = unsafe { &mut *from_mut(d).cast::<[[MaybeUninit<u8>; 8]; 4]>() };
      for k in 0..4 {
        write_u64_uninit(&mut d4[k], LUT1[usize::from(c[k])]);
      }
    }
    for (&b, d) in rem.iter().zip(dst_rem.as_chunks_mut::<8>().0) {
      write_u64_uninit(d, LUT1[usize::from(b)]);
    }
  } else {
    let add = u64::from(base) * LO;
    for (&b, d) in packed[..full].iter().zip(dst.as_chunks_mut::<8>().0) {
      write_u64_uninit(d, LUT1[usize::from(b)].wrapping_add(add));
    }
  }
  if full * 8 < n {
    let add = u64::from(base) * LO;
    let x = LUT1[usize::from(packed[full])]
      .wrapping_add(add)
      .to_le_bytes();
    for (d, &v) in dst[full * 8..n].iter_mut().zip(&x) {
      d.write(v);
    }
  }
}

fn unbit2(inp: &mut In<'_>, n: usize, dst: &mut [MaybeUninit<u8>]) -> Result<u8> {
  let (base, packed) = delta_read::<2>(inp, n)?;
  let add = u64::from(base) * LO;
  let (chunk_li, _) = packed.as_chunks::<2>();
  let full = n / 8;
  for (c, d) in chunk_li[..full].iter().zip(dst.as_chunks_mut::<8>().0) {
    let x = spread2(u64::from(u16::from_le_bytes(*c))).wrapping_add(add);
    write_u64_uninit(d, x);
  }
  if full * 8 < n {
    let mut a = [0u8; 8];
    let tail = &packed[full * 2..];
    a[..tail.len()].copy_from_slice(tail);
    let x = spread2(u64::from_le_bytes(a))
      .wrapping_add(add)
      .to_le_bytes();
    for (d, &v) in dst[full * 8..n].iter_mut().zip(&x) {
      d.write(v);
    }
  }
  Ok(base.saturating_add(3))
}

/// Expands `n` nibbles of `packed` plus `base`; returns the max nibble.
fn unnibble(packed: &[u8], base: u8, n: usize, dst: &mut [MaybeUninit<u8>]) -> u8 {
  let full = n / 2;
  let mut hi = simd::nibble(&packed[..full], base, &mut dst[..2 * full]);
  if n & 1 == 1 {
    let l = packed[full] & 15;
    hi = hi.max(l);
    dst[n - 1].write(base.wrapping_add(l));
  }
  hi
}

pub(crate) fn pfor_read<'a>(inp: &mut In<'a>, n: usize) -> Result<(u8, &'a [u8], &'a [u8])> {
  let base = inp.byte()?;
  let code_li = packed_read::<4>(inp, n)?;
  let esc_n = varint_get_with(&mut inp.buf, Error::Eof, Error::Packing)?;
  if esc_n > n {
    return Err(Error::Packing);
  }
  let esc_li = inp.take(esc_n)?;
  if esc_li.iter().any(|&value| value.wrapping_sub(base) < ESC) {
    return Err(Error::Packing);
  }
  Ok((base, code_li, esc_li))
}

fn unpfor(inp: &mut In<'_>, n: usize, dst: &mut [MaybeUninit<u8>]) -> Result<()> {
  let (base, code_li, esc_li) = pfor_read(inp, n)?;
  let k = simd::unpfor_nibble(code_li, base, n, dst, esc_li)?;
  if k != esc_li.len() {
    return Err(Error::Packing);
  }
  Ok(())
}

fn unsparse(inp: &mut In<'_>, n: usize, dst: &mut [MaybeUninit<u8>]) -> Result<u8> {
  let dominant = inp.byte()?;
  let outlier_cnt = varint_get_with(&mut inp.buf, Error::Eof, Error::Packing)?;
  if outlier_cnt == 0 || outlier_cnt >= n {
    return Err(Error::Packing);
  }
  let mut delta_slice = inp.buf;
  let mut pos = 0usize;
  for _ in 0..outlier_cnt {
    let d = varint_get_with(&mut inp.buf, Error::Eof, Error::Packing)?;
    let idx = pos.checked_add(d).ok_or(Error::Packing)?;
    if idx >= n {
      return Err(Error::Packing);
    }
    pos = idx + 1;
  }
  let vals = inp.take(outlier_cnt)?;
  dst[..n].fill(MaybeUninit::new(dominant));
  let mut max_b = dominant;
  let mut pos = 0usize;
  for &val in vals {
    if val == dominant {
      return Err(Error::Packing);
    }
    let d = varint_get_with(&mut delta_slice, Error::Eof, Error::Packing)?;
    let idx = pos + d;
    dst[idx].write(val);
    max_b = max_b.max(val);
    pos = idx + 1;
  }
  Ok(max_b)
}
