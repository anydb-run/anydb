//! Integer columns: frame-of-reference offset + little-endian byte planes, each
//! plane packed by [`byte`]. High planes of narrow-range data collapse to a few
//! bits while low planes stay byte aligned (compressor friendly).
//!
//! Layout (`n >= SMALL`): `[mode][base?][plane 0]..[plane w-1]`
//! - `RAW`: `n * SIZE` LE bytes
//! - `CONST`: one LE value
//! - planar: `mode = PLANAR + 2 * (w - 1) + has_base`

use std::{
  array::from_fn,
  marker::PhantomData,
  mem::{MaybeUninit, transmute_copy},
  ptr::from_mut,
  slice::{from_raw_parts, from_raw_parts_mut},
};

use super::byte::{self, SMALL};
use crate::{
  Error, Result,
  coder::{Decoder, Encoder, In, Out},
  fast::{Col, ColView, FastVec},
  num::UInt,
  simd::{self, NATIVE_LE},
};

const RAW: u8 = 0;
const CONST: u8 = 1;
const PLANAR: u8 = 2;
/// Compact mode tags used only for short wide-integer runs (`U::SIZE >= 4`, `2 <= n < SMALL`).
///
/// Note: `SHORT_ZERO`, `CONST`, `SHORT_U8`, and `RAW` intentionally permit multiple valid
/// wire images for the same logical integer sequence; `icode` output is non-canonical.
const SHORT_ZERO: u8 = 2;
const SHORT_U8: u8 = 3;

/// Primitive integer with an unsigned wire representation of equal size.
pub trait Int: Copy + Send + Sync + 'static {
  type U: UInt;
  const SIGNED: bool;
}

macro_rules! impl_int {
  ($($t:ty => $u:ty, $s:expr);+ $(;)?) => {$(
    impl Int for $t {
      type U = $u;
      const SIGNED: bool = $s;
    }
  )+};
}

impl_int!(
  u8 => u8, false; i8 => u8, true;
  u16 => u16, false; i16 => u16, true;
  u32 => u32, false; i32 => u32, true;
  u64 => u64, false; i64 => u64, true;
  u128 => u128, false; i128 => u128, true;
);

#[inline(always)]
fn as_u<T: Int>(s: &[T]) -> &[T::U] {
  // SAFETY: `T` and `T::U` are plain integers of equal size and alignment.
  unsafe { from_raw_parts(s.as_ptr().cast(), s.len()) }
}

/// Packs an unsigned column (`signed` selects the min / max order).
pub(crate) fn pack<U: UInt>(
  v: &[U],
  signed: bool,
  out: &mut Vec<u8>,
  esc_buf: &mut Vec<u8>,
  plane_buf: &mut Vec<u8>,
) {
  let n = v.len();
  if n < SMALL {
    if U::SIZE >= 4 && n >= 2 {
      let first = v[0];
      if v[1..].iter().all(|&x| x == first) {
        if first == U::ZERO {
          out.push(SHORT_ZERO);
        } else {
          out.push(CONST);
          first.put_le(out);
        }
      } else if v.iter().all(|&x| x.width() <= 1) {
        out.push(SHORT_U8);
        out.extend(v.iter().map(|&x| x.byte(0)));
      } else {
        out.push(RAW);
        simd::put_le(v, out);
      }
      return;
    }
    simd::put_le(v, out);
    return;
  }
  let flip = if signed { U::SIGN } else { U::ZERO };
  if U::SIZE == 1 {
    // SAFETY: `U::SIZE == 1`, plain byte slice without padding.
    let raw = unsafe { from_raw_parts(v.as_ptr().cast::<u8>(), n) };
    if !signed {
      byte::pack(raw, out, esc_buf);
      return;
    }
    if n >= 64 {
      let head: [u8; byte::PROBE] = from_fn(|i| raw[i] ^ 0x80);
      if byte::is_raw_head(&head) {
        out.push(byte::RAW);
        out.reserve(n);
        simd::xor80(raw, &mut out.spare_capacity_mut()[..n]);
        // SAFETY: `xor80` initialized `n` bytes.
        unsafe { out.set_len(out.len() + n) };
        return;
      }
    }
    plane_buf.clear();
    plane_buf.reserve(n);
    simd::xor80(raw, &mut plane_buf.spare_capacity_mut()[..n]);
    // SAFETY: `xor80` initialized `n` bytes.
    unsafe { plane_buf.set_len(n) };
    byte::pack(plane_buf, out, esc_buf);
    return;
  }
  if n >= 64 {
    let (h_lo, h_hi) = v[..32].iter().fold((U::MAX, U::ZERO), |(lo, hi), &x| {
      let k = x.xor(flip);
      (lo.min(k), hi.max(k))
    });
    let r = h_hi.wsub(h_lo);
    if r.width() == U::SIZE && r.byte(U::SIZE - 1) >= 16 {
      out.push(RAW);
      simd::put_le(v, out);
      return;
    }
  }
  let (mut lo0, mut lo1, mut lo2, mut lo3) = (U::MAX, U::MAX, U::MAX, U::MAX);
  let (mut hi0, mut hi1, mut hi2, mut hi3) = (U::ZERO, U::ZERO, U::ZERO, U::ZERO);
  let (chunk_li, tail) = v.as_chunks::<4>();
  for c in chunk_li {
    let k0 = c[0].xor(flip);
    let k1 = c[1].xor(flip);
    let k2 = c[2].xor(flip);
    let k3 = c[3].xor(flip);
    lo0 = lo0.min(k0);
    hi0 = hi0.max(k0);
    lo1 = lo1.min(k1);
    hi1 = hi1.max(k1);
    lo2 = lo2.min(k2);
    hi2 = hi2.max(k2);
    lo3 = lo3.min(k3);
    hi3 = hi3.max(k3);
  }
  let mut lo = lo0.min(lo1).min(lo2.min(lo3));
  let mut hi = hi0.max(hi1).max(hi2.max(hi3));
  for &x in tail {
    let k = x.xor(flip);
    lo = lo.min(k);
    hi = hi.max(k);
  }
  let base = lo.xor(flip);
  let range = hi.wsub(lo);
  let w = range.width();
  if w == 0 {
    out.push(CONST);
    base.put_le(out);
    return;
  }
  let has_base = base != U::ZERO;
  if w == U::SIZE && range.byte(U::SIZE - 1) >= 16 {
    out.push(RAW);
    simd::put_le(v, out);
    return;
  }
  out.push(PLANAR + 2 * (w as u8 - 1) + u8::from(has_base));
  if has_base {
    base.put_le(out);
  }
  let raw_n = if (2..=8).contains(&w) && n >= 64 {
    let mut head = [[0u8; byte::PROBE]; 7];
    for i in 0..byte::PROBE {
      let d = v[i].wsub(base);
      for (k, hk) in head[..w - 1].iter_mut().enumerate() {
        hk[i] = d.byte(k);
      }
    }
    head[..w - 1]
      .iter()
      .take_while(|h| byte::is_raw_head(h))
      .count()
  } else {
    0
  };
  byte::split_pack_plane(
    v,
    w,
    raw_n,
    |x| x.wsub(base),
    byte::PlaneOut {
      plane: plane_buf,
      out,
      esc: esc_buf,
    },
  );
}

/// Unpacks `n` raw LE integers directly into `col` without scratch allocations.
pub(crate) fn unpack_raw<'a, U: UInt>(
  inp: &mut In<'a>,
  n: usize,
  col: &mut Col<'a, U>,
) -> Result<()> {
  let b = inp.take(n.checked_mul(U::SIZE).ok_or(Error::Len)?)?;
  if NATIVE_LE {
    // SAFETY: any bit pattern is a valid integer; native layout is LE.
    unsafe { col.borrow(b) };
  } else {
    inp.charge_alloc::<U>(n)?;
    let v = col.owned();
    v.extend(b.chunks_exact(U::SIZE).map(U::get_le));
    col.seal();
  }
  Ok(())
}

/// Unpacks into `col` (borrowing LE input when possible).
pub(crate) fn unpack<'a, U: UInt>(
  inp: &mut In<'a>,
  n: usize,
  signed: bool,
  col: &mut Col<'a, U>,
  tmp: &mut Scratch,
) -> Result<()> {
  if n < SMALL {
    if U::SIZE >= 4 && n >= 2 {
      return match inp.byte()? {
        RAW => unpack_raw(inp, n, col),
        SHORT_ZERO => {
          inp.charge_alloc::<U>(n)?;
          col.owned().resize(n, U::ZERO);
          col.seal();
          Ok(())
        }
        CONST => {
          let base = U::get_le(inp.take(U::SIZE)?);
          inp.charge_alloc::<U>(n)?;
          col.owned().resize(n, base);
          col.seal();
          Ok(())
        }
        SHORT_U8 => {
          let b = inp.take(n)?;
          inp.charge_alloc::<U>(n)?;
          let dst = col.owned();
          dst.extend(b.iter().map(|&x| U::from_byte(x, 0)));
          col.seal();
          Ok(())
        }
        _ => Err(Error::Packing),
      };
    }
    return unpack_raw(inp, n, col);
  }
  if U::SIZE == 1 {
    if !signed {
      let dst = col.owned();
      // SAFETY: `U` is 1 byte (`Vec<U>` and `Vec<u8>` share layout).
      let dst_u8 = unsafe { &mut *from_mut(dst).cast::<Vec<u8>>() };
      if let Some(b) = byte::unpack(inp, n, dst_u8)?.0 {
        // SAFETY: any byte is a valid `u8`.
        unsafe { col.borrow(b) };
      } else {
        col.seal();
      }
      return Ok(());
    }
    let raw = byte::unpack(inp, n, &mut tmp.plane)?.0;
    let src = raw.unwrap_or(&tmp.plane);
    inp.charge_bytes(n)?;
    let v = col.owned();
    v.reserve(n);
    // SAFETY: `U::SIZE == 1` ensures `MaybeUninit<U>` and `MaybeUninit<u8>` share size and alignment.
    let dst_u8 = unsafe {
      from_raw_parts_mut(
        v.spare_capacity_mut()
          .as_mut_ptr()
          .cast::<MaybeUninit<u8>>(),
        n,
      )
    };
    simd::xor80(src, dst_u8);
    // SAFETY: `xor80` initialized `n` values.
    unsafe { v.set_len(n) };
    col.seal();
    return Ok(());
  }
  let mode = inp.byte()?;
  match mode {
    RAW => unpack_raw(inp, n, col),
    CONST => {
      let base = U::get_le(inp.take(U::SIZE)?);
      inp.charge_alloc::<U>(n)?;
      let v = col.owned();
      v.resize(n, base);
      col.seal();
      Ok(())
    }
    _ => {
      let x = mode - PLANAR;
      let w = usize::from(x / 2) + 1;
      if w > U::SIZE {
        return Err(Error::Packing);
      }
      let base = if x & 1 == 1 {
        U::get_le(inp.take(U::SIZE)?)
      } else {
        U::ZERO
      };
      let view = byte::unpack_plane::<16>(inp, n, &mut tmp.plane_li, w)?;
      inp.charge_alloc::<U>(n)?;
      let v = col.owned();
      v.reserve(n);
      simd::merge_add(&view[..w], n, base, &mut v.spare_capacity_mut()[..n]);
      // SAFETY: `merge_add` initialized `n` values.
      unsafe { v.set_len(n) };
      col.seal();
      Ok(())
    }
  }
}

/// Reusable buffers for integer unpacking.
#[derive(Default)]
pub struct Scratch {
  plane: Vec<u8>,
  plane_li: Vec<Vec<u8>>,
}

pub struct IntEnc<T: Int> {
  vec: FastVec<T>,
  plane: Vec<u8>,
}

impl<T: Int> Default for IntEnc<T> {
  fn default() -> Self {
    Self {
      vec: FastVec::default(),
      plane: Vec::new(),
    }
  }
}

impl<T: Int> Encoder<T> for IntEnc<T> {
  const HAS_PRIM: bool = true;

  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.vec.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &T) {
    // SAFETY: caller reserved capacity.
    unsafe { self.vec.push(*v) };
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v T> + Clone)
  where
    T: 'v,
  {
    // SAFETY: caller reserved capacity.
    unsafe { self.vec.extend_iter(it) };
  }

  fn collect(&mut self, out: &mut Out) {
    pack(
      as_u(self.vec.as_slice()),
      T::SIGNED,
      &mut out.buf,
      &mut out.esc,
      &mut self.plane,
    );
    self.vec.clear();
  }

  #[inline(always)]
  fn prim(&mut self) -> Option<&mut FastVec<T>> {
    Some(&mut self.vec)
  }
}

pub struct IntDec<'a, T: Int> {
  col: Col<'a, T::U>,
  tmp: Scratch,
  _t: PhantomData<T>,
}

impl<T: Int> Default for IntDec<'_, T> {
  fn default() -> Self {
    Self {
      col: Col::default(),
      tmp: Scratch::default(),
      _t: PhantomData,
    }
  }
}

impl<'a, T: Int> IntDec<'a, T> {
  pub(crate) fn cursor(&self) -> ColView<'_, T::U> {
    self.col.cursor()
  }

  /// Runs `f` over every populated value (validation of derived types).
  pub(crate) fn check(&self, n: usize, f: impl Fn(T::U) -> bool) -> Result<()> {
    let mut c = self.col.cursor();
    // SAFETY: `n` items were populated.
    let ok = (0..n).all(|_| f(unsafe { c.next() }));
    if ok { Ok(()) } else { Err(Error::BitPattern) }
  }
}

impl<'a, T: Int> Decoder<'a, T> for IntDec<'a, T> {
  const HAS_PRIM: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    unpack(inp, n, T::SIGNED, &mut self.col, &mut self.tmp)
  }

  #[inline(always)]
  fn decode(&mut self) -> T {
    // SAFETY: populated count bounds the reads; `T` and `T::U` share layout.
    unsafe { transmute_copy(&self.col.next()) }
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut T, stride: usize, n: usize) {
    // SAFETY: `T` and `T::U` share layout; caller guarantees `n` writable slots at `stride`.
    unsafe { self.col.decode_transmute_to(out, stride, n) };
  }

  #[inline(always)]
  fn prim(&mut self) -> Option<&mut ColView<'a, T>> {
    // SAFETY: `T` and `T::U` are plain integers of identical size.
    Some(unsafe { self.col.view_as_mut::<T>() })
  }
}
