//! `Encode` / `Decode` for std types.

mod derive;
mod seq;
mod tuple;
mod wrap;

#[cfg(feature = "arc")]
use std::sync::Arc;
use std::{
  borrow::Cow,
  marker::PhantomData,
  mem::transmute_copy,
  net::{Ipv4Addr, Ipv6Addr},
  num::{
    NonZeroI8, NonZeroI16, NonZeroI32, NonZeroI64, NonZeroI128, NonZeroU8, NonZeroU16, NonZeroU32,
    NonZeroU64, NonZeroU128,
  },
  rc::Rc,
};

pub use derive::{EXTENSIBLE_OTHER_TAG, VarDec, VarEnc};

use crate::{
  Error, Result,
  coder::{Decode, Decoder, Encode, Encoder, In, Out},
  pack::{
    bool::{BoolDec, BoolEnc},
    float::{FloatDec, FloatEnc},
    int::{Int, IntDec, IntEnc},
    str::{StrDec, StrEnc},
  },
};

macro_rules! impl_both {
  ($($t:ty => $enc:ty, $dec:ident);+ $(;)?) => {$(
    impl Encode for $t {
      type Enc = $enc;
    }
    impl<'a> Decode<'a> for $t {
      type Dec = $dec<'a>;
    }
  )+};
}

impl_both!(
  bool => BoolEnc, BoolDec;
  String => StrEnc, StrDec;
);

macro_rules! impl_prim {
  ($enc:ident, $dec:ident: $($t:ty),+) => {$(
    impl Encode for $t {
      type Enc = $enc<$t>;
    }
    impl<'a> Decode<'a> for $t {
      type Dec = $dec<'a, $t>;
    }
  )+};
}

impl_prim!(IntEnc, IntDec: u8, i8, u16, i16, u32, i32, u64, i64, u128, i128);
impl_prim!(FloatEnc, FloatDec: f32, f64);

impl Encode for str {
  type Enc = StrEnc;
}

impl<'a> Decode<'a> for &'a str {
  type Dec = StrDec<'a>;
}

impl<'a> Decode<'a> for Box<str> {
  type Dec = StrDec<'a>;
}

impl Encode for Cow<'_, str> {
  type Enc = StrEnc;
}

impl<'a> Decode<'a> for Cow<'a, str> {
  type Dec = StrDec<'a>;
}

/// Encodes a value through a lossless conversion to its wire type.
pub struct ConvEnc<T, W: Encode>(W::Enc, PhantomData<fn(T)>);

impl<T, W: Encode> Default for ConvEnc<T, W> {
  fn default() -> Self {
    Self(W::Enc::default(), PhantomData)
  }
}

/// Wire conversion of a type to `W` (checked on decode).
pub trait Conv<W>: Sized {
  fn to_wire(&self) -> W;
  fn from_wire(w: W) -> Option<Self>;
}

impl<T: Conv<W>, W: Encode> Encoder<T> for ConvEnc<T, W> {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.0.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &T) {
    self.0.encode(&v.to_wire());
  }

  fn collect(&mut self, out: &mut Out) {
    self.0.collect(out);
  }
}

/// Decodes wire integers `W` and validates them into `T` during populate.
pub struct ConvDec<'a, T, W: Int>(IntDec<'a, W>, PhantomData<fn() -> T>);

impl<T, W: Int> Default for ConvDec<'_, T, W> {
  fn default() -> Self {
    Self(IntDec::default(), PhantomData)
  }
}

impl<'a, T: Conv<W>, W: Int> Decoder<'a, T> for ConvDec<'a, T, W> {
  const BATCH_DECODE: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    self.0.populate(inp, n)?;
    self.0.check(n, |u| {
      // SAFETY: `W` and `W::U` share layout.
      let w: W = unsafe { transmute_copy(&u) };
      T::from_wire(w).is_some()
    })
  }

  #[inline(always)]
  fn decode(&mut self) -> T {
    // SAFETY: populate validated every value.
    unsafe { T::from_wire(self.0.decode()).unwrap_unchecked() }
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut T, stride: usize, n: usize) {
    if let Some(c) = self.0.prim() {
      let mut p = c.ptr();
      for i in 0..n {
        // SAFETY: `populate` validated `n` values; caller guarantees writable targets.
        unsafe {
          let w = p.read_unaligned();
          p = p.add(1);
          out
            .byte_add(i * stride)
            .write(T::from_wire(w).unwrap_unchecked());
        }
      }
      // SAFETY: advanced by `n`.
      unsafe { c.set_ptr(p) };
    }
  }
}

macro_rules! impl_conv {
  ($($t:ty => $w:ty, $to:expr, $from:expr);+ $(;)?) => {$(
    impl Conv<$w> for $t {
      #[inline(always)]
      fn to_wire(&self) -> $w {
        $to(*self)
      }

      #[inline(always)]
      fn from_wire(w: $w) -> Option<Self> {
        $from(w)
      }
    }
    impl Encode for $t {
      type Enc = ConvEnc<$t, $w>;
    }
    impl<'a> Decode<'a> for $t {
      type Dec = ConvDec<'a, $t, $w>;
    }
  )+};
}

impl_conv!(
  usize => u64, |v: usize| v as u64, |w: u64| usize::try_from(w).ok();
  isize => i64, |v: isize| v as i64, |w: i64| isize::try_from(w).ok();
  char => u32, u32::from, char::from_u32;
  NonZeroU8 => u8, NonZeroU8::get, NonZeroU8::new;
  NonZeroU16 => u16, NonZeroU16::get, NonZeroU16::new;
  NonZeroU32 => u32, NonZeroU32::get, NonZeroU32::new;
  NonZeroU64 => u64, NonZeroU64::get, NonZeroU64::new;
  NonZeroU128 => u128, NonZeroU128::get, NonZeroU128::new;
  NonZeroI8 => i8, NonZeroI8::get, NonZeroI8::new;
  NonZeroI16 => i16, NonZeroI16::get, NonZeroI16::new;
  NonZeroI32 => i32, NonZeroI32::get, NonZeroI32::new;
  NonZeroI64 => i64, NonZeroI64::get, NonZeroI64::new;
  NonZeroI128 => i128, NonZeroI128::get, NonZeroI128::new;
  Ipv4Addr => u32, u32::from, |w| Some(Ipv4Addr::from(w));
  Ipv6Addr => u128, u128::from, |w| Some(Ipv6Addr::from(w));
);

/// Zero-sized values carry no bytes.
#[derive(Default)]
pub struct Empty;

impl<T: Default> Encoder<T> for Empty {
  #[inline(always)]
  fn reserve(&mut self, _: usize) {}

  #[inline(always)]
  fn encode(&mut self, _: &T) {}

  fn collect(&mut self, _: &mut Out) {}
}

impl<'a, T: Default> Decoder<'a, T> for Empty {
  fn populate(&mut self, _: &mut In<'a>, _: usize) -> Result<()> {
    Ok(())
  }

  #[inline(always)]
  fn decode(&mut self) -> T {
    T::default()
  }
}

impl Encode for () {
  type Enc = Empty;
}

impl Decode<'_> for () {
  type Dec = Empty;
}

impl<T> Encode for PhantomData<T> {
  type Enc = Empty;
}

impl<T> Decode<'_> for PhantomData<T> {
  type Dec = Empty;
}

/// Encodes through `Deref` (references and smart pointers).
pub struct DerefEnc<T: Encode + ?Sized>(T::Enc);

impl<T: Encode + ?Sized> Default for DerefEnc<T> {
  fn default() -> Self {
    Self(T::Enc::default())
  }
}

/// Decodes `T` then wraps it (`Box`, `Rc`, `Arc`).
pub struct FromDec<'a, T: Decode<'a>>(T::Dec);

impl<'a, T: Decode<'a>> Default for FromDec<'a, T> {
  fn default() -> Self {
    Self(T::Dec::default())
  }
}

macro_rules! impl_deref_enc {
  ($([$($l:lifetime),*], $t:ty),+ $(,)?) => {$(
    impl<$($l,)* T: Encode + ?Sized> Encoder<$t> for DerefEnc<T> {

      #[inline(always)]
      fn reserve(&mut self, n: usize) {
        self.0.reserve(n);
      }

      #[inline(always)]
      fn encode(&mut self, v: &$t) {
        self.0.encode(v);
      }

      #[inline(always)]
      fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v $t> + Clone)
      where
        $t: 'v,
      {
        self.0.encode_iter(it.map(|v| &**v));
      }

      #[inline(always)]
      fn encode_slice_map<'v, U: 'v>(
        &mut self,
        it: impl Iterator<Item = &'v [U]> + Clone,
        f: impl Fn(&'v U) -> &'v $t + Copy,
      ) where
        $t: 'v,
      {
        self.0.encode_slice_map(it, move |u| &**f(u));
      }

      fn collect(&mut self, out: &mut Out) {
        self.0.collect(out);
      }
    }

    impl<$($l,)* T: Encode + ?Sized> Encode for $t {
      type Enc = DerefEnc<T>;
    }
  )+};
}

/// Size model for the two counters followed by the pointee, including alignment
/// and trailing padding. Never used to inspect an actual pointer.
#[repr(C)]
struct CountedAllocation<T> {
  strong: usize,
  weak: usize,
  value: T,
}

macro_rules! impl_ptr {
  ($($p:ident => $allocation:ty),+) => {$(
    impl_deref_enc!([], $p<T>);

    impl<'a, T: Decode<'a>> Decoder<'a, $p<T>> for FromDec<'a, T> {

      fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
        inp.charge_alloc::<$allocation>(n)?;
        self.0.populate(inp, n)
      }

      #[inline]
      fn validate(&self) -> Result<()> {
        self.0.validate()
      }

      #[inline(always)]
      fn decode(&mut self) -> $p<T> {
        $p::new(self.0.decode())
      }
    }

    impl<'a, T: Decode<'a>> Decode<'a> for $p<T> {
      type Dec = FromDec<'a, T>;
    }
  )+};
}

impl_ptr!(Box => T, Rc => CountedAllocation<T>);
#[cfg(feature = "arc")]
impl_ptr!(Arc => CountedAllocation<T>);
impl_deref_enc!(['b], &'b T);

/// Rejects a populate count for types that cannot be constructed.
#[inline]
pub fn never(n: usize) -> Result<()> {
  if n == 0 { Ok(()) } else { Err(Error::Variant) }
}
