//! `Encode` / `Decode` for `Option`, `Result`, `IpAddr`, and `Duration`.

use std::{
  mem::{MaybeUninit, needs_drop},
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  ptr, result,
  time::Duration,
};

use crate::{
  Result,
  coder::{Decode, Decoder, Encode, Encoder, In, Out},
  pack::{
    bool::{BoolDec, BoolEnc},
    int::{IntDec, IntEnc},
  },
};

/// `Option<T>`: presence bits + dense column of present values.
pub struct OptEnc<T: Encode> {
  tag: BoolEnc,
  some: T::Enc,
}

impl<T: Encode> Default for OptEnc<T> {
  fn default() -> Self {
    Self {
      tag: BoolEnc::default(),
      some: T::Enc::default(),
    }
  }
}

impl<T: Encode> Encoder<Option<T>> for OptEnc<T> {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.tag.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &Option<T>) {
    self.tag.push(v.is_some());
    if let Some(x) = v {
      self.some.reserve(1);
      self.some.encode(x);
    }
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v Option<T>> + Clone)
  where
    Option<T>: 'v,
  {
    let mut dst = self.tag.end_ptr();
    if let (lo, Some(hi)) = it.size_hint()
      && lo == hi
      && hi <= 256
    {
      if let Some(p) = self.some.prim() {
        p.reserve(hi);
        let mut sp = p.end_ptr();
        let dummy = MaybeUninit::<T>::uninit();
        let dummy_ptr = dummy.as_ptr();
        for v in it {
          let (is, src) = match v {
            Some(x) => (true, ptr::from_ref(x)),
            None => (false, dummy_ptr),
          };
          // SAFETY: `dst` has `hi` bools reserved; `sp` has `hi` slots reserved;
          // copying `MaybeUninit<T>` from `dummy_ptr` on `None` never reads uninit as `T`
          // and `sp` only advances on `Some`.
          unsafe {
            dst.write(is);
            dst = dst.add(1);
            sp.cast::<MaybeUninit<T>>()
              .write(src.cast::<MaybeUninit<T>>().read());
            sp = sp.add(usize::from(is));
          }
        }
        // SAFETY: wrote `hi` bools and `some_n` initialized `T` items within reserved capacity.
        unsafe {
          self.tag.set_end_ptr(dst);
          p.set_end_ptr(sp);
        }
        return;
      }
      if hi <= 128 {
        // SAFETY: uninitialized `MaybeUninit` array requires no initialization.
        let mut ref_li: [MaybeUninit<&'v T>; 128] = unsafe { MaybeUninit::uninit().assume_init() };
        let mut some_n = 0usize;
        for v in it {
          let is = v.is_some();
          // SAFETY: caller reserved `hi` entries in `self.tag`.
          unsafe {
            dst.write(is);
            dst = dst.add(1);
          }
          if let Some(x) = v {
            ref_li[some_n].write(x);
            some_n += 1;
          }
        }
        // SAFETY: wrote one bool per item within reserved capacity.
        unsafe { self.tag.set_end_ptr(dst) };
        if some_n != 0 {
          self.some.reserve(some_n);
          // SAFETY: `ref_li[..some_n]` were initialized above.
          self
            .some
            .encode_iter(ref_li[..some_n].iter().map(|r| unsafe { r.assume_init() }));
        }
        return;
      }
    }
    let mut some_n = 0usize;
    for v in it.clone() {
      let is = v.is_some();
      // SAFETY: caller reserved `n` entries in `self.tag`.
      unsafe {
        dst.write(is);
        dst = dst.add(1);
      }
      some_n += usize::from(is);
    }
    // SAFETY: wrote one bool per item within reserved capacity.
    unsafe { self.tag.set_end_ptr(dst) };
    if some_n != 0 {
      self.some.reserve(some_n);
      self.some.encode_iter(it.filter_map(Option::as_ref));
    }
  }

  fn collect(&mut self, out: &mut Out) {
    self.tag.collect(out);
    self.some.collect(out);
  }
}

pub struct OptDec<'a, T: Decode<'a>> {
  tag: BoolDec<'a>,
  some: T::Dec,
}

impl<'a, T: Decode<'a>> Default for OptDec<'a, T> {
  fn default() -> Self {
    Self {
      tag: BoolDec::default(),
      some: T::Dec::default(),
    }
  }
}

impl<'a, T: Decode<'a>> Decoder<'a, Option<T>> for OptDec<'a, T> {
  const BATCH_DECODE: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    let true_n = self.tag.populate_count(inp, n)?;
    self.some.populate(inp, true_n)
  }

  #[inline]
  fn validate(&self) -> Result<()> {
    self.some.validate()
  }

  #[inline(always)]
  fn decode_in(&mut self, out: &mut MaybeUninit<Option<T>>) {
    let is = self.tag.next();
    if !needs_drop::<T>()
      && let Some(c) = self.some.prim()
    {
      let cp = c.ptr();
      if cp < c.end_ptr() {
        // SAFETY: `cp < c.end_ptr()` ensures `*cp` is a valid `T` and `!needs_drop::<T>()` prevents double drop.
        unsafe {
          let x = cp.read_unaligned();
          c.set_ptr(cp.add(usize::from(is)));
          out.write(if is { Some(x) } else { None });
        }
      } else {
        out.write(None);
      }
      return;
    }
    if is {
      out.write(Some(self.some.decode()));
    } else {
      out.write(None);
    }
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut Option<T>, stride: usize, n: usize) {
    let mut tp = self.tag.ptr();
    if !needs_drop::<T>()
      && let Some(c) = self.some.prim()
    {
      let mut cp = c.ptr();
      let cp_end = c.end_ptr();
      let mut i = 0;
      while i < n && cp < cp_end {
        // SAFETY: `cp < cp_end` ensures `*cp` is a valid `T`; `tp` has `n` validated tags.
        unsafe {
          let is = *tp != 0;
          let x = cp.read_unaligned();
          cp = cp.add(usize::from(is));
          tp = tp.add(1);
          out
            .byte_add(i * stride)
            .write(if is { Some(x) } else { None });
        }
        i += 1;
      }
      while i < n {
        // SAFETY: all `Some` items were consumed (`cp == cp_end`), so every remaining tag is `0`.
        unsafe {
          tp = tp.add(1);
          out.byte_add(i * stride).write(None);
        }
        i += 1;
      }
      // SAFETY: advanced by `n` tags and consumed `Some` items.
      unsafe {
        self.tag.set_ptr(tp);
        c.set_ptr(cp);
      }
    } else {
      // SAFETY: `n` tags remain; caller guarantees writable targets.
      unsafe {
        self
          .tag
          .decode_tagged(out, stride, n, || Some(self.some.decode()), || None);
      }
    }
  }
}

impl<T: Encode> Encode for Option<T> {
  type Enc = OptEnc<T>;
}

impl<'a, T: Decode<'a>> Decode<'a> for Option<T> {
  type Dec = OptDec<'a, T>;
}

/// Binary sum-type encoded as a boolean tag column plus two branch columns.
trait TwoArm<A, B>: Sized {
  fn split(&self) -> result::Result<&A, &B>;
  fn from_a(a: A) -> Self;
  fn from_b(b: B) -> Self;
}

impl<T, E> TwoArm<T, E> for result::Result<T, E> {
  #[inline(always)]
  fn split(&self) -> result::Result<&T, &E> {
    self.as_ref()
  }

  #[inline(always)]
  fn from_a(a: T) -> Self {
    Ok(a)
  }

  #[inline(always)]
  fn from_b(b: E) -> Self {
    Err(b)
  }
}

impl TwoArm<Ipv4Addr, Ipv6Addr> for IpAddr {
  #[inline(always)]
  fn split(&self) -> result::Result<&Ipv4Addr, &Ipv6Addr> {
    match self {
      Self::V4(v) => Ok(v),
      Self::V6(v) => Err(v),
    }
  }

  #[inline(always)]
  fn from_a(a: Ipv4Addr) -> Self {
    Self::V4(a)
  }

  #[inline(always)]
  fn from_b(b: Ipv6Addr) -> Self {
    Self::V6(b)
  }
}

pub struct TwoArmEnc<A: Encode, B: Encode> {
  tag: BoolEnc,
  a: A::Enc,
  b: B::Enc,
}

impl<A: Encode, B: Encode> Default for TwoArmEnc<A, B> {
  fn default() -> Self {
    Self {
      tag: BoolEnc::default(),
      a: A::Enc::default(),
      b: B::Enc::default(),
    }
  }
}

impl<T: TwoArm<A, B>, A: Encode, B: Encode> Encoder<T> for TwoArmEnc<A, B> {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.tag.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &T) {
    match v.split() {
      Ok(a) => {
        self.tag.push(true);
        self.a.reserve(1);
        self.a.encode(a);
      }
      Err(b) => {
        self.tag.push(false);
        self.b.reserve(1);
        self.b.encode(b);
      }
    }
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v T> + Clone)
  where
    T: 'v,
  {
    let mut dst = self.tag.end_ptr();
    if let (lo, Some(hi)) = it.size_hint()
      && lo == hi
      && hi <= 128
    {
      if hi == 0 {
        return;
      }
      // SAFETY: uninitialized `MaybeUninit` arrays require no initialization.
      let mut a_li: [MaybeUninit<*const A>; 128] = unsafe { MaybeUninit::uninit().assume_init() };
      // SAFETY: uninitialized `MaybeUninit` arrays require no initialization.
      let mut b_li: [MaybeUninit<*const B>; 128] = unsafe { MaybeUninit::uninit().assume_init() };
      let mut a_n = 0usize;
      let mut b_n = 0usize;
      for v in it {
        match v.split() {
          Ok(a) => {
            // SAFETY: caller reserved `hi` entries in `self.tag`.
            unsafe {
              dst.write(true);
              dst = dst.add(1);
            }
            a_li[a_n].write(a);
            a_n += 1;
          }
          Err(b) => {
            // SAFETY: caller reserved `hi` entries in `self.tag`.
            unsafe {
              dst.write(false);
              dst = dst.add(1);
            }
            b_li[b_n].write(b);
            b_n += 1;
          }
        }
      }
      // SAFETY: wrote one bool per item within reserved capacity.
      unsafe { self.tag.set_end_ptr(dst) };
      if a_n != 0 {
        self.a.reserve(a_n);
        // SAFETY: `a_li[..a_n]` point to live `A` values from `it` for the duration of this call.
        self
          .a
          .encode_iter(a_li[..a_n].iter().map(|r| unsafe { &*r.assume_init() }));
      }
      if b_n != 0 {
        self.b.reserve(b_n);
        // SAFETY: `b_li[..b_n]` point to live `B` values from `it` for the duration of this call.
        self
          .b
          .encode_iter(b_li[..b_n].iter().map(|r| unsafe { &*r.assume_init() }));
      }
      return;
    }
    let mut a_n = 0usize;
    let mut b_n = 0usize;
    for v in it.clone() {
      let is_a = match v.split() {
        Ok(_) => {
          a_n += 1;
          true
        }
        Err(_) => {
          b_n += 1;
          false
        }
      };
      // SAFETY: caller reserved entries in `self.tag`.
      unsafe {
        dst.write(is_a);
        dst = dst.add(1);
      }
    }
    // SAFETY: wrote one bool per item within reserved capacity.
    unsafe { self.tag.set_end_ptr(dst) };
    if a_n != 0 {
      self.a.reserve(a_n);
      self
        .a
        .encode_iter(it.clone().filter_map(|v| v.split().ok()));
    }
    if b_n != 0 {
      self.b.reserve(b_n);
      self.b.encode_iter(it.filter_map(|v| v.split().err()));
    }
  }

  fn collect(&mut self, out: &mut Out) {
    self.tag.collect(out);
    self.a.collect(out);
    self.b.collect(out);
  }
}

pub struct TwoArmDec<'a, A: Decode<'a>, B: Decode<'a>> {
  tag: BoolDec<'a>,
  a: A::Dec,
  b: B::Dec,
}

impl<'a, A: Decode<'a>, B: Decode<'a>> Default for TwoArmDec<'a, A, B> {
  fn default() -> Self {
    Self {
      tag: BoolDec::default(),
      a: A::Dec::default(),
      b: B::Dec::default(),
    }
  }
}

impl<'a, T: TwoArm<A, B>, A: Decode<'a>, B: Decode<'a>> Decoder<'a, T> for TwoArmDec<'a, A, B> {
  const BATCH_DECODE: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    let a_n = self.tag.populate_count(inp, n)?;
    self.a.populate(inp, a_n)?;
    self.b.populate(inp, n - a_n)
  }

  #[inline]
  fn validate(&self) -> Result<()> {
    self.a.validate()?;
    self.b.validate()
  }

  #[inline(always)]
  fn decode(&mut self) -> T {
    if self.tag.next() {
      T::from_a(self.a.decode())
    } else {
      T::from_b(self.b.decode())
    }
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut T, stride: usize, n: usize) {
    // SAFETY: `n` tags remain; caller guarantees writable targets.
    unsafe {
      self.tag.decode_tagged(
        out,
        stride,
        n,
        || T::from_a(self.a.decode()),
        || T::from_b(self.b.decode()),
      );
    }
  }
}

impl<T: Encode, E: Encode> Encode for result::Result<T, E> {
  type Enc = TwoArmEnc<T, E>;
}

impl<'a, T: Decode<'a>, E: Decode<'a>> Decode<'a> for result::Result<T, E> {
  type Dec = TwoArmDec<'a, T, E>;
}

impl Encode for IpAddr {
  type Enc = TwoArmEnc<Ipv4Addr, Ipv6Addr>;
}

impl<'a> Decode<'a> for IpAddr {
  type Dec = TwoArmDec<'a, Ipv4Addr, Ipv6Addr>;
}

/// `Duration`: `u64` seconds column + validated `< 1_000_000_000` `u32` nanoseconds column.
#[derive(Default)]
pub struct DurEnc {
  sec: IntEnc<u64>,
  nano: IntEnc<u32>,
}

impl Encoder<Duration> for DurEnc {
  #[inline(always)]
  fn reserve(&mut self, n: usize) {
    self.sec.reserve(n);
    self.nano.reserve(n);
  }

  #[inline(always)]
  fn encode(&mut self, v: &Duration) {
    self.sec.encode(&v.as_secs());
    self.nano.encode(&v.subsec_nanos());
  }

  #[inline(always)]
  fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v Duration> + Clone)
  where
    Duration: 'v,
  {
    if let (Some(sp), Some(np)) = (self.sec.prim(), self.nano.prim()) {
      let mut sd = sp.end_ptr();
      let mut nd = np.end_ptr();
      for v in it {
        // SAFETY: caller reserved `n` entries in both columns.
        unsafe {
          sd.write(v.as_secs());
          sd = sd.add(1);
          nd.write(v.subsec_nanos());
          nd = nd.add(1);
        }
      }
      // SAFETY: pointers stay within reserved capacity.
      unsafe {
        sp.set_end_ptr(sd);
        np.set_end_ptr(nd);
      }
    }
  }

  fn collect(&mut self, out: &mut Out) {
    self.sec.collect(out);
    self.nano.collect(out);
  }
}

#[derive(Default)]
pub struct DurDec<'a> {
  sec: IntDec<'a, u64>,
  nano: IntDec<'a, u32>,
}

impl<'a> Decoder<'a, Duration> for DurDec<'a> {
  const BATCH_DECODE: bool = true;

  fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
    self.sec.populate(inp, n)?;
    self.nano.populate(inp, n)?;
    self.nano.check(n, |u| u < 1_000_000_000)
  }

  #[inline(always)]
  fn decode(&mut self) -> Duration {
    Duration::new(self.sec.decode(), self.nano.decode())
  }

  #[inline(always)]
  unsafe fn decode_to(&mut self, out: *mut Duration, stride: usize, n: usize) {
    if let (Some(sc), Some(nc)) = (self.sec.prim(), self.nano.prim()) {
      let mut sp = sc.ptr();
      let mut np = nc.ptr();
      for i in 0..n {
        // SAFETY: `n` validated seconds and `< 1e9` nanos remain; caller guarantees writable targets.
        unsafe {
          let sec = sp.read_unaligned();
          let nano = np.read_unaligned();
          sp = sp.add(1);
          np = np.add(1);
          out.byte_add(i * stride).write(Duration::new(sec, nano));
        }
      }
      // SAFETY: advanced by `n`.
      unsafe {
        sc.set_ptr(sp);
        nc.set_ptr(np);
      }
    }
  }
}

impl Encode for Duration {
  type Enc = DurEnc;
}

impl<'a> Decode<'a> for Duration {
  type Dec = DurDec<'a>;
}
