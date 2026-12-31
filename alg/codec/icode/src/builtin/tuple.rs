//! Tuples: one column per position.

use std::mem::MaybeUninit;

use crate::{
  Result,
  coder::{Decode, Decoder, Encode, Encoder, In, Out},
  fast::{ColView, FastVec},
  pack::float::FloatDec,
};

macro_rules! and_all {
  ($a:expr) => { $a };
  ($a:expr, $($b:expr),+) => { $a && and_all!($($b),+) };
}

macro_rules! count_tt {
  () => { 0usize };
  ($x:tt $($rest:tt)*) => { 1usize + count_tt!($($rest)*) };
}

macro_rules! impl_tuple {
  ($(($($i:tt $t:ident $p:ident $d:ident)+))+) => {$(
    const _: () = {
      pub struct TupleEnc<$($t: Encode),+>($($t::Enc),+);

      impl<$($t: Encode),+> Default for TupleEnc<$($t),+> {
        fn default() -> Self {
          Self($($t::Enc::default()),+)
        }
      }

      impl<$($t: Encode),+> Encoder<($($t,)+)> for TupleEnc<$($t),+> {

        #[inline(always)]
        fn reserve(&mut self, n: usize) {
          $(self.$i.reserve(n);)+
        }

        #[inline(always)]
        fn encode(&mut self, v: &($($t,)+)) {
          $(self.$i.encode(&v.$i);)+
        }

        #[inline(always)]
        fn encode_iter<'v>(&mut self, it: impl Iterator<Item = &'v ($($t,)+)> + Clone)
        where
          ($($t,)+): 'v,
        {
          if and_all!($(<$t::Enc as Encoder<$t>>::HAS_PRIM),+)
            && let ($(Some($p),)+) = ($(self.$i.prim(),)+)
          {
            $(let mut $d = $p.end_ptr();)+
            for v in it {
              // SAFETY: caller reserved capacity in every column and `prim` guarantees plain bitwise copy.
              unsafe {
                $($d = FastVec::write_ref($d, &v.$i);)+
              }
            }
            // SAFETY: pointers stay within reserved capacity.
            unsafe { $($p.set_end_ptr($d);)+ }
          } else {
            $(self.$i.encode_iter(it.clone().map(|v| &v.$i));)+
          }
        }

        #[inline(always)]
        fn encode_slice_map<'v, U: 'v>(
          &mut self,
          it: impl Iterator<Item = &'v [U]> + Clone,
          f: impl Fn(&'v U) -> &'v ($($t,)+) + Copy,
        ) where
          ($($t,)+): 'v,
        {
          if and_all!($(<$t::Enc as Encoder<$t>>::HAS_PRIM),+)
            && let ($(Some($p),)+) = ($(self.$i.prim(),)+)
          {
            $(let mut $d = $p.end_ptr();)+
            for s in it {
              for u in s {
                let v = f(u);
                // SAFETY: caller reserved capacity in every column and `prim` guarantees plain bitwise copy.
                unsafe {
                  $($d = FastVec::write_ref($d, &v.$i);)+
                }
              }
            }
            // SAFETY: pointers stay within reserved capacity.
            unsafe { $($p.set_end_ptr($d);)+ }
          } else {
            $(self.$i.encode_slice_map(it.clone(), move |u| &f(u).$i);)+
          }
        }

        fn collect(&mut self, out: &mut Out) {
          $(self.$i.collect(out);)+
        }
      }

      impl<$($t: Encode),+> Encode for ($($t,)+) {
        type Enc = TupleEnc<$($t),+>;
      }

      pub struct TupleDec<'a, $($t: Decode<'a>),+>($($t::Dec),+);

      impl<'a, $($t: Decode<'a>),+> Default for TupleDec<'a, $($t),+> {
        fn default() -> Self {
          Self($($t::Dec::default()),+)
        }
      }

      impl<'a, $($t: Decode<'a>),+> Decoder<'a, ($($t,)+)> for TupleDec<'a, $($t),+> {
        const F32_N: usize = {
          let s = 0usize $(+ <$t::Dec as Decoder<'a, $t>>::F32_N)+;
          if and_all!($(<$t::Dec as Decoder<'a, $t>>::F32_N > 0),+) && s <= 16 { s } else { 0 }
        };
        const BATCH_DECODE: bool =
          count_tt!($($t)+) >= 2 $(|| <$t::Dec as Decoder<'a, $t>>::BATCH_DECODE)+;

        fn populate(&mut self, inp: &mut In<'a>, n: usize) -> Result<()> {
          $(self.$i.populate(inp, n)?;)+
          Ok(())
        }

        #[inline]
        fn validate(&self) -> Result<()> {
          $(self.$i.validate()?;)+
          Ok(())
        }

        #[inline(always)]
        fn decode_in(&mut self, out: &mut MaybeUninit<($($t,)+)>) {
          let p = out.as_mut_ptr();
          // SAFETY: each field pointer stays inside `out` and is written once.
          unsafe {
            $(self.$i.decode_in(&mut *(&raw mut (*p).$i).cast::<MaybeUninit<$t>>());)+
          }
        }

        #[inline(always)]
        unsafe fn decode_to(&mut self, out: *mut ($($t,)+), stride: usize, n: usize) {
          if n == 0 {
            return;
          }
          const K: usize = count_tt!($($t)+);
          if and_all!($(<$t::Dec as Decoder<'a, $t>>::HAS_PRIM),+) {
            if let ($(Some($p),)+) = ($(self.$i.prim(),)+) {
              $(let mut $d = $p.ptr();)+
              for row in 0..n {
                // SAFETY: caller guarantees `n` writable slots at `stride`; `prim` holds `n` valid items.
                unsafe {
                  let dst = out.byte_add(row * stride);
                  $($d = ColView::read_to($d, &raw mut (*dst).$i);)+
                }
              }
              // SAFETY: advanced each cursor by `n`.
              unsafe { $($p.set_ptr($d);)+ }
            }
          } else if (2..=4).contains(&K) && and_all!($(<$t::Dec as Decoder<'a, $t>>::HAS_F32),+) {
            if let ($(Some($p),)+) = ($(self.$i.as_f32(),)+) {
              let base = out as usize;
              // SAFETY: `n > 0`, caller guarantees `n` writable slots at `stride`; fields lie inside `out`.
              unsafe {
                FloatDec::decode_group(
                  [$($p),+],
                  out.cast::<u8>(),
                  [$(((&raw mut (*out).$i) as usize).wrapping_sub(base)),+],
                  stride,
                  n,
                );
              }
            }
          } else {
            // SAFETY: field pointers of each slot (`n > 0`), forwarded with the same stride.
            unsafe {
              $(self.$i.decode_to(&raw mut (*out).$i, stride, n);)+
            }
          }
        }

        #[inline(always)]
        unsafe fn collect_f32(
          &mut self,
          base_off: usize,
          dec_li: &mut [*mut FloatDec<'a, f32>],
          off_li: &mut [usize],
          idx: &mut usize,
        ) {
          if Self::F32_N > 0 {
            let slot = MaybeUninit::<($($t,)+)>::uninit();
            let base = slot.as_ptr();
            let b = base as usize;
            // SAFETY: `slot` is an allocated stack place; raw field projections stay in-bounds.
            unsafe {
              $(
                self.$i.collect_f32(
                  base_off + ((&raw const (*base).$i) as usize).wrapping_sub(b),
                  dec_li,
                  off_li,
                  idx,
                );
              )+
            }
          }
        }
      }

      impl<'a, $($t: Decode<'a>),+> Decode<'a> for ($($t,)+) {
        type Dec = TupleDec<'a, $($t),+>;
      }
    };
  )+};
}

impl_tuple! {
  (0 A p0 d0)
  (0 A p0 d0 1 B p1 d1)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4 5 F p5 d5)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4 5 F p5 d5 6 G p6 d6)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4 5 F p5 d5 6 G p6 d6 7 H p7 d7)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4 5 F p5 d5 6 G p6 d6 7 H p7 d7 8 I p8 d8)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4 5 F p5 d5 6 G p6 d6 7 H p7 d7 8 I p8 d8 9 J p9 d9)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4 5 F p5 d5 6 G p6 d6 7 H p7 d7 8 I p8 d8 9 J p9 d9 10 K p10 d10)
  (0 A p0 d0 1 B p1 d1 2 C p2 d2 3 D p3 d3 4 E p4 d4 5 F p5 d5 6 G p6 d6 7 H p7 d7 8 I p8 d8 9 J p9 d9 10 K p10 d10 11 L p11 d11)
}
