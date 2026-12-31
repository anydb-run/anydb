//! Datasets of djkoloski/rust_serialization_benchmark (same generators and seed).

use std::array::from_fn;
pub mod data;

use std::ops::Range;

use rand::Rng;
use rand_pcg::Lcg64Xsh32;

/// First 20 digits of pi, as upstream.
pub fn rng() -> Lcg64Xsh32 {
  Lcg64Xsh32::new(3_141_592_653, 5_897_932_384)
}

pub trait Generate {
  fn generate<R: Rng>(rng: &mut R) -> Self;
}

impl Generate for () {
  fn generate<R: Rng>(_: &mut R) -> Self {}
}

macro_rules! gen_prim {
  ($($t:ty),+) => {$(
    impl Generate for $t {
      fn generate<R: Rng>(rng: &mut R) -> Self {
        rng.r#gen()
      }
    }
  )+};
}

gen_prim!(u8, u16, u32, u64, i8, i16, i32, i64, f32, f64);

impl Generate for bool {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    rng.gen_bool(0.5)
  }
}

impl<A: Generate, B: Generate> Generate for (A, B) {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    (A::generate(rng), B::generate(rng))
  }
}

impl<A: Generate, B: Generate, C: Generate> Generate for (A, B, C) {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    (A::generate(rng), B::generate(rng), C::generate(rng))
  }
}

impl<T: Generate, const N: usize> Generate for [T; N] {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    from_fn(|_| T::generate(rng))
  }
}

impl<T: Generate> Generate for Option<T> {
  fn generate<R: Rng>(rng: &mut R) -> Self {
    if rng.gen_bool(0.5) {
      Some(T::generate(rng))
    } else {
      None
    }
  }
}

pub fn generate_vec<R: Rng, T: Generate>(rng: &mut R, range: Range<usize>) -> Vec<T> {
  let len = rng.gen_range(range);
  (0..len).map(|_| T::generate(rng)).collect()
}
