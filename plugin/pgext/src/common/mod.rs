//! Shared traits, checked arithmetic, binary I/O, aggregates and declaration
//! macros for the generated fixed-width integer modules under `src/int/`.

use pgrx::PgMemoryContexts;
#[macro_use]
mod datum;
#[macro_use]
mod hash_ops;
#[macro_use]
mod int_ops;
#[macro_use]
mod pair;

use core::{cmp::Ordering, slice::from_raw_parts};
use std::mem::take;

use anydb_int::{ExtInt, Int8, Int128, Uint8, Uint16, Uint32, Uint64, Uint128};
use pgrx::{AnyNumeric, PostgresType, datum::Internal, pg_sys};
use serde::{Deserialize, Serialize};

use crate::error;

/// Fixed-width byte count of the 128-bit integer types.
pub const WIDE_BYTE_LEN: usize = 16;

/// Maps a PostgreSQL built-in or extension integer wrapper to its Rust primitive.
pub(crate) trait RawInt: Copy {
  /// Underlying primitive integer type.
  type Raw: Copy;

  /// Unwraps the primitive value.
  fn raw(self) -> Self::Raw;
  /// Wraps a primitive value.
  fn from_raw(raw: Self::Raw) -> Self;
}

macro_rules! impl_builtin_raw {
  ($($ty:ty),* $(,)?) => {
    $(
      impl RawInt for $ty {
        type Raw = Self;

        #[inline]
        fn raw(self) -> Self {
          self
        }

        #[inline]
        fn from_raw(raw: Self) -> Self {
          raw
        }
      }
    )*
  };
}

impl_builtin_raw!(i16, i32, i64);

/// Checked integer arithmetic and bitwise operations at native width.
pub(crate) trait CheckedInt: Copy {
  /// Checked addition; raises `22003` on overflow.
  fn add(self, rhs: Self) -> Self;
  /// Checked subtraction; raises `22003` on overflow.
  fn sub(self, rhs: Self) -> Self;
  /// Checked multiplication; raises `22003` on overflow.
  fn mul(self, rhs: Self) -> Self;
  /// Checked division; raises `22012` on zero and `22003` on overflow.
  fn div(self, rhs: Self) -> Self;
  /// Checked remainder; raises `22012` on zero and returns `0` for `MIN % -1`.
  fn rem(self, rhs: Self) -> Self;
  /// Bitwise AND.
  fn bit_and(self, rhs: Self) -> Self;
  /// Bitwise OR.
  fn bit_or(self, rhs: Self) -> Self;
  /// Bitwise XOR.
  fn bit_xor(self, rhs: Self) -> Self;
}

macro_rules! impl_checked_int {
  (signed $($ty:ty),* $(,)?) => {
    $(
      impl CheckedInt for $ty {
        #[inline]
        fn add(self, rhs: Self) -> Self {
          self.checked_add(rhs).unwrap_or_else(|| error::out_of_range())
        }

        #[inline]
        fn sub(self, rhs: Self) -> Self {
          self.checked_sub(rhs).unwrap_or_else(|| error::out_of_range())
        }

        #[inline]
        fn mul(self, rhs: Self) -> Self {
          self.checked_mul(rhs).unwrap_or_else(|| error::out_of_range())
        }

        #[inline]
        fn div(self, rhs: Self) -> Self {
          if rhs == 0 {
            error::division_by_zero()
          }
          self.checked_div(rhs).unwrap_or_else(|| error::out_of_range())
        }

        #[inline]
        fn rem(self, rhs: Self) -> Self {
          if rhs == 0 {
            error::division_by_zero()
          }
          if rhs == -1 {
            0
          } else {
            self % rhs
          }
        }

        #[inline]
        fn bit_and(self, rhs: Self) -> Self {
          self & rhs
        }

        #[inline]
        fn bit_or(self, rhs: Self) -> Self {
          self | rhs
        }

        #[inline]
        fn bit_xor(self, rhs: Self) -> Self {
          self ^ rhs
        }
      }
    )*
  };
  (unsigned $($ty:ty),* $(,)?) => {
    $(
      impl CheckedInt for $ty {
        #[inline]
        fn add(self, rhs: Self) -> Self {
          self.checked_add(rhs).unwrap_or_else(|| error::out_of_range())
        }

        #[inline]
        fn sub(self, rhs: Self) -> Self {
          self.checked_sub(rhs).unwrap_or_else(|| error::out_of_range())
        }

        #[inline]
        fn mul(self, rhs: Self) -> Self {
          self.checked_mul(rhs).unwrap_or_else(|| error::out_of_range())
        }

        #[inline]
        fn div(self, rhs: Self) -> Self {
          if rhs == 0 {
            error::division_by_zero()
          }
          self / rhs
        }

        #[inline]
        fn rem(self, rhs: Self) -> Self {
          if rhs == 0 {
            error::division_by_zero()
          }
          self % rhs
        }

        #[inline]
        fn bit_and(self, rhs: Self) -> Self {
          self & rhs
        }

        #[inline]
        fn bit_or(self, rhs: Self) -> Self {
          self | rhs
        }

        #[inline]
        fn bit_xor(self, rhs: Self) -> Self {
          self ^ rhs
        }
      }
    )*
  };
}

impl_checked_int!(signed i8, i16, i32, i64, i128);
impl_checked_int!(unsigned u8, u16, u32, u64, u128);

/// Exact `f64` range bounds for rounding casts into a fixed-width integer.
pub(crate) trait FloatBounds: Copy {
  /// Inclusive lower bound as an exact `f64`.
  const F64_MIN: f64;
  /// Exclusive upper bound as an exact power-of-two `f64`.
  const F64_UPPER_EXCL: f64;

  /// Converts an already range-checked, rounded, finite `f64`.
  fn from_f64_checked(value: f64) -> Self;
}

const F64_POW2_64: f64 = f64::from_bits((1023 + 64) << 52);
const F64_POW2_127: f64 = f64::from_bits((1023 + 127) << 52);
const F64_NEG_POW2_127: f64 = f64::from_bits((1_u64 << 63) | ((1023 + 127) << 52));
const F64_POW2_128: f64 = f64::from_bits((1023 + 128) << 52);

macro_rules! impl_float_bounds {
  ($($ty:ty, $min:expr, $upper_excl:expr);* $(;)?) => {
    $(
      impl FloatBounds for $ty {
        const F64_MIN: f64 = $min;
        const F64_UPPER_EXCL: f64 = $upper_excl;

        #[inline]
        fn from_f64_checked(value: f64) -> Self {
          value as Self
        }
      }
    )*
  };
}

impl_float_bounds! {
  i8, -128.0, 128.0;
  u8, 0.0, 256.0;
  u16, 0.0, 65_536.0;
  u32, 0.0, 4_294_967_296.0;
  u64, 0.0, F64_POW2_64;
  i128, F64_NEG_POW2_127, F64_POW2_127;
  u128, 0.0, F64_POW2_128;
}

/// Converts `f64` to a fixed-width integer using round-half-to-even semantics,
/// matching PostgreSQL's built-in float-to-integer casts.
#[inline]
pub(crate) fn from_f64<T: RawInt>(value: f64) -> T
where
  T::Raw: FloatBounds,
{
  if !value.is_finite() {
    error::out_of_range()
  }
  let rounded = value.round_ties_even();
  if rounded >= T::Raw::F64_MIN && rounded < T::Raw::F64_UPPER_EXCL {
    T::from_raw(T::Raw::from_f64_checked(rounded))
  } else {
    error::out_of_range()
  }
}

/// Checked fallible conversion that raises `22003` on range failure.
#[inline]
pub fn try_cast<From, To>(value: From) -> To
where
  To: TryFrom<From>,
{
  To::try_from(value).unwrap_or_else(|_| error::out_of_range())
}

/// Converts an `Ordering` to PostgreSQL's btree `-1/0/1` convention.
#[inline]
pub fn ord_i32(order: Ordering) -> i32 {
  match order {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }
}

/// Compares `u128` against `i128` without losing the upper unsigned bit.
#[inline]
pub fn cmp_u128_i128(left: u128, right: i128) -> Ordering {
  if right < 0 {
    Ordering::Greater
  } else {
    left.cmp(&(right as u128))
  }
}

/// Compares `i128` against `u128` without losing the upper unsigned bit.
#[inline]
pub fn cmp_i128_u128(left: i128, right: u128) -> Ordering {
  if left < 0 {
    Ordering::Less
  } else {
    (left as u128).cmp(&right)
  }
}

/// Checked left shift; rejects negative and oversized counts.
#[inline]
pub fn shl<T: ExtInt>(value: T, shift: i32) -> T {
  u32::try_from(shift)
    .ok()
    .and_then(|count| value.checked_shl(count))
    .unwrap_or_else(|| error::invalid_shift())
}

/// Checked right shift; rejects negative and oversized counts.
#[inline]
pub fn shr<T: ExtInt>(value: T, shift: i32) -> T {
  u32::try_from(shift)
    .ok()
    .and_then(|count| value.checked_shr(count))
    .unwrap_or_else(|| error::invalid_shift())
}

/// Folds a fixed-width integer into PostgreSQL's 32-bit hash input.
pub trait HashFold: Copy {
  /// Returns the fold consumed by `hash_bytes_uint32`.
  fn hash_fold(self) -> u32;
}

/// XOR-folds a 128-bit value into 32 bits.
#[inline]
fn fold_u128(value: u128) -> u32 {
  (value as u32) ^ ((value >> 32) as u32) ^ ((value >> 64) as u32) ^ ((value >> 96) as u32)
}

impl HashFold for Int8 {
  #[inline]
  fn hash_fold(self) -> u32 {
    self.get() as i32 as u32
  }
}

impl HashFold for Uint8 {
  #[inline]
  fn hash_fold(self) -> u32 {
    u32::from(self.get())
  }
}

impl HashFold for Uint16 {
  #[inline]
  fn hash_fold(self) -> u32 {
    u32::from(self.get())
  }
}

impl HashFold for Uint32 {
  #[inline]
  fn hash_fold(self) -> u32 {
    self.get()
  }
}

impl HashFold for Uint64 {
  #[inline]
  fn hash_fold(self) -> u32 {
    let value = self.get();
    (value as u32) ^ ((value >> 32) as u32)
  }
}

impl HashFold for Int128 {
  #[inline]
  fn hash_fold(self) -> u32 {
    let value = self.get();
    let folded = fold_u128(value as u128);
    // PostgreSQL inverts the high half for negative `int8` values, so the
    // folded 128-bit hash inverts the sign-extended result to stay compatible
    // across the shared integer hash family.
    if value < 0 { !folded } else { folded }
  }
}

impl HashFold for Uint128 {
  #[inline]
  fn hash_fold(self) -> u32 {
    fold_u128(self.get())
  }
}

/// Wraps PostgreSQL's `hash_bytes_uint32` for the integer hash support functions.
#[inline]
pub fn hash_u32<T: HashFold>(value: T) -> i32 {
  // SAFETY: `hash_bytes_uint32` takes its argument by value and dereferences
  // no pointer.
  unsafe { pg_sys::hash_bytes_uint32(value.hash_fold()) as i32 }
}

/// Computes PostgreSQL's 32-bit hash over a fixed-width byte slice.
#[inline]
pub fn hash_bytes_i32(raw: &[u8]) -> i32 {
  // SAFETY: `raw` is initialized for `raw.len()` bytes and `hash_bytes` only
  // reads those bytes.
  unsafe { pg_sys::hash_bytes(raw.as_ptr(), raw.len() as i32) as i32 }
}

/// Computes PostgreSQL's 64-bit extended hash over a fixed-width byte slice.
#[inline]
pub fn hash_bytes_extended_i64(raw: &[u8], seed: i64) -> i64 {
  // SAFETY: `raw` is initialized for `raw.len()` bytes and
  // `hash_bytes_extended` only reads those bytes.
  unsafe { pg_sys::hash_bytes_extended(raw.as_ptr(), raw.len() as i32, seed as u64) as i64 }
}

/// Receives `N` raw bytes from PostgreSQL's binary protocol without heap allocation.
pub fn recv_fixed<const N: usize>(input: Internal) -> [u8; N] {
  // SAFETY: PostgreSQL passes a live `StringInfoData` to every typreceive
  // function for the duration of the call.
  let Some(message) = (unsafe { input.get::<pg_sys::StringInfoData>() }) else {
    error::invalid_binary()
  };
  let message = message as *const pg_sys::StringInfoData as pg_sys::StringInfo;
  // SAFETY: `message` is a valid StringInfo; `pq_getmsgbytes` raises on
  // underflow and returns a pointer valid until the end of the call.
  let ptr = unsafe { pg_sys::pq_getmsgbytes(message, N as i32) };
  // SAFETY: `pq_getmsgbytes` returned at least `N` initialized bytes.
  let byte_li = unsafe { from_raw_parts(ptr.cast::<u8>(), N) };
  // SAFETY: `message` is a valid StringInfo; trailing bytes are a protocol
  // error that `pq_getmsgend` reports.
  unsafe { pg_sys::pq_getmsgend(message) };
  let mut field = [0_u8; N];
  field.copy_from_slice(byte_li);
  field
}

/// Receives a fixed-width big-endian integer without heap allocation.
pub fn recv_be<T: ExtInt>(input: Internal) -> T {
  // SAFETY: PostgreSQL passes a live `StringInfoData` to every typreceive
  // function for the duration of the call.
  let Some(message) = (unsafe { input.get::<pg_sys::StringInfoData>() }) else {
    error::invalid_binary()
  };
  let message = message as *const pg_sys::StringInfoData as pg_sys::StringInfo;
  // SAFETY: `message` is a valid StringInfo; `pq_getmsgbytes` raises on
  // underflow and returns a slice valid until the end of the call.
  let ptr = unsafe { pg_sys::pq_getmsgbytes(message, T::BYTE_LEN as i32) };
  // SAFETY: `pq_getmsgbytes` returned at least `T::BYTE_LEN` initialized bytes.
  let byte_li = unsafe { from_raw_parts(ptr.cast::<u8>(), T::BYTE_LEN) };
  // SAFETY: `message` is a valid StringInfo; trailing bytes are a protocol
  // error that `pq_getmsgend` reports.
  unsafe { pg_sys::pq_getmsgend(message) };
  T::decode_be(byte_li).unwrap_or_else(|_| error::invalid_binary())
}

/// Encodes a fixed-width big-endian integer via a stack buffer.
pub fn send_be<T: ExtInt>(value: T) -> Vec<u8> {
  let mut buf = [0_u8; WIDE_BYTE_LEN];
  let out = &mut buf[..T::BYTE_LEN];
  value
    .encode_be(out)
    .unwrap_or_else(|_| error::invalid_binary());
  out.to_vec()
}

/// Allocates `N` bytes in `CurrentMemoryContext` and copies `raw` into it.
#[inline]
pub fn write_fixed<const N: usize>(raw: &[u8; N]) -> pg_sys::Datum {
  // SAFETY: `CurrentMemoryContext` is valid on the backend thread and the
  // allocation outlives the call frame.
  let slot = unsafe { PgMemoryContexts::CurrentMemoryContext.palloc_slice::<u8>(N) };
  slot.copy_from_slice(raw);
  slot.as_ptr().into()
}

/// Reads `N` raw bytes from a fixed-length by-reference datum.
#[inline]
pub fn read_fixed<const N: usize>(datum: pg_sys::Datum) -> [u8; N] {
  // SAFETY: callers pass a datum known to point at `N` initialized bytes.
  let source = unsafe { from_raw_parts(datum.cast_mut_ptr::<u8>(), N) };
  let mut field = [0_u8; N];
  field.copy_from_slice(source);
  field
}

/// Running count and sum for the `avg` aggregates.
#[derive(Debug, Default, Serialize, Deserialize, PostgresType)]
pub struct AvgState {
  /// Number of non-null input values.
  pub count: i64,
  /// Exact sum of the values seen so far.
  pub sum: AnyNumeric,
}

impl AvgState {
  /// Adds one value to the running state.
  #[inline]
  pub fn push(&mut self, value: AnyNumeric) {
    self.count = self
      .count
      .checked_add(1)
      .unwrap_or_else(|| error::out_of_range());
    self.sum = take(&mut self.sum) + value;
  }
}

/// Finalizes an `avg` aggregate; an empty input yields SQL NULL.
#[pgrx::pg_extern(immutable, parallel_safe)]
fn avg_final(state: Option<AvgState>) -> Option<AnyNumeric> {
  state.and_then(|state| {
    if state.count == 0 {
      None
    } else {
      Some(state.sum / AnyNumeric::from(state.count))
    }
  })
}
