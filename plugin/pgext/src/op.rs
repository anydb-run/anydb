//! Operand widening and checked arithmetic for the generated operator matrix.

use core::cmp::Ordering;

use anydb_int::{ExtInt, Int8, Int128, Uint8, Uint16, Uint32, Uint64, Uint128};
use pgrx::{AnyNumeric, pg_sys};

use crate::error;

/// A supported integer operand, either an extension wrapper or a PostgreSQL
/// built-in integer.
pub trait IntValue: Copy {
  /// Narrows to `i128` when the value fits.
  fn i128_opt(self) -> Option<i128>;
  /// Exact signed view; raises `22003` above `i128::MAX`.
  fn i128_value(self) -> i128 {
    self.i128_opt().unwrap_or_else(|| error::out_of_range())
  }
  /// Exact unsigned view; raises `22003` for negative values.
  fn u128_value(self) -> u128;
  /// Reinterprets the value as 128 two's-complement bits without range checks.
  fn bit_u128(self) -> u128;
  /// Lossy floating-point view used by the float operator pair.
  fn f64_value(self) -> f64;
  /// Exact arbitrary-precision view used by the numeric operator pair.
  fn numeric(self) -> AnyNumeric;
}

/// A result type reachable from any [`IntValue`].
pub trait IntTarget: Copy {
  /// Converts from a signed 128-bit value.
  fn from_i128_exact(value: i128) -> Self;
  /// Converts from an unsigned 128-bit value.
  fn from_u128_exact(value: u128) -> Self;
}

/// Bitwise operations on a concrete result type.
pub trait BitValue: Copy {
  /// Bitwise AND.
  fn bit_and(self, rhs: Self) -> Self;
  /// Bitwise OR.
  fn bit_or(self, rhs: Self) -> Self;
  /// Bitwise XOR.
  fn bit_xor(self, rhs: Self) -> Self;
  /// Bitwise NOT.
  fn bit_not(self) -> Self;
}

/// Converts a signed result into a concrete target type.
pub fn from_i128<T: IntTarget>(value: i128) -> T {
  T::from_i128_exact(value)
}

/// Converts an unsigned result into a concrete target type.
pub fn from_u128<T: IntTarget>(value: u128) -> T {
  T::from_u128_exact(value)
}

/// Converts any supported integer into a concrete target type.
pub fn cast<T: IntTarget>(value: impl IntValue) -> T {
  value.i128_opt().map_or_else(
    || T::from_u128_exact(value.u128_value()),
    T::from_i128_exact,
  )
}

/// Checked addition on the signed 128-bit domain.
pub fn add(left: i128, right: i128) -> i128 {
  left
    .checked_add(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked subtraction on the signed 128-bit domain.
pub fn sub(left: i128, right: i128) -> i128 {
  left
    .checked_sub(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked multiplication on the signed 128-bit domain.
pub fn mul(left: i128, right: i128) -> i128 {
  left
    .checked_mul(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked division with a dedicated zero-divisor error.
pub fn div(left: i128, right: i128) -> i128 {
  if right == 0 {
    error::division_by_zero()
  }
  left
    .checked_div(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked remainder; `MIN % -1` is zero, as SQL requires.
pub fn rem(left: i128, right: i128) -> i128 {
  if right == 0 {
    error::division_by_zero()
  }
  left.checked_rem(right).unwrap_or(0)
}

/// Checked addition on the unsigned 128-bit domain.
pub fn add_u128(left: u128, right: u128) -> u128 {
  left
    .checked_add(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked subtraction on the unsigned 128-bit domain.
pub fn sub_u128(left: u128, right: u128) -> u128 {
  left
    .checked_sub(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked multiplication on the unsigned 128-bit domain.
pub fn mul_u128(left: u128, right: u128) -> u128 {
  left
    .checked_mul(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked division on the unsigned 128-bit domain.
pub fn div_u128(left: u128, right: u128) -> u128 {
  if right == 0 {
    error::division_by_zero()
  }
  left
    .checked_div(right)
    .unwrap_or_else(|| error::out_of_range())
}

/// Checked remainder on the unsigned 128-bit domain.
pub fn rem_u128(left: u128, right: u128) -> u128 {
  if right == 0 {
    error::division_by_zero()
  }
  left % right
}

/// Checked negation on the signed 128-bit domain.
pub fn neg(value: i128) -> i128 {
  value.checked_neg().unwrap_or_else(|| error::out_of_range())
}

/// Checked left shift; rejects negative and oversized counts.
pub fn shl<T: ExtInt>(value: T, shift: i32) -> T {
  u32::try_from(shift)
    .ok()
    .and_then(|count| value.checked_shl(count))
    .unwrap_or_else(|| error::invalid_shift())
}

/// Checked right shift; rejects negative and oversized counts.
pub fn shr<T: ExtInt>(value: T, shift: i32) -> T {
  u32::try_from(shift)
    .ok()
    .and_then(|count| value.checked_shr(count))
    .unwrap_or_else(|| error::invalid_shift())
}

/// Compares two supported integers without losing the unsigned 128-bit range.
pub fn compare(left: impl IntValue, right: impl IntValue) -> Ordering {
  match (left.i128_opt(), right.i128_opt()) {
    (Some(left), Some(right)) => left.cmp(&right),
    (None, Some(_)) => Ordering::Greater,
    (Some(_), None) => Ordering::Less,
    (None, None) => left.u128_value().cmp(&right.u128_value()),
  }
}

/// Compares two supported integers and returns the btree convention `-1/0/1`.
pub fn order(left: impl IntValue, right: impl IntValue) -> i32 {
  match compare(left, right) {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }
}

/// Equality on the integer domain.
pub fn eq(left: impl IntValue, right: impl IntValue) -> bool {
  compare(left, right) == Ordering::Equal
}

/// Inequality on the integer domain.
pub fn ne(left: impl IntValue, right: impl IntValue) -> bool {
  compare(left, right) != Ordering::Equal
}

/// Less-than on the integer domain.
pub fn lt(left: impl IntValue, right: impl IntValue) -> bool {
  compare(left, right) == Ordering::Less
}

/// Less-than-or-equal on the integer domain.
pub fn le(left: impl IntValue, right: impl IntValue) -> bool {
  compare(left, right) != Ordering::Greater
}

/// Greater-than on the integer domain.
pub fn gt(left: impl IntValue, right: impl IntValue) -> bool {
  compare(left, right) == Ordering::Greater
}

/// Greater-than-or-equal on the integer domain.
pub fn ge(left: impl IntValue, right: impl IntValue) -> bool {
  compare(left, right) != Ordering::Less
}

/// Compares two floats with PostgreSQL's NaN ordering: NaN is the maximum and
/// equals itself.
pub fn compare_f64(left: f64, right: f64) -> Ordering {
  match (left.is_nan(), right.is_nan()) {
    (true, true) => Ordering::Equal,
    (true, false) => Ordering::Greater,
    (false, true) => Ordering::Less,
    (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
  }
}

/// Float equality with PostgreSQL NaN semantics.
pub fn f64_eq(left: f64, right: f64) -> bool {
  compare_f64(left, right) == Ordering::Equal
}

/// Float inequality with PostgreSQL NaN semantics.
pub fn f64_ne(left: f64, right: f64) -> bool {
  compare_f64(left, right) != Ordering::Equal
}

/// Float less-than with PostgreSQL NaN semantics.
pub fn f64_lt(left: f64, right: f64) -> bool {
  compare_f64(left, right) == Ordering::Less
}

/// Float less-than-or-equal with PostgreSQL NaN semantics.
pub fn f64_le(left: f64, right: f64) -> bool {
  compare_f64(left, right) != Ordering::Greater
}

/// Float greater-than with PostgreSQL NaN semantics.
pub fn f64_gt(left: f64, right: f64) -> bool {
  compare_f64(left, right) == Ordering::Greater
}

/// Float greater-than-or-equal with PostgreSQL NaN semantics.
pub fn f64_ge(left: f64, right: f64) -> bool {
  compare_f64(left, right) != Ordering::Less
}

/// Float predicate used by the finite-result guard.
trait FloatValue: Copy {
  /// Whether the value is neither infinite nor NaN.
  fn is_finite(self) -> bool;
}

impl FloatValue for f32 {
  #[inline]
  fn is_finite(self) -> bool {
    f32::is_finite(self)
  }
}

impl FloatValue for f64 {
  #[inline]
  fn is_finite(self) -> bool {
    f64::is_finite(self)
  }
}

/// Rejects a non-finite result produced from finite operands.
#[inline]
fn check_finite<T: FloatValue>(result: T, left: T, right: T) -> T {
  if left.is_finite() && right.is_finite() && !result.is_finite() {
    error::out_of_range()
  }
  result
}

macro_rules! define_float_arith {
  ($add:ident, $sub:ident, $mul:ident, $div:ident, $rem:ident, $ty:ty) => {
    /// Float addition that raises `22003` when finite operands overflow.
    pub fn $add(left: $ty, right: $ty) -> $ty {
      check_finite(left + right, left, right)
    }

    /// Float subtraction that raises `22003` when finite operands overflow.
    pub fn $sub(left: $ty, right: $ty) -> $ty {
      check_finite(left - right, left, right)
    }

    /// Float multiplication that raises `22003` when finite operands overflow.
    pub fn $mul(left: $ty, right: $ty) -> $ty {
      check_finite(left * right, left, right)
    }

    /// Float division; a zero divisor raises `22012` like PostgreSQL.
    pub fn $div(left: $ty, right: $ty) -> $ty {
      if right == 0.0 {
        error::division_by_zero()
      }
      check_finite(left / right, left, right)
    }

    /// Float remainder with the same finite-result guard.
    pub fn $rem(left: $ty, right: $ty) -> $ty {
      if right == 0.0 {
        error::division_by_zero()
      }
      check_finite(left % right, left, right)
    }
  };
}

define_float_arith!(f32_add, f32_sub, f32_mul, f32_div, f32_rem, f32);
define_float_arith!(f64_add, f64_sub, f64_mul, f64_div, f64_rem, f64);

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

/// Wraps PostgreSQL's `hash_bytes_uint32` for the hash support functions.
pub fn hash32<T: HashFold>(value: T) -> i32 {
  // SAFETY: `hash_bytes_uint32` takes its argument by value and dereferences
  // no pointer.
  unsafe { pg_sys::hash_bytes_uint32(value.hash_fold()) as i32 }
}

macro_rules! impl_builtin {
  ($ty:ty) => {
    impl IntValue for $ty {
      #[inline]
      fn i128_opt(self) -> Option<i128> {
        Some(i128::from(self))
      }

      #[inline]
      fn u128_value(self) -> u128 {
        u128::try_from(self).unwrap_or_else(|_| error::out_of_range())
      }

      #[inline]
      fn bit_u128(self) -> u128 {
        self as u128
      }

      #[inline]
      fn f64_value(self) -> f64 {
        self as f64
      }

      #[inline]
      fn numeric(self) -> AnyNumeric {
        AnyNumeric::from(self)
      }
    }

    impl IntTarget for $ty {
      #[inline]
      fn from_i128_exact(value: i128) -> Self {
        <$ty>::try_from(value).unwrap_or_else(|_| error::out_of_range())
      }

      #[inline]
      fn from_u128_exact(value: u128) -> Self {
        <$ty>::try_from(value).unwrap_or_else(|_| error::out_of_range())
      }
    }

    impl BitValue for $ty {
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

      #[inline]
      fn bit_not(self) -> Self {
        !self
      }
    }
  };
}

impl_builtin!(i16);
impl_builtin!(i32);
impl_builtin!(i64);
