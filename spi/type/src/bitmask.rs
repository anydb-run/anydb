//! Shared declarative macro generating standard bitmask methods and bitwise operator traits.

/// Generates standard bitmask constructors, predicates, set operations, and bitwise traits
/// for a `#[repr(transparent)]` tuple struct wrapping an unsigned integer (`u8`, `u16`, `u32`, `u64`).
///
/// Callers must bring `core::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not}`
/// into scope so the generated trait implementations obey `clippy::absolute_paths`.
#[doc(hidden)]
#[macro_export]
macro_rules! impl_bitmask {
  ($name:ident, $repr:ty) => {
    $crate::impl_bitmask!($name, $repr, core);

    impl $name {
      /// Returns `true` when all bits in `other` are set in `self`.
      #[inline]
      pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
      }
    }
  };
  ($name:ident, $repr:ty, core) => {
    impl $name {
      /// Wraps raw mask bits without validation.
      #[inline]
      pub const fn from_raw(raw: $repr) -> Self {
        Self(raw)
      }

      /// Returns raw mask bits.
      #[inline]
      pub const fn raw(self) -> $repr {
        self.0
      }

      /// Returns `true` when no bit is set.
      #[inline]
      pub const fn is_empty(self) -> bool {
        self.0 == 0
      }

      /// Union of two bitmasks.
      #[inline]
      pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
      }

      /// Intersection of two bitmasks.
      #[inline]
      pub const fn intersect(self, other: Self) -> Self {
        Self(self.0 & other.0)
      }

      /// Difference `self & !other`.
      #[inline]
      pub const fn difference(self, other: Self) -> Self {
        Self(self.0 & !other.0)
      }
    }

    impl BitAnd for $name {
      type Output = Self;

      #[inline]
      fn bitand(self, rhs: Self) -> Self::Output {
        Self(self.0 & rhs.0)
      }
    }

    impl BitAndAssign for $name {
      #[inline]
      fn bitand_assign(&mut self, rhs: Self) {
        self.0 &= rhs.0;
      }
    }

    impl BitOr for $name {
      type Output = Self;

      #[inline]
      fn bitor(self, rhs: Self) -> Self::Output {
        Self(self.0 | rhs.0)
      }
    }

    impl BitOrAssign for $name {
      #[inline]
      fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
      }
    }

    impl BitXor for $name {
      type Output = Self;

      #[inline]
      fn bitxor(self, rhs: Self) -> Self::Output {
        Self(self.0 ^ rhs.0)
      }
    }

    impl BitXorAssign for $name {
      #[inline]
      fn bitxor_assign(&mut self, rhs: Self) {
        self.0 ^= rhs.0;
      }
    }

    impl Not for $name {
      type Output = Self;

      #[inline]
      fn not(self) -> Self::Output {
        Self(!self.0)
      }
    }
  };
}
