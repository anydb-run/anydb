//! Fixed-width unsigned integer abstraction shared by packers and kernels.

/// Unsigned integer stored as `SIZE` little-endian byte planes.
pub trait UInt: Copy + Ord + Default + Send + Sync + 'static {
  const SIZE: usize;
  const ZERO: Self;
  const MAX: Self;
  /// Sign bit of the same-width signed type.
  const SIGN: Self;

  /// Byte `k` (little-endian order).
  fn byte(self, k: usize) -> u8;
  /// Low 32 bits truncated without bounds checks.
  fn low_u32(self) -> u32;
  /// `b << (8 * k)`.
  fn from_byte(b: u8, k: usize) -> Self;
  fn wsub(self, o: Self) -> Self;
  fn wadd(self, o: Self) -> Self;
  fn xor(self, o: Self) -> Self;
  fn rotl1(self) -> Self;
  /// Minimal byte count to hold `self`.
  fn width(self) -> usize;
  fn put_le(self, out: &mut Vec<u8>);
  /// SAFETY-free read of `SIZE` LE bytes from the start of `b` (`b.len() >= SIZE`).
  fn get_le(b: &[u8]) -> Self;
}

macro_rules! impl_uint {
  ($($t:ty),+) => {$(
    impl UInt for $t {
      const SIZE: usize = size_of::<$t>();
      const ZERO: Self = 0;
      const MAX: Self = <$t>::MAX;
      const SIGN: Self = 1 << (<$t>::BITS - 1);

      #[inline(always)]
      fn byte(self, k: usize) -> u8 {
        (self >> (8 * k)) as u8
      }

      #[inline(always)]
      fn low_u32(self) -> u32 {
        self as u32
      }

      #[inline(always)]
      fn from_byte(b: u8, k: usize) -> Self {
        Self::from(b) << (8 * k)
      }

      #[inline(always)]
      fn wsub(self, o: Self) -> Self {
        self.wrapping_sub(o)
      }

      #[inline(always)]
      fn wadd(self, o: Self) -> Self {
        self.wrapping_add(o)
      }

      #[inline(always)]
      fn xor(self, o: Self) -> Self {
        self ^ o
      }

      #[inline(always)]
      fn rotl1(self) -> Self {
        self.rotate_left(1)
      }

      #[inline(always)]
      fn width(self) -> usize {
        (<$t>::BITS - self.leading_zeros()).div_ceil(8) as usize
      }

      #[inline(always)]
      fn put_le(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
      }

      #[inline(always)]
      fn get_le(b: &[u8]) -> Self {
        let mut a = [0u8; size_of::<$t>()];
        a.copy_from_slice(&b[..size_of::<$t>()]);
        Self::from_le_bytes(a)
      }
    }
  )+};
}

impl_uint!(u8, u16, u32, u64, u128);
