//! Field arithmetic modulo `2^255 - 19` for Ed25519 verification.

/// Radix of one limb.
const LIMB_BITS: u32 = 51;
/// Mask selecting one canonical limb.
const MASK: u64 = (1 << LIMB_BITS) - 1;
/// Prime modulus limbs.
const P: [u64; 5] = [MASK - 18, MASK, MASK, MASK, MASK];

/// Exponent `p - 2`, the multiplicative inverse exponent.
const POW_P_MINUS_2: [u8; 32] = {
  let mut exp = [0xff_u8; 32];
  exp[0] = 0xeb;
  exp[31] = 0x7f;
  exp
};

/// Exponent `2^252 - 3`, the square root helper exponent.
const POW_252_3: [u8; 32] = {
  let mut exp = [0xff_u8; 32];
  exp[0] = 0xfd;
  exp[31] = 0x0f;
  exp
};

/// Edwards curve `d` constant, little endian.
const D_BYTES: [u8; 32] = [
  0xa3, 0x78, 0x59, 0x13, 0xca, 0x4d, 0xeb, 0x75, 0xab, 0xd8, 0x41, 0x41, 0x4d, 0x0a, 0x70, 0x00,
  0x98, 0xe8, 0x79, 0x77, 0x79, 0x40, 0xc7, 0x8c, 0x73, 0xfe, 0x6f, 0x2b, 0xee, 0x6c, 0x03, 0x52,
];

/// Square root of minus one, little endian.
const SQRT_M1_BYTES: [u8; 32] = [
  0xb0, 0xa0, 0x0e, 0x4a, 0x27, 0x1b, 0xee, 0xc4, 0x78, 0xe4, 0x2f, 0xad, 0x06, 0x18, 0x43, 0x2f,
  0xa7, 0xd7, 0xfb, 0x3d, 0x99, 0x00, 0x4d, 0x2b, 0x0b, 0xdf, 0xc1, 0x4f, 0x80, 0x24, 0x83, 0x2b,
];

/// One element of the base field.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Fe([u64; 5]);

impl PartialEq for Fe {
  fn eq(&self, other: &Self) -> bool {
    self.to_bytes() == other.to_bytes()
  }
}

impl Eq for Fe {}

impl Fe {
  pub(crate) const fn zero() -> Self {
    Self([0; 5])
  }

  pub(crate) const fn one() -> Self {
    Self([1, 0, 0, 0, 0])
  }

  pub(crate) fn from_bytes(bytes: &[u8; 32]) -> Self {
    let load = |start: usize| -> u64 {
      let mut raw = [0_u8; 8];
      raw.copy_from_slice(&bytes[start..start + 8]);
      u64::from_le_bytes(raw)
    };
    Self([
      load(0) & MASK,
      (load(6) >> 3) & MASK,
      (load(12) >> 6) & MASK,
      (load(19) >> 1) & MASK,
      (load(24) >> 12) & MASK,
    ])
  }

  pub(crate) fn to_bytes(self) -> [u8; 32] {
    let mut limb = normalize(self.0);
    if ge(&limb, &P) {
      limb = sub_limb(&limb, &P);
    }
    let t0 = limb[0] | (limb[1] << LIMB_BITS);
    let t1 = (limb[1] >> 13) | (limb[2] << 38);
    let t2 = (limb[2] >> 26) | (limb[3] << 25);
    let t3 = (limb[3] >> 39) | (limb[4] << 12);
    let mut out = [0_u8; 32];
    out[..8].copy_from_slice(&t0.to_le_bytes());
    out[8..16].copy_from_slice(&t1.to_le_bytes());
    out[16..24].copy_from_slice(&t2.to_le_bytes());
    out[24..].copy_from_slice(&t3.to_le_bytes());
    out
  }

  pub(crate) fn add(&self, other: &Self) -> Self {
    let mut limb = [0_u64; 5];
    for (dst, (left, right)) in limb.iter_mut().zip(self.0.iter().zip(other.0.iter())) {
      *dst = left + right;
    }
    Self(normalize(limb))
  }

  pub(crate) fn sub(&self, other: &Self) -> Self {
    let mut limb = [0_u64; 5];
    for (idx, ((dst, left), right)) in limb
      .iter_mut()
      .zip(self.0.iter())
      .zip(other.0.iter())
      .enumerate()
    {
      *dst = left + 2 * P[idx] - right;
    }
    Self(normalize(limb))
  }

  pub(crate) fn neg(&self) -> Self {
    Self::zero().sub(self)
  }

  pub(crate) fn mul(&self, other: &Self) -> Self {
    let [a0, a1, a2, a3, a4] = self.0.map(u128::from);
    let [b0, b1, b2, b3, b4] = other.0.map(u128::from);
    let nineteen = 19_u128;
    let c0 = a0 * b0 + nineteen * (a1 * b4 + a2 * b3 + a3 * b2 + a4 * b1);
    let c1 = a0 * b1 + a1 * b0 + nineteen * (a2 * b4 + a3 * b3 + a4 * b2);
    let c2 = a0 * b2 + a1 * b1 + a2 * b0 + nineteen * (a3 * b4 + a4 * b3);
    let c3 = a0 * b3 + a1 * b2 + a2 * b1 + a3 * b0 + nineteen * (a4 * b4);
    let c4 = a0 * b4 + a1 * b3 + a2 * b2 + a3 * b1 + a4 * b0;

    let mut limb = [0_u64; 5];
    let mut carry = 0_u128;
    for (slot, value) in limb.iter_mut().zip([c0, c1, c2, c3, c4]) {
      let total = value + carry;
      *slot = (total as u64) & MASK;
      carry = total >> LIMB_BITS;
    }
    limb[0] += (carry as u64) * 19;
    Self(normalize(limb))
  }

  pub(crate) fn square(&self) -> Self {
    self.mul(self)
  }

  pub(crate) fn pow(&self, exp: &[u8; 32]) -> Self {
    let mut acc = Self::one();
    for &byte in exp.iter().rev() {
      for bit in (0..8).rev() {
        acc = acc.square();
        if (byte >> bit) & 1 == 1 {
          acc = acc.mul(self);
        }
      }
    }
    acc
  }

  pub(crate) fn invert(&self) -> Self {
    self.pow(&POW_P_MINUS_2)
  }

  pub(crate) fn sqrt_pow(&self) -> Self {
    self.pow(&POW_252_3)
  }

  pub(crate) fn is_negative(&self) -> bool {
    self.to_bytes()[0] & 1 == 1
  }

  pub(crate) fn is_zero(&self) -> bool {
    self.to_bytes() == [0_u8; 32]
  }

  pub(crate) fn d() -> Self {
    Self::from_bytes(&D_BYTES)
  }

  pub(crate) fn sqrt_m1() -> Self {
    Self::from_bytes(&SQRT_M1_BYTES)
  }
}

/// Propagates one carry chain and reports whether any limb overflowed.
fn carry_once(limb: &mut [u64; 5]) -> bool {
  let h0 = limb[0] >> LIMB_BITS;
  limb[0] &= MASK;
  limb[1] += h0;
  let h1 = limb[1] >> LIMB_BITS;
  limb[1] &= MASK;
  limb[2] += h1;
  let h2 = limb[2] >> LIMB_BITS;
  limb[2] &= MASK;
  limb[3] += h2;
  let h3 = limb[3] >> LIMB_BITS;
  limb[3] &= MASK;
  limb[4] += h3;
  let h4 = limb[4] >> LIMB_BITS;
  limb[4] &= MASK;
  limb[0] += h4 * 19;
  (h0 | h1 | h2 | h3 | h4) != 0
}

/// Reduces every limb below `2^51`.
fn normalize(mut limb: [u64; 5]) -> [u64; 5] {
  let mut pass = 0;
  while pass < 8 && carry_once(&mut limb) {
    pass += 1;
  }
  limb
}

fn ge(left: &[u64; 5], right: &[u64; 5]) -> bool {
  for (left_limb, right_limb) in left.iter().rev().zip(right.iter().rev()) {
    if left_limb != right_limb {
      return left_limb > right_limb;
    }
  }
  true
}

fn sub_limb(left: &[u64; 5], right: &[u64; 5]) -> [u64; 5] {
  let mut out = [0_u64; 5];
  let mut borrow = 0_u64;
  for ((left_limb, right_limb), dst) in left.iter().zip(right.iter()).zip(out.iter_mut()) {
    let (first, underflow_a) = left_limb.overflowing_sub(*right_limb);
    let (second, underflow_b) = first.overflowing_sub(borrow);
    *dst = second;
    borrow = u64::from(underflow_a || underflow_b);
  }
  out
}
