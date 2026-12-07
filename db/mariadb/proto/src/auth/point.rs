//! Edwards curve points and RFC 8032 Ed25519 signature verification.

use super::{field::Fe, sha512::Sha512};

/// Canonical encoding of the Ed25519 base point.
const BASE_BYTES: [u8; 32] = [
  0x58, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
  0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
];

/// Group order `L`, little endian.
const L_BYTES: [u8; 32] = [
  0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14,
  0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10,
];

/// Point in extended twisted Edwards coordinates.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Point {
  x: Fe,
  y: Fe,
  z: Fe,
  t: Fe,
}

impl Point {
  const fn identity() -> Self {
    Self {
      x: Fe::zero(),
      y: Fe::one(),
      z: Fe::one(),
      t: Fe::zero(),
    }
  }

  /// Decompresses one 32-byte point encoding.
  fn decompress(bytes: &[u8; 32]) -> Option<Self> {
    let sign = bytes[31] >> 7;
    let mut y_bytes = *bytes;
    y_bytes[31] &= 0x7f;
    let y = Fe::from_bytes(&y_bytes);
    if y.to_bytes() != y_bytes {
      return None;
    }
    let y2 = y.square();
    let u = y2.sub(&Fe::one());
    let v = y2.mul(&Fe::d()).add(&Fe::one());
    let v3 = v.square().mul(&v);
    let v7 = v3.square().mul(&v);
    let mut x = u.mul(&v3).mul(&u.mul(&v7).sqrt_pow());
    if v.mul(&x.square()) != u {
      x = x.mul(&Fe::sqrt_m1());
      if v.mul(&x.square()) != u {
        return None;
      }
    }
    if x.is_negative() != (sign == 1) {
      x = x.neg();
    }
    if x.is_zero() && sign == 1 {
      return None;
    }
    Some(Self {
      x,
      y,
      z: Fe::one(),
      t: x.mul(&y),
    })
  }

  /// Adds two points using the `a = -1` extended coordinate formula.
  fn add(&self, other: &Self, d2: &Fe) -> Self {
    let a = self.y.sub(&self.x).mul(&other.y.sub(&other.x));
    let b = self.y.add(&self.x).mul(&other.y.add(&other.x));
    let c = self.t.mul(d2).mul(&other.t);
    let zz = self.z.mul(&other.z);
    let dd = zz.add(&zz);
    let e = b.sub(&a);
    let f = dd.sub(&c);
    let g = dd.add(&c);
    let h = b.add(&a);
    Self {
      x: e.mul(&f),
      y: g.mul(&h),
      t: e.mul(&h),
      z: f.mul(&g),
    }
  }

  fn double(&self, d2: &Fe) -> Self {
    self.add(self, d2)
  }

  /// Compresses the point into its canonical 32-byte encoding.
  fn compress(&self) -> [u8; 32] {
    let z_inv = self.z.invert();
    let x = self.x.mul(&z_inv);
    let y = self.y.mul(&z_inv);
    let mut out = y.to_bytes();
    if x.is_negative() {
      out[31] |= 0x80;
    }
    out
  }
}

fn scalar_mul(point: &Point, scalar: &[u8], d2: &Fe) -> Point {
  let mut acc = Point::identity();
  for &byte in scalar.iter().rev() {
    for bit in (0..8).rev() {
      acc = acc.double(d2);
      if (byte >> bit) & 1 == 1 {
        acc = acc.add(point, d2);
      }
    }
  }
  acc
}

fn scalar_below_l(bytes: &[u8; 32]) -> bool {
  for (value, limit) in bytes.iter().rev().zip(L_BYTES.iter().rev()) {
    if value != limit {
      return value < limit;
    }
  }
  false
}

fn ct_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
  left
    .iter()
    .zip(right.iter())
    .fold(0_u8, |acc, (a, b)| acc | (a ^ b))
    == 0
}

/// Verifies one Ed25519 signature over `message`.
pub(crate) fn verify(public: &[u8; 32], message: &[u8], signature: &[u8; 64]) -> bool {
  let mut r_bytes = [0_u8; 32];
  r_bytes.copy_from_slice(&signature[..32]);
  let mut s_bytes = [0_u8; 32];
  s_bytes.copy_from_slice(&signature[32..]);
  if !scalar_below_l(&s_bytes) {
    return false;
  }
  let Some(public_point) = Point::decompress(public) else {
    return false;
  };
  if Point::decompress(&r_bytes).is_none() {
    return false;
  }
  let mut hasher = Sha512::new();
  hasher.update(&r_bytes);
  hasher.update(public);
  hasher.update(message);
  let challenge = hasher.finalize();

  let Some(base) = Point::decompress(&BASE_BYTES) else {
    return false;
  };
  let d2 = Fe::d().add(&Fe::d());
  let left = scalar_mul(&base, &s_bytes, &d2);
  let neg_public = Point {
    x: public_point.x.neg(),
    y: public_point.y,
    z: public_point.z,
    t: public_point.t.neg(),
  };
  let right = scalar_mul(&neg_public, &challenge, &d2);
  let check = left.add(&right, &d2);
  let encoded = check.compress();
  ct_eq(&encoded, &r_bytes)
}
