//! Compile-time GF(2^8) tables with primitive polynomial `0x11d` (`x^8 + x^4 + x^3 + x^2 + 1`).

const POLY: u16 = 0x11d;

/// Exp table duplicated to 512 entries so `(log[a] + log[b])` needs no modulo.
const EXP: [u8; 512] = {
  let mut table = [0_u8; 512];
  let mut val = 1_u16;
  let mut i = 0;
  while i < 255 {
    table[i] = val as u8;
    table[i + 255] = val as u8;
    val <<= 1;
    if (val & 0x100) != 0 {
      val ^= POLY;
    }
    i += 1;
  }
  table[510] = table[0];
  table[511] = table[1];
  table
};

/// Discrete logarithm table over GF(2^8); `LOG[0]` is unused.
const LOG: [u8; 256] = {
  let mut table = [0_u8; 256];
  let mut i = 0;
  while i < 255 {
    table[EXP[i] as usize] = i as u8;
    i += 1;
  }
  table
};

/// Multiplicative inverse table over GF(2^8); `INV[0] = 0`.
const INV: [u8; 256] = {
  let mut table = [0_u8; 256];
  let mut a = 1;
  while a < 256 {
    table[a] = EXP[255 - LOG[a] as usize];
    a += 1;
  }
  table
};

/// Split-nibble lookup tables for SIMD byte-parallel GF(2^8) multiplication.
///
/// For coefficient `c`:
/// - `NIBBLE_LO[c][k] = c * k` for low nibble `k in 0..16`
/// - `NIBBLE_HI[c][k] = c * (k << 4)` for high nibble `k in 0..16`
pub(crate) const NIBBLE_LO: [[u8; 16]; 256] = build_nibble(0);
pub(crate) const NIBBLE_HI: [[u8; 16]; 256] = build_nibble(4);

#[inline(always)]
pub(crate) const fn mul(a: u8, b: u8) -> u8 {
  if a == 0 || b == 0 {
    return 0;
  }
  EXP[LOG[a as usize] as usize + LOG[b as usize] as usize]
}

const fn build_nibble(shift: u32) -> [[u8; 16]; 256] {
  let mut out = [[0_u8; 16]; 256];
  let mut c = 0;
  while c < 256 {
    let mut k = 0;
    while k < 16 {
      out[c][k] = mul(c as u8, (k as u8) << shift);
      k += 1;
    }
    c += 1;
  }
  out
}

/// Returns the multiplicative inverse of a nonzero GF(2^8) element.
#[inline(always)]
pub(crate) const fn inv(a: u8) -> u8 {
  INV[a as usize]
}
