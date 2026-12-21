//! GF(2^8) arithmetic (irreducible polynomial `0x11d`) and matrix inversion.

use crate::error::{EcErr, EcResult};

const POLY: usize = 0x11d;

struct GfTable {
  exp: [u8; 512],
  log: [u8; 256],
  mul: [[u8; 256]; 256],
}

fn build_table() -> GfTable {
  let mut exp = [0_u8; 512];
  let mut log = [0_u8; 256];
  let mut x = 1_usize;
  let mut i = 0_usize;
  while i < 255 {
    exp[i] = x as u8;
    exp[i + 255] = x as u8;
    log[x] = i as u8;
    x <<= 1;
    if x & 0x100 != 0 {
      x ^= POLY;
    }
    i += 1;
  }
  let mut mul = [[0_u8; 256]; 256];
  let mut a = 1_usize;
  while a < 256 {
    let mut b = 1_usize;
    let la = log[a] as usize;
    while b < 256 {
      let lb = log[b] as usize;
      mul[a][b] = exp[la + lb];
      b += 1;
    }
    a += 1;
  }
  GfTable { exp, log, mul }
}

thread_local! {
  static TABLE: GfTable = build_table();
}

/// Multiplies two elements in GF(2^8).
#[inline]
pub(crate) fn mul(a: u8, b: u8) -> u8 {
  TABLE.with(|t| t.mul[a as usize][b as usize])
}

/// Multiplicative inverse in GF(2^8) for nonzero `a`.
#[inline]
pub(crate) fn inv(a: u8) -> u8 {
  if a == 0 {
    return 0;
  }
  TABLE.with(|t| t.exp[255 - t.log[a as usize] as usize])
}

/// Accumulates `dst[i] ^= coeff * src[i]` using a 256-byte lookup row.
#[inline]
pub(crate) fn mul_add_slice(dst: &mut [u8], src: &[u8], coeff: u8) {
  if coeff == 0 {
    return;
  }
  if coeff == 1 {
    for (d, s) in dst.iter_mut().zip(src.iter()) {
      *d ^= *s;
    }
    return;
  }
  TABLE.with(|t| {
    let row = &t.mul[coeff as usize];
    for (d, s) in dst.iter_mut().zip(src.iter()) {
      *d ^= row[*s as usize];
    }
  });
}

/// Inverts an `n x n` row-major GF(2^8) matrix via Gauss-Jordan elimination.
pub(crate) fn invert_matrix(src: &[u8], n: usize) -> EcResult<Vec<u8>> {
  let mut a = src.to_vec();
  let mut inv_m = vec![0_u8; n * n];
  for (r, row) in inv_m.chunks_exact_mut(n).enumerate() {
    row[r] = 1;
  }

  for col in 0..n {
    let mut pivot = None;
    for r in col..n {
      if a[r * n + col] != 0 {
        pivot = Some(r);
        break;
      }
    }
    let pivot = pivot.ok_or(EcErr::InvalidProfile)?;
    if pivot != col {
      for c in 0..n {
        a.swap(col * n + c, pivot * n + c);
        inv_m.swap(col * n + c, pivot * n + c);
      }
    }
    let scale = inv(a[col * n + col]);
    if scale != 1 {
      for c in 0..n {
        a[col * n + c] = mul(a[col * n + c], scale);
        inv_m[col * n + c] = mul(inv_m[col * n + c], scale);
      }
    }
    for r in 0..n {
      if r == col {
        continue;
      }
      let factor = a[r * n + col];
      if factor == 0 {
        continue;
      }
      for c in 0..n {
        let av = a[col * n + c];
        let iv = inv_m[col * n + c];
        a[r * n + c] ^= mul(factor, av);
        inv_m[r * n + c] ^= mul(factor, iv);
      }
    }
  }
  Ok(inv_m)
}
