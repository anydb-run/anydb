//! Constant-time pure-Rust AES-256 block cipher and RFC 5649 AES-KWP key wrapping.

use zeroize::{Zeroize, Zeroizing};

use crate::{envelope::Dek, error::Error};

/// RFC 5649 AES-KWP Alternative Initial Value (AIV) high 32-bit magic (`0xA65959A6`).
const KWP_AIV_PREFIX: [u8; 4] = [0xA6, 0x59, 0x59, 0xA6];

/// AES-256 round constants `Rcon[1..=7]`.
const RCON: [u8; 7] = [0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40];

/// Fixed-size wrapped output length in bytes for a 256-bit DEK (`8 B AIV + 32 B DEK`).
pub const KWP_WRAPPED_DEK_LEN: usize = 40;

#[inline]
const fn xtime(x: u8) -> u8 {
  let hi = (x >> 7) & 1;
  (x << 1) ^ (hi.wrapping_neg() & 0x1B)
}

#[inline]
const fn gf_mul(mut a: u8, mut b: u8) -> u8 {
  let mut p = 0_u8;
  let mut i = 0;
  while i < 8 {
    let mask = (b & 1).wrapping_neg();
    p ^= a & mask;
    a = xtime(a);
    b >>= 1;
    i += 1;
  }
  p
}

#[inline]
const fn gf_sq(a: u8) -> u8 {
  gf_mul(a, a)
}

/// Constant-time multiplicative inverse in `GF(2^8)` (`x^254`, with `0 -> 0`).
#[inline]
const fn gf_inv(x: u8) -> u8 {
  let x2 = gf_sq(x);
  let x3 = gf_mul(x2, x);
  let x6 = gf_sq(x3);
  let x7 = gf_mul(x6, x);
  let x14 = gf_sq(x7);
  let x15 = gf_mul(x14, x);
  let x30 = gf_sq(x15);
  let x60 = gf_sq(x30);
  let x62 = gf_mul(x60, x2);
  let x63 = gf_mul(x62, x);
  let x126 = gf_sq(x63);
  let x127 = gf_mul(x126, x);
  gf_sq(x127)
}

#[inline]
const fn sbox(x: u8) -> u8 {
  let inv = gf_inv(x);
  inv ^ inv.rotate_left(1) ^ inv.rotate_left(2) ^ inv.rotate_left(3) ^ inv.rotate_left(4) ^ 0x63
}

#[inline]
const fn inv_sbox(y: u8) -> u8 {
  let x = y.rotate_left(1) ^ y.rotate_left(3) ^ y.rotate_left(6) ^ 0x05;
  gf_inv(x)
}

#[inline]
const fn sub_word(w: u32) -> u32 {
  let b = w.to_be_bytes();
  u32::from_be_bytes([sbox(b[0]), sbox(b[1]), sbox(b[2]), sbox(b[3])])
}

struct Aes256 {
  rk: [[u8; 16]; 15],
}

impl Drop for Aes256 {
  fn drop(&mut self) {
    self.rk.zeroize();
  }
}

impl Aes256 {
  fn new(key: &[u8; 32]) -> Self {
    let mut w = [0_u32; 60];
    for (i, chunk) in key.as_chunks::<4>().0.iter().enumerate() {
      w[i] = u32::from_be_bytes(*chunk);
    }
    for i in 8..60 {
      let mut temp = w[i - 1];
      if i % 8 == 0 {
        temp = sub_word(temp.rotate_left(8)) ^ (u32::from(RCON[(i / 8) - 1]) << 24);
      } else if i % 8 == 4 {
        temp = sub_word(temp);
      }
      w[i] = w[i - 8] ^ temp;
    }
    let mut rk = [[0_u8; 16]; 15];
    for (round, block) in rk.iter_mut().enumerate() {
      for j in 0..4 {
        let bytes = w[round * 4 + j].to_be_bytes();
        block[j * 4..j * 4 + 4].copy_from_slice(&bytes);
      }
    }
    w.zeroize();
    Self { rk }
  }

  fn encrypt_block(&self, block: &mut [u8; 16]) {
    add_round_key(block, &self.rk[0]);
    for rk in &self.rk[1..14] {
      sub_bytes(block);
      shift_rows(block);
      mix_columns(block);
      add_round_key(block, rk);
    }
    sub_bytes(block);
    shift_rows(block);
    add_round_key(block, &self.rk[14]);
  }

  fn decrypt_block(&self, block: &mut [u8; 16]) {
    add_round_key(block, &self.rk[14]);
    for round in (1..14).rev() {
      inv_shift_rows(block);
      inv_sub_bytes(block);
      add_round_key(block, &self.rk[round]);
      inv_mix_columns(block);
    }
    inv_shift_rows(block);
    inv_sub_bytes(block);
    add_round_key(block, &self.rk[0]);
  }
}

#[inline]
fn add_round_key(state: &mut [u8; 16], rk: &[u8; 16]) {
  for (s, &k) in state.iter_mut().zip(rk.iter()) {
    *s ^= k;
  }
}

#[inline]
fn sub_bytes(state: &mut [u8; 16]) {
  for b in state.iter_mut() {
    *b = sbox(*b);
  }
}

#[inline]
fn inv_sub_bytes(state: &mut [u8; 16]) {
  for b in state.iter_mut() {
    *b = inv_sbox(*b);
  }
}

#[inline]
fn shift_rows(s: &mut [u8; 16]) {
  // Row 1: shift left 1
  let t1 = s[1];
  s[1] = s[5];
  s[5] = s[9];
  s[9] = s[13];
  s[13] = t1;
  // Row 2: shift left 2
  s.swap(2, 10);
  s.swap(6, 14);
  // Row 3: shift left 3 (right 1)
  let t3 = s[15];
  s[15] = s[11];
  s[11] = s[7];
  s[7] = s[3];
  s[3] = t3;
}

#[inline]
fn inv_shift_rows(s: &mut [u8; 16]) {
  // Row 1: shift right 1
  let t1 = s[13];
  s[13] = s[9];
  s[9] = s[5];
  s[5] = s[1];
  s[1] = t1;
  // Row 2: shift right 2
  s.swap(2, 10);
  s.swap(6, 14);
  // Row 3: shift right 3 (left 1)
  let t3 = s[3];
  s[3] = s[7];
  s[7] = s[11];
  s[11] = s[15];
  s[15] = t3;
}

#[inline]
fn mix_columns(s: &mut [u8; 16]) {
  for col in s.as_chunks_mut::<4>().0 {
    let a0 = col[0];
    let a1 = col[1];
    let a2 = col[2];
    let a3 = col[3];
    let t = a0 ^ a1 ^ a2 ^ a3;
    col[0] ^= t ^ xtime(a0 ^ a1);
    col[1] ^= t ^ xtime(a1 ^ a2);
    col[2] ^= t ^ xtime(a2 ^ a3);
    col[3] ^= t ^ xtime(a3 ^ a0);
  }
}

#[inline]
fn inv_mix_columns(s: &mut [u8; 16]) {
  for col in s.as_chunks_mut::<4>().0 {
    let a0 = col[0];
    let a1 = col[1];
    let a2 = col[2];
    let a3 = col[3];
    let u = xtime(xtime(a0 ^ a2));
    let v = xtime(xtime(a1 ^ a3));
    col[0] ^= u;
    col[1] ^= v;
    col[2] ^= u;
    col[3] ^= v;
  }
  mix_columns(s);
}

/// Wraps a 32-byte DEK using RFC 5649 AES-256-KWP into an exact 40-byte wrapped ciphertext.
pub fn aes_kwp_wrap_32(kek: &[u8; 32], dek: &[u8; 32]) -> [u8; KWP_WRAPPED_DEK_LEN] {
  let cipher = Aes256::new(kek);
  let mut buf = [0_u8; KWP_WRAPPED_DEK_LEN];
  buf[0..4].copy_from_slice(&KWP_AIV_PREFIX);
  buf[4..8].copy_from_slice(&32_u32.to_be_bytes());
  buf[8..40].copy_from_slice(dek);
  rfc3394_wrap_in_place(&cipher, &mut buf);
  buf
}

/// Unwraps a 40-byte RFC 5649 AES-256-KWP ciphertext into a zeroized 256-bit [`Dek`].
pub fn aes_kwp_unwrap_32(
  kek: &[u8; 32],
  wrapped: &[u8; KWP_WRAPPED_DEK_LEN],
) -> Result<Dek, Error> {
  let cipher = Aes256::new(kek);
  let mut buf = Zeroizing::new(*wrapped);
  rfc3394_unwrap_in_place(&cipher, &mut buf[..]);

  let mut want_aiv = [0_u8; 8];
  want_aiv[0..4].copy_from_slice(&KWP_AIV_PREFIX);
  want_aiv[4..8].copy_from_slice(&32_u32.to_be_bytes());
  let mut diff = 0_u8;
  for (&a, &b) in buf[0..8].iter().zip(want_aiv.iter()) {
    diff |= a ^ b;
  }
  if diff != 0 {
    return Err(Error::AuthFailed);
  }
  let mut dek = [0_u8; 32];
  dek.copy_from_slice(&buf[8..40]);
  Ok(Dek::from_bytes(dek))
}

/// Wraps an arbitrary non-empty plaintext (`1..=u32::MAX`) using RFC 5649 AES-256-KWP.
pub fn aes_kwp_wrap(kek: &[u8; 32], plain: &[u8]) -> Result<Vec<u8>, Error> {
  if plain.is_empty() {
    return Err(Error::InvalidEnvelope);
  }
  let mli = u32::try_from(plain.len()).map_err(|_| Error::ArithmeticOverflow)?;
  let pad_len = (8 - (plain.len() % 8)) % 8;
  let padded_len = plain
    .len()
    .checked_add(pad_len)
    .ok_or(Error::ArithmeticOverflow)?;
  let total_len = 8_usize
    .checked_add(padded_len)
    .ok_or(Error::ArithmeticOverflow)?;

  let cipher = Aes256::new(kek);
  let mut out = vec![0_u8; total_len];
  out[0..4].copy_from_slice(&KWP_AIV_PREFIX);
  out[4..8].copy_from_slice(&mli.to_be_bytes());
  out[8..8 + plain.len()].copy_from_slice(plain);

  let n = padded_len / 8;
  if n == 1 {
    let mut blk: [u8; 16] = out[..16].try_into().map_err(|_| Error::CryptoFailed)?;
    cipher.encrypt_block(&mut blk);
    out[..16].copy_from_slice(&blk);
    blk.zeroize();
  } else {
    rfc3394_wrap_in_place(&cipher, &mut out);
  }
  Ok(out)
}

/// Unwraps an RFC 5649 AES-256-KWP ciphertext into a zeroized plaintext buffer.
pub fn aes_kwp_unwrap(kek: &[u8; 32], wrapped: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
  if wrapped.len() < 16 || wrapped.len() % 8 != 0 {
    return Err(Error::InvalidEnvelope);
  }
  let n = (wrapped.len() / 8) - 1;
  let cipher = Aes256::new(kek);
  let mut work = Zeroizing::new(wrapped.to_vec());

  if n == 1 {
    let mut blk: [u8; 16] = work[..16].try_into().map_err(|_| Error::CryptoFailed)?;
    cipher.decrypt_block(&mut blk);
    work[..16].copy_from_slice(&blk);
    blk.zeroize();
  } else {
    rfc3394_unwrap_in_place(&cipher, &mut work);
  }

  let mut diff = 0_u8;
  for (&a, &b) in work[0..4].iter().zip(KWP_AIV_PREFIX.iter()) {
    diff |= a ^ b;
  }
  let mli = u32::from_be_bytes([work[4], work[5], work[6], work[7]]) as usize;
  let max_plain = n * 8;
  let min_plain = max_plain - 7;
  if diff != 0 || mli < min_plain || mli > max_plain {
    return Err(Error::AuthFailed);
  }

  let mut pad_diff = 0_u8;
  for &b in &work[8 + mli..8 + max_plain] {
    pad_diff |= b;
  }
  if pad_diff != 0 {
    return Err(Error::AuthFailed);
  }

  let mut plain = Zeroizing::new(Vec::with_capacity(mli));
  plain.extend_from_slice(&work[8..8 + mli]);
  Ok(plain)
}

fn rfc3394_wrap_in_place(cipher: &Aes256, buf: &mut [u8]) {
  let n = (buf.len() / 8) - 1;
  let mut a = [0_u8; 8];
  a.copy_from_slice(&buf[0..8]);
  let mut b = [0_u8; 16];
  for j in 0..6_u64 {
    for i in 1..=n {
      let off = i * 8;
      b[0..8].copy_from_slice(&a);
      b[8..16].copy_from_slice(&buf[off..off + 8]);
      cipher.encrypt_block(&mut b);
      let t = (n as u64) * j + (i as u64);
      let t_bytes = t.to_be_bytes();
      for k in 0..8 {
        a[k] = b[k] ^ t_bytes[k];
      }
      buf[off..off + 8].copy_from_slice(&b[8..16]);
    }
  }
  buf[0..8].copy_from_slice(&a);
  a.zeroize();
  b.zeroize();
}

fn rfc3394_unwrap_in_place(cipher: &Aes256, buf: &mut [u8]) {
  let n = (buf.len() / 8) - 1;
  let mut a = [0_u8; 8];
  a.copy_from_slice(&buf[0..8]);
  let mut b = [0_u8; 16];
  for j in (0..6_u64).rev() {
    for i in (1..=n).rev() {
      let t = (n as u64) * j + (i as u64);
      let t_bytes = t.to_be_bytes();
      for k in 0..8 {
        b[k] = a[k] ^ t_bytes[k];
      }
      let off = i * 8;
      b[8..16].copy_from_slice(&buf[off..off + 8]);
      cipher.decrypt_block(&mut b);
      a.copy_from_slice(&b[0..8]);
      buf[off..off + 8].copy_from_slice(&b[8..16]);
    }
  }
  buf[0..8].copy_from_slice(&a);
  a.zeroize();
  b.zeroize();
}
