//! Streaming SipHash-2-4 primitive for deterministic cross-layer hashing.

/// Streaming SipHash-2-4 state with a fixed 128-bit key and 8-byte block buffer.
#[derive(Debug, Clone)]
pub struct SipHash24 {
  v0: u64,
  v1: u64,
  v2: u64,
  v3: u64,
  buf: [u8; 8],
  buf_len: usize,
  total_len: usize,
}

impl SipHash24 {
  /// Initializes SipHash-2-4 state with 64-bit key halves `(k0, k1)`.
  #[inline]
  #[must_use]
  pub const fn new(k0: u64, k1: u64) -> Self {
    Self {
      v0: k0 ^ 0x736f_6d65_7073_6575,
      v1: k1 ^ 0x646f_7261_6e64_6f6d,
      v2: k0 ^ 0x6c79_6765_6e65_7261,
      v3: k1 ^ 0x7465_6462_7974_6573,
      buf: [0; 8],
      buf_len: 0,
      total_len: 0,
    }
  }

  /// Feeds `data` into the SipHash-2-4 state.
  #[inline]
  pub fn write(&mut self, mut data: &[u8]) {
    self.total_len = self.total_len.wrapping_add(data.len());
    if self.buf_len > 0 {
      let take = (8 - self.buf_len).min(data.len());
      self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
      self.buf_len += take;
      data = &data[take..];
      if self.buf_len == 8 {
        let msg = u64::from_le_bytes(self.buf);
        self.compress(msg);
        self.buf_len = 0;
      }
    }
    let (chunks, rem) = data.as_chunks::<8>();
    for chunk in chunks {
      self.compress(u64::from_le_bytes(*chunk));
    }
    if !rem.is_empty() {
      self.buf[..rem.len()].copy_from_slice(rem);
      self.buf_len = rem.len();
    }
  }

  /// Finalizes and returns the 64-bit SipHash-2-4 digest.
  #[inline]
  #[must_use]
  pub fn finish(mut self) -> u64 {
    let mut tail = ((self.total_len & 0xff) as u64) << 56;
    for (idx, &byte) in self.buf[..self.buf_len].iter().enumerate() {
      tail |= u64::from(byte) << (idx * 8);
    }
    self.compress(tail);
    self.v2 ^= 0xff;
    self.sip_round();
    self.sip_round();
    self.sip_round();
    self.sip_round();
    self.v0 ^ self.v1 ^ self.v2 ^ self.v3
  }

  #[inline(always)]
  fn sip_round(&mut self) {
    self.v0 = self.v0.wrapping_add(self.v1);
    self.v1 = self.v1.rotate_left(13);
    self.v1 ^= self.v0;
    self.v0 = self.v0.rotate_left(32);
    self.v2 = self.v2.wrapping_add(self.v3);
    self.v3 = self.v3.rotate_left(16);
    self.v3 ^= self.v2;
    self.v0 = self.v0.wrapping_add(self.v3);
    self.v3 = self.v3.rotate_left(21);
    self.v3 ^= self.v0;
    self.v2 = self.v2.wrapping_add(self.v1);
    self.v1 = self.v1.rotate_left(17);
    self.v1 ^= self.v2;
    self.v2 = self.v2.rotate_left(32);
  }

  #[inline(always)]
  fn compress(&mut self, msg: u64) {
    self.v3 ^= msg;
    self.sip_round();
    self.sip_round();
    self.v0 ^= msg;
  }
}
