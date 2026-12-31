//! Bounded-memory streaming AEAD chunk coalescer with exact-capacity output blocks.

use core::mem;

use crc32c_simd::Crc32cHasher;
use zeroize::Zeroizing;

use crate::{
  aead::{
    AeadAlg, AeadKey, CHUNK_HDR_LEN, CHUNK_NONCE_LEN, CHUNK_TAG_LEN, ChunkAuth, ChunkHeader,
    DEFAULT_CHUNK_PLAIN_LEN, MAX_CHUNK_PLAIN_LEN,
  },
  error::Error,
};

/// Default coalesced stream output chunk size (`256 KiB`).
pub const DEFAULT_OUT_COALESCE_LEN: usize = 256 * 1024;

/// Maximum permitted coalesced stream output window (`16 MiB`).
pub const MAX_OUT_COALESCE_LEN: usize = 16 * 1024 * 1024;

/// Configuration for [`ChunkCoalescer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkCfg {
  /// AEAD algorithm used when sealing chunks.
  pub alg: AeadAlg,
  /// Plaintext chunk granularity in bytes (`1..=MAX_CHUNK_PLAIN_LEN`).
  pub chunk_plain_len: u32,
  /// Exact byte target for each non-final coalesced output block (`1..=MAX_OUT_COALESCE_LEN`).
  pub out_coalesce_len: usize,
}

impl Default for ChunkCfg {
  fn default() -> Self {
    Self {
      alg: AeadAlg::Aes256Gcm,
      chunk_plain_len: DEFAULT_CHUNK_PLAIN_LEN,
      out_coalesce_len: DEFAULT_OUT_COALESCE_LEN,
    }
  }
}

impl ChunkCfg {
  /// Validates configuration parameters against lower and upper bounds.
  pub const fn validate(&self) -> Result<(), Error> {
    if self.chunk_plain_len == 0
      || self.chunk_plain_len > MAX_CHUNK_PLAIN_LEN
      || self.out_coalesce_len == 0
      || self.out_coalesce_len > MAX_OUT_COALESCE_LEN
    {
      return Err(Error::InvalidChunkSize);
    }
    Ok(())
  }
}

/// Summary statistics returned by [`ChunkCoalescer::into_stats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoalescerStats {
  /// Castagnoli CRC32C across all emitted stored chunks.
  pub crc32c: u32,
  /// Total plaintext bytes accepted.
  pub plain_total: u64,
  /// Total sealed (or passthrough) stored bytes popped.
  pub stored_total: u64,
}

struct CipherCtx {
  key: AeadKey,
  base_aad: Vec<u8>,
  hdr_bytes: [u8; CHUNK_HDR_LEN],
  nonce_prefix: [u8; CHUNK_NONCE_LEN],
  final_chunk_idx: u64,
}

struct OutputWindow {
  out_coalesce_len: usize,
  out_buf: Vec<u8>,
  carry: Vec<u8>,
  carry_off: usize,
  stored_total: u64,
  crc: Crc32cHasher,
}

impl OutputWindow {
  fn new(out_coalesce_len: usize) -> Self {
    Self {
      out_coalesce_len,
      out_buf: Vec::with_capacity(out_coalesce_len),
      carry: Vec::new(),
      carry_off: 0,
      stored_total: 0,
      crc: Crc32cHasher::new(),
    }
  }

  fn has_carry(&self) -> bool {
    self.carry_off < self.carry.len()
  }

  fn fill_out_from_carry(&mut self) {
    if self.carry_off < self.carry.len() && self.out_buf.len() < self.out_coalesce_len {
      let avail = self.carry.len() - self.carry_off;
      let room = self.out_coalesce_len - self.out_buf.len();
      let take = avail.min(room);
      self
        .out_buf
        .extend_from_slice(&self.carry[self.carry_off..self.carry_off + take]);
      self.carry_off += take;
      if self.carry_off == self.carry.len() {
        self.carry.clear();
        self.carry_off = 0;
      }
    }
  }

  fn compact_carry(&mut self) {
    if self.carry_off > 0 {
      let rem = self.carry.len() - self.carry_off;
      self.carry.copy_within(self.carry_off.., 0);
      self.carry.truncate(rem);
      self.carry_off = 0;
    }
  }

  fn emit_sealed_bytes(
    &mut self,
    ctx: &CipherCtx,
    chunk_idx: &mut u64,
    plain_chunk: &[u8],
  ) -> Result<(), Error> {
    let sealed_len = plain_chunk
      .len()
      .checked_add(CHUNK_TAG_LEN)
      .ok_or(Error::ArithmeticOverflow)?;
    let room = self.out_coalesce_len - self.out_buf.len();
    let idx = *chunk_idx;
    let auth = ChunkAuth {
      hdr_bytes: &ctx.hdr_bytes,
      nonce_prefix: &ctx.nonce_prefix,
      base_aad: &ctx.base_aad,
      chunk_idx: idx,
      is_final: idx == ctx.final_chunk_idx,
    };

    if !self.has_carry() && sealed_len <= room {
      ctx
        .key
        .seal_container_chunk_into(&auth, plain_chunk, &mut self.out_buf)?;
    } else {
      self.compact_carry();
      ctx
        .key
        .seal_container_chunk_into(&auth, plain_chunk, &mut self.carry)?;
      self.fill_out_from_carry();
    }
    *chunk_idx = idx.checked_add(1).ok_or(Error::ArithmeticOverflow)?;
    Ok(())
  }
}

/// Synchronous chunked AEAD sealer and exact-capacity stream output coalescer.
///
/// Every non-final chunk yielded by [`ChunkCoalescer::pop_ready_chunk`] has both
/// `len() == cfg.out_coalesce_len` and `capacity() == cfg.out_coalesce_len`, avoiding
/// over-allocated staging buffers on downstream streaming queues.
pub struct ChunkCoalescer {
  cfg: ChunkCfg,
  expected_plain_len: u64,
  cipher: Option<CipherCtx>,
  plain_buf: Zeroizing<Vec<u8>>,
  sink: OutputWindow,
  pending_input: (Zeroizing<Vec<u8>>, usize),
  chunk_idx: u64,
  eof: bool,
  plain_total: u64,
}

impl ChunkCoalescer {
  /// Creates a new stream coalescer.
  ///
  /// When `key_and_aad` is `Some((key, base_aad))`, the 36-byte [`ChunkHeader`] is staged
  /// immediately and incoming plaintext is encrypted in `cfg.chunk_plain_len` chunks and
  /// checked against `expected_plain_len`.
  /// When `None`, plaintext passes through unencrypted in `cfg.out_coalesce_len` blocks.
  pub fn new(
    cfg: ChunkCfg,
    key_and_aad: Option<(&[u8; 32], &[u8])>,
    expected_plain_len: u64,
  ) -> Result<Self, Error> {
    cfg.validate()?;
    let mut sink = OutputWindow::new(cfg.out_coalesce_len);
    let (cipher, plain_buf) = match key_and_aad {
      Some((raw_key, base_aad)) => {
        let aead_key = AeadKey::new(cfg.alg, raw_key)?;
        let hdr = ChunkHeader::new(cfg.alg, cfg.chunk_plain_len, expected_plain_len)?;
        let hdr_bytes = hdr.encode();
        sink.carry.extend_from_slice(&hdr_bytes);
        (
          Some(CipherCtx {
            key: aead_key,
            base_aad: base_aad.to_vec(),
            hdr_bytes,
            nonce_prefix: hdr.nonce_prefix,
            final_chunk_idx: hdr.final_chunk_idx(),
          }),
          Zeroizing::new(Vec::with_capacity(cfg.chunk_plain_len as usize)),
        )
      }
      None => (None, Zeroizing::new(Vec::new())),
    };

    sink.fill_out_from_carry();
    Ok(Self {
      cfg,
      expected_plain_len,
      cipher,
      plain_buf,
      sink,
      pending_input: (Zeroizing::new(Vec::new()), 0),
      chunk_idx: 0,
      eof: false,
      plain_total: 0,
    })
  }

  /// Returns `true` once [`ChunkCoalescer::finish`] has been called.
  #[must_use]
  pub const fn is_eof(&self) -> bool {
    self.eof
  }

  /// Returns total plaintext bytes consumed into the sealer so far.
  #[must_use]
  pub const fn plain_total(&self) -> u64 {
    self.plain_total
  }

  /// Returns total plaintext bytes consumed plus any buffered unconsumed `pending_input`.
  #[must_use]
  pub fn queued_plain_total(&self) -> u64 {
    let rem = self
      .pending_input
      .0
      .len()
      .saturating_sub(self.pending_input.1) as u64;
    self.plain_total.saturating_add(rem)
  }

  /// Returns `true` when an owned chunk pushed via [`ChunkCoalescer::push_owned_chunk`]
  /// still has unconsumed trailing bytes.
  #[must_use]
  pub fn has_pending_input(&self) -> bool {
    self.pending_input.1 < self.pending_input.0.len()
  }

  /// Consumes a bounded prefix of `bytes` without exceeding the configured output window,
  /// returning how many input bytes were accepted.
  pub fn push_plain_step(&mut self, bytes: &[u8]) -> Result<usize, Error> {
    if self.eof {
      return if bytes.is_empty() {
        Ok(0)
      } else {
        Err(Error::AlreadyFinished)
      };
    }
    if bytes.is_empty() {
      return Ok(0);
    }
    if self.cipher.is_some() {
      let next_total = self
        .plain_total
        .checked_add(bytes.len() as u64)
        .ok_or(Error::PlainLenMismatch)?;
      if next_total > self.expected_plain_len {
        return Err(Error::PlainLenMismatch);
      }
    }

    self.sink.fill_out_from_carry();
    if self.sink.out_buf.len() >= self.cfg.out_coalesce_len || self.sink.has_carry() {
      return Ok(0);
    }

    let Some(ctx) = &self.cipher else {
      let room = self.cfg.out_coalesce_len - self.sink.out_buf.len();
      let take = bytes.len().min(room);
      self.sink.out_buf.extend_from_slice(&bytes[..take]);
      self.plain_total = self
        .plain_total
        .checked_add(take as u64)
        .ok_or(Error::ArithmeticOverflow)?;
      return Ok(take);
    };

    let c = self.cfg.chunk_plain_len as usize;
    let mut consumed = 0usize;
    while consumed < bytes.len()
      && self.sink.out_buf.len() < self.cfg.out_coalesce_len
      && !self.sink.has_carry()
    {
      let rem = &bytes[consumed..];
      if self.plain_buf.is_empty() && rem.len() >= c {
        self
          .sink
          .emit_sealed_bytes(ctx, &mut self.chunk_idx, &rem[..c])?;
        self.plain_total = self
          .plain_total
          .checked_add(c as u64)
          .ok_or(Error::ArithmeticOverflow)?;
        consumed += c;
      } else {
        let need = c - self.plain_buf.len();
        let take = rem.len().min(need);
        self.plain_buf.extend_from_slice(&rem[..take]);
        self.plain_total = self
          .plain_total
          .checked_add(take as u64)
          .ok_or(Error::ArithmeticOverflow)?;
        consumed += take;
        if self.plain_buf.len() == c {
          self
            .sink
            .emit_sealed_bytes(ctx, &mut self.chunk_idx, &self.plain_buf)?;
          self.plain_buf.clear();
        }
      }
    }
    Ok(consumed)
  }

  /// Accepts an owned upstream plaintext chunk, retaining any unconsumed tail internally
  /// until pumped through [`ChunkCoalescer::pump_pending`].
  pub fn push_owned_chunk(&mut self, chunk: Vec<u8>) -> Result<(), Error> {
    let chunk = Zeroizing::new(chunk);
    if self.eof {
      return Err(Error::AlreadyFinished);
    }
    if self.has_pending_input() {
      return Err(Error::PendingInputNotDrained);
    }
    if chunk.is_empty() {
      return Ok(());
    }
    if self.cipher.is_some() {
      let next_total = self
        .queued_plain_total()
        .checked_add(chunk.len() as u64)
        .ok_or(Error::PlainLenMismatch)?;
      if next_total > self.expected_plain_len {
        return Err(Error::PlainLenMismatch);
      }
    }
    let n = self.push_plain_step(&chunk)?;
    if n < chunk.len() {
      self.pending_input = (chunk, n);
    }
    Ok(())
  }

  /// Advances any internally buffered `pending_input` and carry state.
  ///
  /// Returns `Ok(true)` if an output block is ready to pop or pending input still remains,
  /// or `Ok(false)` when all pending input is drained and more upstream bytes are needed.
  pub fn pump_pending(&mut self) -> Result<bool, Error> {
    self.sink.fill_out_from_carry();
    if self.has_pending_input() {
      let (buf, mut off) = mem::take(&mut self.pending_input);
      let n = self.push_plain_step(&buf[off..])?;
      off += n;
      if off < buf.len() {
        self.pending_input = (buf, off);
      }
    }
    Ok(self.sink.out_buf.len() >= self.cfg.out_coalesce_len || self.has_pending_input())
  }

  /// Marks end of input and seals any remaining trailing plaintext (`< chunk_plain_len`)
  /// or the authenticated empty-payload final block when `expected_plain_len == 0`.
  pub fn finish(&mut self) -> Result<(), Error> {
    if self.has_pending_input() {
      return Err(Error::PendingInputNotDrained);
    }
    if self.eof {
      return Ok(());
    }
    if let Some(ctx) = &self.cipher {
      if self.plain_total != self.expected_plain_len {
        return Err(Error::PlainLenMismatch);
      }
      if !self.plain_buf.is_empty() || self.chunk_idx == 0 {
        self
          .sink
          .emit_sealed_bytes(ctx, &mut self.chunk_idx, &self.plain_buf)?;
        self.plain_buf.clear();
      }
    }
    self.eof = true;
    Ok(())
  }

  /// Pops the next ready output chunk of exact capacity `out_coalesce_len` (or final tail).
  pub fn pop_ready_chunk(&mut self) -> Option<Vec<u8>> {
    self.sink.fill_out_from_carry();
    let avail = self.sink.out_buf.len();
    if avail >= self.cfg.out_coalesce_len || (avail > 0 && self.eof) {
      let next = if !self.eof || self.sink.has_carry() {
        Vec::with_capacity(self.cfg.out_coalesce_len)
      } else {
        Vec::new()
      };
      let chunk = mem::replace(&mut self.sink.out_buf, next);
      self.sink.fill_out_from_carry();
      self.sink.crc.update(&chunk);
      self.sink.stored_total = self.sink.stored_total.saturating_add(chunk.len() as u64);
      Some(chunk)
    } else {
      None
    }
  }

  /// Consumes the coalescer and returns `(crc32c, plain_total, stored_total)`.
  #[must_use]
  pub fn into_stats(self) -> CoalescerStats {
    CoalescerStats {
      crc32c: self.sink.crc.finalize(),
      plain_total: self.plain_total,
      stored_total: self.sink.stored_total,
    }
  }
}
