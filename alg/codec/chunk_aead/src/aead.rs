//! Chunked AEAD primitives, container headers, and random-access range slicing.

use core::fmt;

use ring::{
  aead::{AES_256_GCM, Aad, Algorithm, CHACHA20_POLY1305, LessSafeKey, Nonce, Tag, UnboundKey},
  rand::{SecureRandom, SystemRandom},
};
use zeroize::{Zeroize, Zeroizing};

use crate::error::Error;

/// Magic bytes identifying a `chunk_aead` v1 chunked stream header.
pub const CHUNK_MAGIC: &[u8; 8] = b"CHKAEAD1";

/// Fixed byte length of an encoded [`ChunkHeader`] (`magic(8) | alg(1) | rsv(3) | chunk(4) | len(8) | nonce_prefix(12)`).
pub const CHUNK_HDR_LEN: usize = 36;

/// AEAD nonce length in bytes (`96`-bit nonce for AES-256-GCM and ChaCha20-Poly1305).
pub const CHUNK_NONCE_LEN: usize = 12;

/// AEAD authentication tag length in bytes (`128`-bit tag).
pub const CHUNK_TAG_LEN: usize = 16;

/// Standalone single-chunk AEAD overhead in bytes (`nonce(12) + tag(16)`).
pub const CHUNK_OVERHEAD: usize = CHUNK_NONCE_LEN + CHUNK_TAG_LEN;

/// Default plaintext chunk granularity (`64 KiB`).
pub const DEFAULT_CHUNK_PLAIN_LEN: u32 = 64 * 1024;

/// Maximum permitted plaintext chunk granularity (`16 MiB`).
pub const MAX_CHUNK_PLAIN_LEN: u32 = 16 * 1024 * 1024;

/// Stack threshold for zero-allocation AAD suffix assembly.
const STACK_AAD_LIMIT: usize = 256;

/// Supported authenticated encryption algorithms with 256-bit keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum AeadAlg {
  /// AES-256-GCM (hardware AES-NI / ARMv8 Crypto accelerated).
  #[default]
  Aes256Gcm = 1,
  /// ChaCha20-Poly1305 (SIMD accelerated).
  ChaCha20Poly1305 = 2,
}

impl AeadAlg {
  /// Decodes an algorithm from its wire byte tag.
  pub const fn from_tag(tag: u8) -> Result<Self, Error> {
    match tag {
      1 => Ok(Self::Aes256Gcm),
      2 => Ok(Self::ChaCha20Poly1305),
      _ => Err(Error::UnknownAlgorithm(tag)),
    }
  }

  /// Returns the wire byte tag for this algorithm.
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Returns the standalone single-chunk wire overhead (`nonce(12) + tag(16)`).
  #[must_use]
  pub const fn overhead(self) -> usize {
    CHUNK_OVERHEAD
  }

  #[inline]
  const fn ring_alg(self) -> &'static Algorithm {
    match self {
      Self::Aes256Gcm => &AES_256_GCM,
      Self::ChaCha20Poly1305 => &CHACHA20_POLY1305,
    }
  }
}

/// Pre-expanded 256-bit AEAD key avoiding repeated key-schedule expansion across chunks.
#[derive(Clone)]
pub struct AeadKey {
  alg: AeadAlg,
  inner: LessSafeKey,
}

impl fmt::Debug for AeadKey {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AeadKey")
      .field("alg", &self.alg)
      .finish_non_exhaustive()
  }
}

/// Authentication metadata for sealing or opening one container chunk.
pub(crate) struct ChunkAuth<'a> {
  pub(crate) hdr_bytes: &'a [u8; CHUNK_HDR_LEN],
  pub(crate) nonce_prefix: &'a [u8; CHUNK_NONCE_LEN],
  pub(crate) base_aad: &'a [u8],
  pub(crate) chunk_idx: u64,
  pub(crate) is_final: bool,
}

impl AeadKey {
  /// Expands a 256-bit raw key for the specified AEAD algorithm.
  pub fn new(alg: AeadAlg, key: &[u8; 32]) -> Result<Self, Error> {
    let unbound = UnboundKey::new(alg.ring_alg(), key).map_err(|_| Error::CryptoFailed)?;
    Ok(Self {
      alg,
      inner: LessSafeKey::new(unbound),
    })
  }

  /// Returns the algorithm bound to this expanded key.
  #[must_use]
  pub const fn alg(&self) -> AeadAlg {
    self.alg
  }

  /// Seals `plain` for `chunk_idx` directly into `out`, appending `nonce(12) || ct || tag(16)`.
  ///
  /// Standalone single-chunk callers must ensure `(key, nonce)` is never reused across messages
  /// beyond the 96-bit random nonce collision bound (`2^32` calls per key). Prefer
  /// [`seal_chunked_into`] or [`crate::ChunkCoalescer`] for container-scoped nonce derivation.
  pub fn seal_chunk_into(
    &self,
    base_aad: &[u8],
    chunk_idx: u64,
    plain: &[u8],
    out: &mut Vec<u8>,
  ) -> Result<(), Error> {
    let mut nonce_bytes = [0u8; CHUNK_NONCE_LEN];
    fill_random(&mut nonce_bytes)?;
    out.reserve(CHUNK_NONCE_LEN);
    let mark = out.len();
    out.extend_from_slice(&nonce_bytes);
    let idx_bytes = chunk_idx.to_be_bytes();
    let res = with_aad_suffix(base_aad, &idx_bytes, |aad| {
      self.seal_ct_tag_into(nonce_bytes, aad, plain, out)
    });
    if res.is_err() {
      out[mark..].zeroize();
      out.truncate(mark);
    }
    res
  }

  /// Opens a standalone sealed chunk (`nonce(12) || ct || tag(16)`) for `chunk_idx` into `out`.
  ///
  /// Zeroizes and truncates any unauthenticated bytes written to `out` if verification fails.
  pub fn open_chunk_into(
    &self,
    base_aad: &[u8],
    chunk_idx: u64,
    sealed: &[u8],
    out: &mut Vec<u8>,
  ) -> Result<(), Error> {
    let (nonce_arr, ct_and_tag) = split_nonce_ct_tag(sealed)?;
    let idx_bytes = chunk_idx.to_be_bytes();
    with_aad_suffix(base_aad, &idx_bytes, |aad| {
      self.open_ct_tag_into(nonce_arr, aad, ct_and_tag, out)
    })
  }

  /// Seals one container chunk (`ct || tag(16)`) with deterministic nonce and header-bound AAD.
  pub(crate) fn seal_container_chunk_into(
    &self,
    auth: &ChunkAuth<'_>,
    plain: &[u8],
    out: &mut Vec<u8>,
  ) -> Result<(), Error> {
    let nonce_bytes = derive_chunk_nonce(auth.nonce_prefix, auth.chunk_idx);
    let suffix = container_aad_suffix(auth.hdr_bytes, auth.chunk_idx, auth.is_final);
    with_aad_suffix(auth.base_aad, &suffix, |aad| {
      self.seal_ct_tag_into(nonce_bytes, aad, plain, out)
    })
  }

  /// Opens one container chunk (`ct || tag(16)`) with deterministic nonce and header-bound AAD.
  pub(crate) fn open_container_chunk_into(
    &self,
    auth: &ChunkAuth<'_>,
    sealed_ct_tag: &[u8],
    out: &mut Vec<u8>,
  ) -> Result<(), Error> {
    let nonce_bytes = derive_chunk_nonce(auth.nonce_prefix, auth.chunk_idx);
    let suffix = container_aad_suffix(auth.hdr_bytes, auth.chunk_idx, auth.is_final);
    with_aad_suffix(auth.base_aad, &suffix, |aad| {
      self.open_ct_tag_into(nonce_bytes, aad, sealed_ct_tag, out)
    })
  }

  #[inline]
  pub(crate) fn seal_ct_tag_into(
    &self,
    nonce_bytes: [u8; CHUNK_NONCE_LEN],
    aad: &[u8],
    plain: &[u8],
    out: &mut Vec<u8>,
  ) -> Result<(), Error> {
    let need = CHUNK_TAG_LEN
      .checked_add(plain.len())
      .ok_or(Error::ArithmeticOverflow)?;
    out.reserve(need);
    let ct_start = out.len();
    out.extend_from_slice(plain);
    let nonce = Nonce::assume_unique_for_key(nonce_bytes);
    let tag = self
      .inner
      .seal_in_place_separate_tag(nonce, Aad::from(aad), &mut out[ct_start..])
      .map_err(|_| {
        out[ct_start..].zeroize();
        out.truncate(ct_start);
        Error::CryptoFailed
      })?;
    out.extend_from_slice(tag.as_ref());
    Ok(())
  }

  #[inline]
  pub(crate) fn open_ct_tag_into(
    &self,
    nonce_bytes: [u8; CHUNK_NONCE_LEN],
    aad: &[u8],
    ct_and_tag: &[u8],
    out: &mut Vec<u8>,
  ) -> Result<(), Error> {
    let (ct, tag_arr) = split_ct_tag(ct_and_tag)?;
    let out_start = out.len();
    out.reserve(ct.len());
    out.extend_from_slice(ct);
    let res = self.inner.open_in_place_separate_tag(
      Nonce::assume_unique_for_key(nonce_bytes),
      Aad::from(aad),
      Tag::from(tag_arr),
      &mut out[out_start..],
      0..,
    );
    if res.is_err() {
      out[out_start..].zeroize();
      out.truncate(out_start);
      return Err(Error::AuthFailed);
    }
    Ok(())
  }

  #[cfg(feature = "envelope")]
  #[inline]
  pub(crate) fn open_ct_tag_exact(
    &self,
    nonce_bytes: [u8; CHUNK_NONCE_LEN],
    aad: &[u8],
    ct_and_tag: &[u8],
    plain_dst: &mut [u8],
  ) -> Result<(), Error> {
    let expect_len = CHUNK_TAG_LEN
      .checked_add(plain_dst.len())
      .ok_or(Error::ArithmeticOverflow)?;
    if ct_and_tag.len() != expect_len {
      return Err(Error::InvalidEnvelope);
    }
    let (ct, tag_arr) = split_ct_tag(ct_and_tag)?;
    plain_dst.copy_from_slice(ct);
    let res = self.inner.open_in_place_separate_tag(
      Nonce::assume_unique_for_key(nonce_bytes),
      Aad::from(aad),
      Tag::from(tag_arr),
      plain_dst,
      0..,
    );
    if res.is_err() {
      plain_dst.zeroize();
      return Err(Error::AuthFailed);
    }
    Ok(())
  }
}

/// Fixed 36-byte container header for chunked AEAD payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkHeader {
  /// AEAD algorithm used for every chunk in the container.
  pub alg: AeadAlg,
  /// Plaintext byte granularity of all non-final chunks (`1..=MAX_CHUNK_PLAIN_LEN`).
  pub chunk_plain_len: u32,
  /// Total plaintext byte length of the protected payload.
  pub plain_len: u64,
  /// Per-container random 96-bit nonce prefix XORed with big-endian `chunk_idx`.
  pub nonce_prefix: [u8; CHUNK_NONCE_LEN],
}

/// Sealed byte span corresponding to an inclusive plaintext range `[start, end]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeSpan {
  /// Zero-based index of the first chunk overlapping the range.
  pub first_chunk: u64,
  /// Zero-based index of the last chunk overlapping the range.
  pub last_chunk: u64,
  /// Byte offset in the sealed container where `first_chunk` starts.
  pub sealed_off: u64,
  /// Total sealed byte length covering `first_chunk..=last_chunk`.
  pub sealed_len: u64,
}

/// Slice decryption request describing a pre-fetched sealed chunk span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SliceReq {
  /// AEAD algorithm from [`ChunkHeader::alg`].
  pub alg: AeadAlg,
  /// Plaintext chunk granularity from [`ChunkHeader::chunk_plain_len`].
  pub chunk_plain_len: u32,
  /// Total plaintext payload length from [`ChunkHeader::plain_len`].
  pub plain_len: u64,
  /// Per-container 96-bit nonce prefix from [`ChunkHeader::nonce_prefix`].
  pub nonce_prefix: [u8; CHUNK_NONCE_LEN],
  /// Index of the first chunk present at the start of `sealed_slice`.
  pub first_chunk: u64,
  /// Inclusive starting plaintext byte offset.
  pub start: u64,
  /// Inclusive ending plaintext byte offset.
  pub end: u64,
}

impl ChunkHeader {
  /// Constructs and validates a chunked AEAD container header with a fresh random `nonce_prefix`.
  pub fn new(alg: AeadAlg, chunk_plain_len: u32, plain_len: u64) -> Result<Self, Error> {
    let mut nonce_prefix = [0u8; CHUNK_NONCE_LEN];
    fill_random(&mut nonce_prefix)?;
    Self::with_nonce_prefix(alg, chunk_plain_len, plain_len, nonce_prefix)
  }

  /// Constructs and validates a chunked AEAD container header with an explicit `nonce_prefix`.
  pub const fn with_nonce_prefix(
    alg: AeadAlg,
    chunk_plain_len: u32,
    plain_len: u64,
    nonce_prefix: [u8; CHUNK_NONCE_LEN],
  ) -> Result<Self, Error> {
    if chunk_plain_len == 0 || chunk_plain_len > MAX_CHUNK_PLAIN_LEN {
      return Err(Error::InvalidChunkSize);
    }
    Ok(Self {
      alg,
      chunk_plain_len,
      plain_len,
      nonce_prefix,
    })
  }

  /// Serializes this header into its 36-byte wire representation.
  #[must_use]
  pub fn encode(&self) -> [u8; CHUNK_HDR_LEN] {
    let mut hdr = [0u8; CHUNK_HDR_LEN];
    hdr[0..8].copy_from_slice(CHUNK_MAGIC);
    hdr[8] = self.alg.tag();
    hdr[12..16].copy_from_slice(&self.chunk_plain_len.to_be_bytes());
    hdr[16..24].copy_from_slice(&self.plain_len.to_be_bytes());
    hdr[24..36].copy_from_slice(&self.nonce_prefix);
    hdr
  }

  /// Decodes and validates a 36-byte chunked AEAD header prefix.
  pub fn decode(raw: &[u8]) -> Result<Self, Error> {
    if raw.len() < CHUNK_HDR_LEN {
      return Err(Error::Truncated);
    }
    if &raw[..8] != CHUNK_MAGIC || raw[9..12] != [0, 0, 0] {
      return Err(Error::InvalidHeader);
    }
    let alg = AeadAlg::from_tag(raw[8])?;
    let chunk_plain_len = u32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]);
    let plain_len = u64::from_be_bytes([
      raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
    ]);
    let nonce_prefix: [u8; CHUNK_NONCE_LEN] =
      raw[24..36].try_into().map_err(|_| Error::InvalidHeader)?;
    Self::with_nonce_prefix(alg, chunk_plain_len, plain_len, nonce_prefix)
  }

  /// Computes the exact total sealed byte length (`header + chunks`), failing on overflow.
  ///
  /// Empty payloads (`plain_len == 0`) still carry one 16-byte authenticated empty final tag.
  pub fn total_sealed_len(&self) -> Result<u64, Error> {
    if self.chunk_plain_len == 0 || self.chunk_plain_len > MAX_CHUNK_PLAIN_LEN {
      return Err(Error::InvalidChunkSize);
    }
    let chunk_cnt = if self.plain_len == 0 {
      1u64
    } else {
      self.plain_len.div_ceil(u64::from(self.chunk_plain_len))
    };
    let overhead = chunk_cnt
      .checked_mul(CHUNK_TAG_LEN as u64)
      .ok_or(Error::ArithmeticOverflow)?;
    (CHUNK_HDR_LEN as u64)
      .checked_add(self.plain_len)
      .and_then(|v| v.checked_add(overhead))
      .ok_or(Error::ArithmeticOverflow)
  }

  /// Maps an inclusive plaintext range `[start, end]` to the sealed container byte span.
  pub fn range_span(&self, start: u64, end: u64) -> Result<RangeSpan, Error> {
    if self.chunk_plain_len == 0 || self.chunk_plain_len > MAX_CHUNK_PLAIN_LEN {
      return Err(Error::InvalidChunkSize);
    }
    if self.plain_len == 0 || start > end || end >= self.plain_len {
      return Err(Error::InvalidRange);
    }
    let c = u64::from(self.chunk_plain_len);
    let stride = (CHUNK_TAG_LEN as u64)
      .checked_add(c)
      .ok_or(Error::ArithmeticOverflow)?;
    let first_chunk = start / c;
    let last_chunk = end / c;
    let first_off = first_chunk
      .checked_mul(stride)
      .ok_or(Error::ArithmeticOverflow)?;
    let sealed_off = (CHUNK_HDR_LEN as u64)
      .checked_add(first_off)
      .ok_or(Error::ArithmeticOverflow)?;

    let last_base = last_chunk.checked_mul(c).ok_or(Error::ArithmeticOverflow)?;
    let last_plain_len = (self.plain_len - last_base).min(c);
    let last_off = last_chunk
      .checked_mul(stride)
      .ok_or(Error::ArithmeticOverflow)?;
    let sealed_end = (CHUNK_HDR_LEN as u64)
      .checked_add(last_off)
      .and_then(|v| v.checked_add(CHUNK_TAG_LEN as u64))
      .and_then(|v| v.checked_add(last_plain_len))
      .ok_or(Error::ArithmeticOverflow)?;
    let sealed_len = sealed_end
      .checked_sub(sealed_off)
      .ok_or(Error::ArithmeticOverflow)?;

    Ok(RangeSpan {
      first_chunk,
      last_chunk,
      sealed_off,
      sealed_len,
    })
  }

  /// Builds both [`SliceReq`] and [`RangeSpan`] for an inclusive plaintext range `[start, end]`.
  pub fn slice_req(&self, start: u64, end: u64) -> Result<(SliceReq, RangeSpan), Error> {
    let span = self.range_span(start, end)?;
    let req = SliceReq {
      alg: self.alg,
      chunk_plain_len: self.chunk_plain_len,
      plain_len: self.plain_len,
      nonce_prefix: self.nonce_prefix,
      first_chunk: span.first_chunk,
      start,
      end,
    };
    Ok((req, span))
  }

  #[inline]
  pub(crate) const fn final_chunk_idx(&self) -> u64 {
    if self.plain_len == 0 {
      0
    } else {
      (self.plain_len - 1) / (self.chunk_plain_len as u64)
    }
  }
}

/// Seals a standalone single chunk `plain` for `chunk_idx` directly into `out`.
///
/// Callers must ensure `(key, nonce)` is never reused across messages beyond the 96-bit random
/// nonce collision bound (`2^32` calls per key). Prefer [`seal_chunked_into`] or
/// [`crate::ChunkCoalescer`] for container-scoped nonce derivation and header binding.
pub fn seal_chunk_into(
  alg: AeadAlg,
  key: &[u8; 32],
  base_aad: &[u8],
  chunk_idx: u64,
  plain: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  AeadKey::new(alg, key)?.seal_chunk_into(base_aad, chunk_idx, plain, out)
}

/// Opens a standalone sealed chunk (`nonce(12) || ct || tag(16)`) for `chunk_idx` into `out`.
pub fn open_chunk_into(
  alg: AeadAlg,
  key: &[u8; 32],
  base_aad: &[u8],
  chunk_idx: u64,
  sealed: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  AeadKey::new(alg, key)?.open_chunk_into(base_aad, chunk_idx, sealed, out)
}

/// Seals an entire plaintext slice into a `ChunkHeader` + chunked AEAD stream appended to `out`.
pub fn seal_chunked_into(
  alg: AeadAlg,
  chunk_plain_len: u32,
  key: &[u8; 32],
  base_aad: &[u8],
  plain: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  let hdr = ChunkHeader::new(alg, chunk_plain_len, plain.len() as u64)?;
  let hdr_bytes = hdr.encode();
  let total = usize::try_from(hdr.total_sealed_len()?).map_err(|_| Error::ArithmeticOverflow)?;
  out.reserve(total);
  out.extend_from_slice(&hdr_bytes);
  let aead_key = AeadKey::new(alg, key)?;
  if plain.is_empty() {
    let auth = ChunkAuth {
      hdr_bytes: &hdr_bytes,
      nonce_prefix: &hdr.nonce_prefix,
      base_aad,
      chunk_idx: 0,
      is_final: true,
    };
    return aead_key.seal_container_chunk_into(&auth, &[], out);
  }
  let final_idx = hdr.final_chunk_idx();
  for (idx, chunk) in plain.chunks(chunk_plain_len as usize).enumerate() {
    let idx_u64 = idx as u64;
    let auth = ChunkAuth {
      hdr_bytes: &hdr_bytes,
      nonce_prefix: &hdr.nonce_prefix,
      base_aad,
      chunk_idx: idx_u64,
      is_final: idx_u64 == final_idx,
    };
    aead_key.seal_container_chunk_into(&auth, chunk, out)?;
  }
  Ok(())
}

/// Decrypts a contiguous span of sealed chunks covering `[span.start, span.end]` into `out`.
///
/// Full chunks are decrypted directly into `out` without intermediate scratch copies; at most
/// one reusable zeroized scratch buffer is used when the first or last chunk is partially sliced.
/// Any error zeroizes and truncates partial writes from `out`.
pub fn open_chunked_slice(
  key: &[u8; 32],
  base_aad: &[u8],
  span: SliceReq,
  sealed_slice: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  let hdr = ChunkHeader::with_nonce_prefix(
    span.alg,
    span.chunk_plain_len,
    span.plain_len,
    span.nonce_prefix,
  )?;
  let range_span = hdr.range_span(span.start, span.end)?;
  if span.first_chunk != range_span.first_chunk {
    return Err(Error::InvalidRange);
  }
  let expect_slice_len =
    usize::try_from(range_span.sealed_len).map_err(|_| Error::ArithmeticOverflow)?;
  if sealed_slice.len() < expect_slice_len {
    return Err(Error::Truncated);
  }
  if sealed_slice.len() > expect_slice_len {
    return Err(Error::CorruptFrame);
  }

  let out_cap =
    usize::try_from(span.end - span.start + 1).map_err(|_| Error::ArithmeticOverflow)?;
  out.reserve(out_cap);
  let initial_out_len = out.len();
  let hdr_bytes = hdr.encode();
  let final_idx = hdr.final_chunk_idx();
  let aead_key = AeadKey::new(span.alg, key)?;
  let c = u64::from(span.chunk_plain_len);
  let mut scratch = Zeroizing::new(Vec::new());

  let res = (|| {
    let mut off = 0usize;
    let mut idx = range_span.first_chunk;
    while idx <= range_span.last_chunk {
      let chunk_base = idx.checked_mul(c).ok_or(Error::ArithmeticOverflow)?;
      let expect_plain = (span.plain_len - chunk_base).min(c) as usize;
      let need = CHUNK_TAG_LEN
        .checked_add(expect_plain)
        .ok_or(Error::ArithmeticOverflow)?;
      let end_off = off.checked_add(need).ok_or(Error::ArithmeticOverflow)?;
      let sealed_chunk = sealed_slice.get(off..end_off).ok_or(Error::Truncated)?;
      let is_final = idx == final_idx;

      let lo = span.start.saturating_sub(chunk_base) as usize;
      let hi = (span.end + 1)
        .saturating_sub(chunk_base)
        .min(expect_plain as u64) as usize;

      let auth = ChunkAuth {
        hdr_bytes: &hdr_bytes,
        nonce_prefix: &hdr.nonce_prefix,
        base_aad,
        chunk_idx: idx,
        is_final,
      };
      if lo == 0 && hi == expect_plain {
        aead_key.open_container_chunk_into(&auth, sealed_chunk, out)?;
      } else {
        scratch.clear();
        aead_key.open_container_chunk_into(&auth, sealed_chunk, &mut scratch)?;
        if lo < hi {
          out.extend_from_slice(&scratch[lo..hi]);
        }
      }

      off = end_off;
      idx += 1;
    }
    Ok(())
  })();

  if let Err(err) = res {
    out[initial_out_len..].zeroize();
    out.truncate(initial_out_len);
    return Err(err);
  }
  Ok(())
}

/// Validates a full chunked AEAD container (`header + chunks`) and decrypts it into `out`.
pub fn open_chunked_all(
  key: &[u8; 32],
  base_aad: &[u8],
  raw: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  let hdr = ChunkHeader::decode(raw)?;
  let expected_len = hdr.total_sealed_len()?;
  if raw.len() as u64 != expected_len {
    return Err(Error::CorruptFrame);
  }
  if hdr.plain_len == 0 {
    let hdr_bytes = hdr.encode();
    let aead_key = AeadKey::new(hdr.alg, key)?;
    let auth = ChunkAuth {
      hdr_bytes: &hdr_bytes,
      nonce_prefix: &hdr.nonce_prefix,
      base_aad,
      chunk_idx: 0,
      is_final: true,
    };
    return aead_key.open_container_chunk_into(&auth, &raw[CHUNK_HDR_LEN..], out);
  }
  let (req, _) = hdr.slice_req(0, hdr.plain_len - 1)?;
  open_chunked_slice(key, base_aad, req, &raw[CHUNK_HDR_LEN..], out)
}

#[inline]
pub(crate) fn fill_random(dst: &mut [u8]) -> Result<(), Error> {
  SystemRandom::new().fill(dst).map_err(|_| Error::RngFailed)
}

#[inline]
pub(crate) fn derive_chunk_nonce(
  nonce_prefix: &[u8; CHUNK_NONCE_LEN],
  chunk_idx: u64,
) -> [u8; CHUNK_NONCE_LEN] {
  let mut out = *nonce_prefix;
  let lo = u64::from_be_bytes([
    nonce_prefix[4],
    nonce_prefix[5],
    nonce_prefix[6],
    nonce_prefix[7],
    nonce_prefix[8],
    nonce_prefix[9],
    nonce_prefix[10],
    nonce_prefix[11],
  ]);
  out[4..12].copy_from_slice(&(lo ^ chunk_idx).to_be_bytes());
  out
}

#[inline]
fn container_aad_suffix(
  hdr_bytes: &[u8; CHUNK_HDR_LEN],
  chunk_idx: u64,
  is_final: bool,
) -> [u8; CHUNK_HDR_LEN + 9] {
  let mut suffix = [0u8; CHUNK_HDR_LEN + 9];
  suffix[..CHUNK_HDR_LEN].copy_from_slice(hdr_bytes);
  suffix[CHUNK_HDR_LEN..CHUNK_HDR_LEN + 8].copy_from_slice(&chunk_idx.to_be_bytes());
  suffix[CHUNK_HDR_LEN + 8] = u8::from(is_final);
  suffix
}

#[inline]
pub(crate) fn split_nonce_ct_tag(sealed: &[u8]) -> Result<([u8; CHUNK_NONCE_LEN], &[u8]), Error> {
  if sealed.len() < CHUNK_OVERHEAD {
    return Err(Error::Truncated);
  }
  let nonce: [u8; CHUNK_NONCE_LEN] = sealed[..CHUNK_NONCE_LEN]
    .try_into()
    .map_err(|_| Error::Truncated)?;
  Ok((nonce, &sealed[CHUNK_NONCE_LEN..]))
}

#[inline]
pub(crate) fn split_ct_tag(ct_and_tag: &[u8]) -> Result<(&[u8], [u8; CHUNK_TAG_LEN]), Error> {
  if ct_and_tag.len() < CHUNK_TAG_LEN {
    return Err(Error::Truncated);
  }
  let ct_end = ct_and_tag.len() - CHUNK_TAG_LEN;
  let tag: [u8; CHUNK_TAG_LEN] = ct_and_tag[ct_end..]
    .try_into()
    .map_err(|_| Error::CorruptFrame)?;
  Ok((&ct_and_tag[..ct_end], tag))
}

#[inline]
pub(crate) fn with_aad_suffix<R>(base: &[u8], suffix: &[u8], f: impl FnOnce(&[u8]) -> R) -> R {
  if let Some(total) = base.len().checked_add(suffix.len())
    && total <= STACK_AAD_LIMIT
  {
    let mut stack = [0u8; STACK_AAD_LIMIT];
    stack[..base.len()].copy_from_slice(base);
    stack[base.len()..total].copy_from_slice(suffix);
    return f(&stack[..total]);
  }
  let mut heap = Vec::with_capacity(base.len().saturating_add(suffix.len()));
  heap.extend_from_slice(base);
  heap.extend_from_slice(suffix);
  f(&heap)
}
