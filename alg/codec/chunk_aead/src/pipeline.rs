//! Unified 4-stage pipeline: compress (Plain fallback if >= plain) -> AEAD -> ciphertext CRC32C.

use crc32c_simd::crc32c;
use zeroize::Zeroizing;

use crate::{
  aead::{AeadAlg, AeadKey, CHUNK_NONCE_LEN, CHUNK_TAG_LEN, fill_random, with_aad_suffix},
  error::Error,
};

/// Wire magic prefix for 4-stage pipeline frames.
pub const PIPELINE_MAGIC: &[u8; 4] = b"CA4P";

/// Wire format version for unified 4-stage pipeline frames (`2`).
pub const PIPELINE_FORMAT_VER: u8 = 2;

/// Fixed header length in bytes:
/// `magic(4) | ver(1) | comp_alg(1) | enc_alg(1) | flags(1) | raw_len(4 LE) | nonce(12)`.
pub const PIPELINE_HDR_LEN: usize = 24;

/// Fixed trailing ciphertext CRC32C byte width (`4` bytes).
pub const PIPELINE_TRAILER_LEN: usize = 4;

/// Minimum wire byte length of a valid 4-stage pipeline frame (`hdr(24) + tag(16) + crc(4)`).
pub const PIPELINE_MIN_LEN: usize = PIPELINE_HDR_LEN + CHUNK_TAG_LEN + PIPELINE_TRAILER_LEN;

/// Compression algorithm tag recorded inside the authenticated 4-stage pipeline header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum PipelineCompAlg {
  /// Uncompressed plaintext fallback.
  #[default]
  Raw = 0,
  /// Raw-block LZ4 compression.
  Lz4 = 1,
  /// Zstandard compression.
  Zstd = 2,
  /// FSST string compression.
  Fsst = 3,
}

impl PipelineCompAlg {
  /// Decodes a compression algorithm tag.
  #[inline]
  pub const fn from_tag(tag: u8) -> Result<Self, Error> {
    match tag {
      0 => Ok(Self::Raw),
      1 => Ok(Self::Lz4),
      2 => Ok(Self::Zstd),
      3 => Ok(Self::Fsst),
      other => Err(Error::UnknownAlgorithm(other)),
    }
  }

  /// Returns the wire tag byte.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }
}

/// Output produced by stages 1..=3 before stage-4 erasure coding stripe splitting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineSealed {
  /// Complete wire frame (`header(24) || ct || tag(16) || crc32c(4)`).
  pub frame: Vec<u8>,
  /// Actual compression algorithm retained after the `compressed < plain` gate.
  pub comp_alg: PipelineCompAlg,
  /// Original uncompressed plaintext length.
  pub raw_len: u32,
  /// Castagnoli CRC32C covering `header || ct || tag` for keyless bitrot scrubbing.
  pub ciphertext_crc32c: u32,
}

/// Configuration for [`seal_pipeline_with`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineSealCfg {
  /// AEAD cipher to apply after compression.
  pub aead_alg: AeadAlg,
  /// Target compression algorithm passed to the compression callback.
  pub target_comp: PipelineCompAlg,
}

/// Runs stages 1..=3 without compression (`PipelineCompAlg::Raw`).
pub fn seal_pipeline_plain(
  alg: AeadAlg,
  key: &[u8; 32],
  aad: &[u8],
  plain: &[u8],
) -> Result<PipelineSealed, Error> {
  seal_pipeline_with(
    PipelineSealCfg {
      aead_alg: alg,
      target_comp: PipelineCompAlg::Raw,
    },
    key,
    aad,
    plain,
    |_, _| Ok(PipelineCompAlg::Raw),
  )
}

/// Runs the canonical 4-stage pipeline:
/// 1. Compress via `compress` (automatically falling back to `Plain` if `compressed >= plain`).
/// 2. Encrypt via AEAD (`aad || header[0..24]`).
/// 3. Append Castagnoli CRC32C over `header || ciphertext || tag`.
pub fn seal_pipeline_with(
  cfg: PipelineSealCfg,
  key: &[u8; 32],
  aad: &[u8],
  plain: &[u8],
  mut compress: impl FnMut(&[u8], &mut Vec<u8>) -> Result<PipelineCompAlg, Error>,
) -> Result<PipelineSealed, Error> {
  let raw_len = u32::try_from(plain.len()).map_err(|_| Error::ArithmeticOverflow)?;
  let mut comp_buf = Zeroizing::new(Vec::new());
  let selected_comp = if cfg.target_comp == PipelineCompAlg::Raw || plain.is_empty() {
    PipelineCompAlg::Raw
  } else {
    let alg = compress(plain, &mut comp_buf)?;
    if alg == PipelineCompAlg::Raw || comp_buf.len() >= plain.len() {
      PipelineCompAlg::Raw
    } else {
      alg
    }
  };
  let stage1_payload = if selected_comp == PipelineCompAlg::Raw {
    plain
  } else {
    &comp_buf
  };

  let mut nonce = [0_u8; CHUNK_NONCE_LEN];
  fill_random(&mut nonce)?;

  let mut hdr = [0_u8; PIPELINE_HDR_LEN];
  hdr[0..4].copy_from_slice(PIPELINE_MAGIC);
  hdr[4] = PIPELINE_FORMAT_VER;
  hdr[5] = selected_comp.tag();
  hdr[6] = cfg.aead_alg.tag();
  hdr[7] = 0;
  hdr[8..12].copy_from_slice(&raw_len.to_le_bytes());
  hdr[12..24].copy_from_slice(&nonce);

  let total_len = PIPELINE_HDR_LEN
    .checked_add(stage1_payload.len())
    .and_then(|n| n.checked_add(CHUNK_TAG_LEN))
    .and_then(|n| n.checked_add(PIPELINE_TRAILER_LEN))
    .ok_or(Error::ArithmeticOverflow)?;
  let mut frame = Vec::with_capacity(total_len);
  frame.extend_from_slice(&hdr);

  let aead_key = AeadKey::new(cfg.aead_alg, key)?;
  with_aad_suffix(aad, &hdr, |full_aad| {
    aead_key.seal_ct_tag_into(nonce, full_aad, stage1_payload, &mut frame)
  })?;

  let ciphertext_crc32c = crc32c(&frame);
  frame.extend_from_slice(&ciphertext_crc32c.to_le_bytes());
  Ok(PipelineSealed {
    frame,
    comp_alg: selected_comp,
    raw_len,
    ciphertext_crc32c,
  })
}

/// Keyless Stage-3 bitrot verification: checks frame structure and trailing ciphertext CRC32C.
pub fn verify_pipeline_crc32c(sealed: &[u8]) -> Result<u32, Error> {
  if sealed.len() < PIPELINE_MIN_LEN {
    return Err(Error::Truncated);
  }
  if sealed.get(..4) != Some(PIPELINE_MAGIC.as_slice()) || sealed[4] != PIPELINE_FORMAT_VER {
    return Err(Error::InvalidHeader);
  }
  let crc_off = sealed.len() - PIPELINE_TRAILER_LEN;
  let stored = u32::from_le_bytes([
    sealed[crc_off],
    sealed[crc_off + 1],
    sealed[crc_off + 2],
    sealed[crc_off + 3],
  ]);
  if crc32c(&sealed[..crc_off]) != stored {
    return Err(Error::CorruptFrame);
  }
  Ok(stored)
}

/// Opens an uncompressed 4-stage pipeline frame, enforcing CRC32C before AEAD.
pub fn open_pipeline_plain(
  key: &[u8; 32],
  aad: &[u8],
  sealed: &[u8],
  max_raw_len: usize,
) -> Result<Vec<u8>, Error> {
  open_pipeline_with(key, aad, sealed, max_raw_len, |alg, _, _, _| {
    Err(Error::UnknownAlgorithm(alg.tag()))
  })
}

/// Verifies CRC32C -> decrypts AEAD (`aad || header`) -> checks bomb limit -> decompresses.
pub fn open_pipeline_with(
  key: &[u8; 32],
  aad: &[u8],
  sealed: &[u8],
  max_raw_len: usize,
  mut decompress: impl FnMut(PipelineCompAlg, &[u8], usize, &mut Vec<u8>) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
  let _crc = verify_pipeline_crc32c(sealed)?;
  let hdr_slice = sealed.get(..PIPELINE_HDR_LEN).ok_or(Error::Truncated)?;
  if hdr_slice[7] != 0 {
    return Err(Error::InvalidHeader);
  }
  let comp_alg = PipelineCompAlg::from_tag(hdr_slice[5])?;
  let aead_alg = AeadAlg::from_tag(hdr_slice[6])?;
  let raw_len =
    u32::from_le_bytes([hdr_slice[8], hdr_slice[9], hdr_slice[10], hdr_slice[11]]) as usize;
  if raw_len > max_raw_len {
    return Err(Error::InvalidRange);
  }
  let nonce: [u8; CHUNK_NONCE_LEN] = hdr_slice[12..24]
    .try_into()
    .map_err(|_| Error::InvalidHeader)?;

  let crc_off = sealed.len() - PIPELINE_TRAILER_LEN;
  let ct_and_tag = &sealed[PIPELINE_HDR_LEN..crc_off];
  let aead_key = AeadKey::new(aead_alg, key)?;

  if comp_alg == PipelineCompAlg::Raw {
    let mut plain = Vec::with_capacity(ct_and_tag.len().saturating_sub(CHUNK_TAG_LEN));
    with_aad_suffix(aad, hdr_slice, |full_aad| {
      aead_key.open_ct_tag_into(nonce, full_aad, ct_and_tag, &mut plain)
    })?;
    if plain.len() != raw_len {
      return Err(Error::PlainLenMismatch);
    }
    return Ok(plain);
  }

  let mut decrypted = Zeroizing::new(Vec::with_capacity(
    ct_and_tag.len().saturating_sub(CHUNK_TAG_LEN),
  ));
  with_aad_suffix(aad, hdr_slice, |full_aad| {
    aead_key.open_ct_tag_into(nonce, full_aad, ct_and_tag, &mut decrypted)
  })?;
  let mut plain = Vec::with_capacity(raw_len);
  decompress(comp_alg, &decrypted, raw_len, &mut plain)?;
  if plain.len() != raw_len {
    return Err(Error::PlainLenMismatch);
  }
  Ok(plain)
}
