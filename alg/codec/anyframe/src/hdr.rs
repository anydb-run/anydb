//! Wire header layout, algorithm tags, and zero-copy framing codecs for `AnyFrame v1`.

#[cfg(feature = "alloc")]
use alloc::vec::Vec;
use core::mem::size_of;

use crc32c_simd::{crc32c, crc32c_combine};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32},
};

use crate::error::Error;

/// Fixed byte width of an `AnyFrame v1` header.
pub const ANYFRAME_HDR_LEN: usize = 24;

/// `incompat_flags` bit 0: payload is compressed according to `comp_alg`.
pub const INCOMPAT_COMPRESSED: u16 = 1 << 0;
/// `incompat_flags` bit 1: payload is AEAD-encrypted according to `enc_alg`.
pub const INCOMPAT_ENCRYPTED: u16 = 1 << 1;
/// `incompat_flags` bit 2: `payload_len` / `payload_crc` prefix covers an extended header.
pub const INCOMPAT_HAS_EXT_HDR: u16 = 1 << 2;
/// `incompat_flags` bit 3: payload carries a trailing TLV section.
pub const INCOMPAT_HAS_TLV_TAIL: u16 = 1 << 3;
/// `incompat_flags` bit 4: payload requires strict canonical decoding.
pub const INCOMPAT_CANONICAL_STRICT: u16 = 1 << 4;
/// `incompat_flags` bit 5: payload bytes live outside this frame (header-only envelope).
pub const INCOMPAT_DETACHED_PAYLOAD: u16 = 1 << 5;
/// Bitmask of all defined `AnyFrame v1` `incompat_flags` bits.
pub const INCOMPAT_KNOWN_MASK: u16 = INCOMPAT_COMPRESSED
  | INCOMPAT_ENCRYPTED
  | INCOMPAT_HAS_EXT_HDR
  | INCOMPAT_HAS_TLV_TAIL
  | INCOMPAT_CANONICAL_STRICT
  | INCOMPAT_DETACHED_PAYLOAD;

/// Checksum algorithm stored in the high 4 bits of `comp_and_checksum`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum ChecksumAlg {
  /// Castagnoli CRC32C (`0x82F63B78`).
  #[default]
  Crc32c = 0,
  /// Reserved 32-bit BLAKE3 truncated tag.
  Blake3_32 = 1,
}

impl ChecksumAlg {
  /// Parses the 4-bit checksum algorithm nibble.
  #[inline]
  pub const fn from_nibble(nibble: u8) -> Result<Self, Error> {
    match nibble {
      0 => Ok(Self::Crc32c),
      1 => Ok(Self::Blake3_32),
      other => Err(Error::UnsupportedChecksumAlg(other)),
    }
  }

  /// Returns the 4-bit checksum algorithm tag.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }
}

/// Compression algorithm stored in the low 4 bits of `comp_and_checksum`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum CompAlg {
  /// Uncompressed raw payload.
  #[default]
  Raw = 0,
  /// Raw-block LZ4 compression.
  Lz4 = 1,
  /// Zstandard compression.
  Zstd = 2,
  /// FSST string compression.
  Fsst = 3,
}

impl CompAlg {
  /// Parses the 4-bit compression algorithm nibble.
  #[inline]
  pub const fn from_nibble(nibble: u8) -> Result<Self, Error> {
    match nibble {
      0 => Ok(Self::Raw),
      1 => Ok(Self::Lz4),
      2 => Ok(Self::Zstd),
      3 => Ok(Self::Fsst),
      other => Err(Error::UnsupportedCompAlg(other)),
    }
  }

  /// Returns the 4-bit compression algorithm tag.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }
}

/// Encryption algorithm stored in the low 4 bits of `enc_alg`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum EncAlg {
  /// Unencrypted plaintext or compressed payload.
  #[default]
  None = 0,
  /// AES-256-GCM AEAD.
  Aes256Gcm = 1,
  /// ChaCha20-Poly1305 AEAD.
  ChaCha20Poly1305 = 2,
}

impl EncAlg {
  /// Parses the 4-bit encryption algorithm nibble.
  #[inline]
  pub const fn from_nibble(nibble: u8) -> Result<Self, Error> {
    match nibble {
      0 => Ok(Self::None),
      1 => Ok(Self::Aes256Gcm),
      2 => Ok(Self::ChaCha20Poly1305),
      other => Err(Error::UnsupportedEncAlg(other)),
    }
  }

  /// Returns the 4-bit encryption algorithm tag.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct RawAnyFrameHdr {
  magic: [u8; 4],
  format_ver: U16,
  comp_and_checksum: u8,
  enc_alg: u8,
  compat_flags: U16,
  incompat_flags: U16,
  payload_len: U32,
  payload_crc: U32,
  hdr_crc: U32,
}

const _: () = assert!(size_of::<RawAnyFrameHdr>() == ANYFRAME_HDR_LEN);

/// Wire parameters used to construct an `AnyFrame v1` header and frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSpec {
  /// Domain-unique 4-byte magic identifier.
  pub magic: [u8; 4],
  /// Domain-local monotonic format version.
  pub format_ver: u16,
  /// Payload checksum algorithm.
  pub checksum_alg: ChecksumAlg,
  /// Payload compression algorithm.
  pub comp_alg: CompAlg,
  /// Payload encryption algorithm.
  pub enc_alg: EncAlg,
  /// Optional 4-bit extended header word count (must be `0` unless `INCOMPAT_HAS_EXT_HDR` is set).
  pub ext_hdr_words: u8,
  /// Forward-compatible flags ignored by older readers.
  pub compat_flags: u16,
  /// Required feature flags rejected by readers unaware of them.
  pub incompat_flags: u16,
}

impl FrameSpec {
  /// Creates an uncompressed, unencrypted CRC32C frame specification.
  #[inline]
  #[must_use]
  pub const fn raw(magic: [u8; 4], format_ver: u16) -> Self {
    Self {
      magic,
      format_ver,
      checksum_alg: ChecksumAlg::Crc32c,
      comp_alg: CompAlg::Raw,
      enc_alg: EncAlg::None,
      ext_hdr_words: 0,
      compat_flags: 0,
      incompat_flags: 0,
    }
  }
}

/// Decoded 24-byte `AnyFrame v1` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnyFrameHdr {
  /// Domain-unique 4-byte magic identifier.
  pub magic: [u8; 4],
  /// Domain-local format version (`u16` little-endian).
  pub format_ver: u16,
  /// Packed checksum (high nibble) and compression (low nibble) algorithms.
  pub comp_and_checksum: u8,
  /// Packed ext-header word count (high nibble) and encryption algorithm (low nibble).
  pub enc_alg: u8,
  /// Forward-compatible flags silently ignored by older readers.
  pub compat_flags: u16,
  /// Required flags; unknown bits force hard rejection.
  pub incompat_flags: u16,
  /// Byte length of `ext_hdr + payload` following the 24-byte header.
  pub payload_len: u32,
  /// Checksum covering `ext_hdr + payload`.
  pub payload_crc: u32,
  /// CRC32C covering header bytes `0..20`.
  pub hdr_crc: u32,
}

/// Borrowed validated `AnyFrame v1` frame referencing the input slice zero-copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnyFrameRef<'a> {
  /// Validated 24-byte header.
  pub hdr: AnyFrameHdr,
  /// Verified payload bytes (`ext_hdr + payload`).
  pub payload: &'a [u8],
}

impl AnyFrameHdr {
  /// Packs checksum and compression nibbles into `comp_and_checksum`.
  #[inline]
  #[must_use]
  pub const fn pack_comp_and_checksum(checksum: ChecksumAlg, comp: CompAlg) -> u8 {
    (checksum.tag() << 4) | (comp.tag() & 0x0F)
  }

  /// Packs optional 4-bit `ext_hdr_words` and encryption algorithm into `enc_alg`.
  #[inline]
  pub const fn pack_enc_and_ext(enc: EncAlg, ext_hdr_words: u8) -> Result<u8, Error> {
    if ext_hdr_words > 0x0F {
      return Err(Error::InvalidHeader);
    }
    Ok((ext_hdr_words << 4) | (enc.tag() & 0x0F))
  }

  /// Builds a header from `spec`, explicit `payload_len`, and `payload_crc`, computing `hdr_crc`.
  pub fn from_spec(spec: FrameSpec, payload_len: u32, payload_crc: u32) -> Result<Self, Error> {
    let enc_alg = Self::pack_enc_and_ext(spec.enc_alg, spec.ext_hdr_words)?;
    let comp_and_checksum = Self::pack_comp_and_checksum(spec.checksum_alg, spec.comp_alg);
    let mut incompat = spec.incompat_flags;
    if spec.comp_alg != CompAlg::Raw {
      incompat |= INCOMPAT_COMPRESSED;
    }
    if spec.enc_alg != EncAlg::None {
      incompat |= INCOMPAT_ENCRYPTED;
    }
    if spec.ext_hdr_words != 0 {
      incompat |= INCOMPAT_HAS_EXT_HDR;
    }
    let mut hdr = Self {
      magic: spec.magic,
      format_ver: spec.format_ver,
      comp_and_checksum,
      enc_alg,
      compat_flags: spec.compat_flags,
      incompat_flags: incompat,
      payload_len,
      payload_crc,
      hdr_crc: 0,
    };
    hdr.validate_invariants(INCOMPAT_KNOWN_MASK)?;
    hdr.hdr_crc = hdr.compute_hdr_crc();
    Ok(hdr)
  }

  /// Builds a header for an inline `payload`, computing `payload_crc` and `hdr_crc`.
  pub fn for_payload(spec: FrameSpec, payload: &[u8]) -> Result<Self, Error> {
    if (spec.incompat_flags & INCOMPAT_DETACHED_PAYLOAD) != 0 {
      return Err(Error::DetachedPayload);
    }
    let payload_len = u32::try_from(payload.len()).map_err(|_| Error::LengthOverflow)?;
    let payload_crc = compute_payload_crc(spec.checksum_alg, payload)?;
    Self::from_spec(spec, payload_len, payload_crc)
  }

  /// Returns the decoded checksum algorithm.
  #[inline]
  pub const fn checksum_alg(&self) -> Result<ChecksumAlg, Error> {
    ChecksumAlg::from_nibble(self.comp_and_checksum >> 4)
  }

  /// Returns the decoded compression algorithm.
  #[inline]
  pub const fn comp_alg(&self) -> Result<CompAlg, Error> {
    CompAlg::from_nibble(self.comp_and_checksum & 0x0F)
  }

  /// Returns the decoded encryption algorithm.
  #[inline]
  pub const fn enc_alg_kind(&self) -> Result<EncAlg, Error> {
    EncAlg::from_nibble(self.enc_alg & 0x0F)
  }

  /// Returns the 4-bit extended header word count from the upper nibble of `enc_alg`.
  #[inline]
  #[must_use]
  pub const fn ext_hdr_words(&self) -> u8 {
    self.enc_alg >> 4
  }

  /// Reports whether all bits in `mask` are set in `incompat_flags`.
  #[inline]
  #[must_use]
  pub const fn has_incompat(&self, mask: u16) -> bool {
    (self.incompat_flags & mask) == mask
  }

  /// Encodes this header into its canonical 24-byte wire representation with refreshed `hdr_crc`.
  #[must_use]
  pub fn encode(&self) -> [u8; ANYFRAME_HDR_LEN] {
    let mut raw = self.to_raw_zero_crc();
    let sum = crc32c(&raw.as_bytes()[..20]);
    raw.hdr_crc = U32::new(sum);
    let mut out = [0_u8; ANYFRAME_HDR_LEN];
    out.copy_from_slice(raw.as_bytes());
    out
  }

  fn to_raw_zero_crc(self) -> RawAnyFrameHdr {
    RawAnyFrameHdr {
      magic: self.magic,
      format_ver: U16::new(self.format_ver),
      comp_and_checksum: self.comp_and_checksum,
      enc_alg: self.enc_alg,
      compat_flags: U16::new(self.compat_flags),
      incompat_flags: U16::new(self.incompat_flags),
      payload_len: U32::new(self.payload_len),
      payload_crc: U32::new(self.payload_crc),
      hdr_crc: U32::ZERO,
    }
  }

  fn compute_hdr_crc(&self) -> u32 {
    let raw = self.to_raw_zero_crc();
    crc32c(&raw.as_bytes()[..20])
  }

  fn validate_invariants(&self, supported_incompat: u16) -> Result<(), Error> {
    let allowed = supported_incompat & INCOMPAT_KNOWN_MASK;
    let unknown = self.incompat_flags & !allowed;
    if unknown != 0 {
      return Err(Error::UnknownIncompatFlags(unknown));
    }
    let _checksum = self.checksum_alg()?;
    let comp = self.comp_alg()?;
    let enc = self.enc_alg_kind()?;
    let has_comp_flag = self.has_incompat(INCOMPAT_COMPRESSED);
    if (comp != CompAlg::Raw) != has_comp_flag {
      return Err(Error::InvalidHeader);
    }
    let has_enc_flag = self.has_incompat(INCOMPAT_ENCRYPTED);
    if (enc != EncAlg::None) != has_enc_flag {
      return Err(Error::InvalidHeader);
    }
    if self.ext_hdr_words() != 0 && !self.has_incompat(INCOMPAT_HAS_EXT_HDR) {
      return Err(Error::InvalidHeader);
    }
    Ok(())
  }
}

fn compute_payload_crc(alg: ChecksumAlg, payload: &[u8]) -> Result<u32, Error> {
  match alg {
    ChecksumAlg::Crc32c => Ok(crc32c(payload)),
    ChecksumAlg::Blake3_32 => Err(Error::UnsupportedChecksumAlg(alg.tag())),
  }
}

/// Validates and decodes the 24-byte `AnyFrame v1` header in O(1) before reading payload bytes.
///
/// Header CRC32C over bytes `0..20` is checked first so torn log writes or corrupt headers
/// fail immediately without allocating or scanning payload data. Unknown `incompat_flags` bits
/// (anything outside `supported_incompat & INCOMPAT_KNOWN_MASK`) are rejected strictly.
pub fn decode_header(raw: &[u8], supported_incompat: u16) -> Result<AnyFrameHdr, Error> {
  let (raw_hdr, _) = RawAnyFrameHdr::ref_from_prefix(raw).map_err(|_| Error::Truncated)?;
  let actual_hdr_crc = crc32c(&raw[..20]);
  if actual_hdr_crc != raw_hdr.hdr_crc.get() {
    return Err(Error::HeaderChecksumMismatch);
  }
  let hdr = AnyFrameHdr {
    magic: raw_hdr.magic,
    format_ver: raw_hdr.format_ver.get(),
    comp_and_checksum: raw_hdr.comp_and_checksum,
    enc_alg: raw_hdr.enc_alg,
    compat_flags: raw_hdr.compat_flags.get(),
    incompat_flags: raw_hdr.incompat_flags.get(),
    payload_len: raw_hdr.payload_len.get(),
    payload_crc: raw_hdr.payload_crc.get(),
    hdr_crc: raw_hdr.hdr_crc.get(),
  };
  hdr.validate_invariants(supported_incompat)?;
  Ok(hdr)
}

/// Decodes and verifies a leading `AnyFrame v1` frame from `raw`, returning `(frame, consumed_len)`.
pub fn decode_prefix<'a>(
  raw: &'a [u8],
  expected_magic: Option<[u8; 4]>,
  supported_incompat: u16,
  max_payload_len: usize,
) -> Result<(AnyFrameRef<'a>, usize), Error> {
  let hdr = decode_header(raw, supported_incompat)?;
  if let Some(magic) = expected_magic
    && hdr.magic != magic
  {
    return Err(Error::MagicMismatch);
  }
  if hdr.has_incompat(INCOMPAT_DETACHED_PAYLOAD) {
    return Err(Error::DetachedPayload);
  }
  let payload_len = usize::try_from(hdr.payload_len).map_err(|_| Error::PayloadTooLarge {
    len: hdr.payload_len,
    max: max_payload_len,
  })?;
  if payload_len > max_payload_len {
    return Err(Error::PayloadTooLarge {
      len: hdr.payload_len,
      max: max_payload_len,
    });
  }
  let total_len = ANYFRAME_HDR_LEN
    .checked_add(payload_len)
    .ok_or(Error::LengthOverflow)?;
  let frame_end = raw
    .get(ANYFRAME_HDR_LEN..total_len)
    .ok_or(Error::Truncated)?;
  let actual_payload_crc = compute_payload_crc(hdr.checksum_alg()?, frame_end)?;
  if actual_payload_crc != hdr.payload_crc {
    return Err(Error::PayloadChecksumMismatch);
  }
  Ok((
    AnyFrameRef {
      hdr,
      payload: frame_end,
    },
    total_len,
  ))
}

/// Decodes and verifies a complete `AnyFrame v1` frame, rejecting trailing bytes.
pub fn decode_frame<'a>(
  raw: &'a [u8],
  expected_magic: Option<[u8; 4]>,
  supported_incompat: u16,
  max_payload_len: usize,
) -> Result<AnyFrameRef<'a>, Error> {
  let (frame, consumed) = decode_prefix(raw, expected_magic, supported_incompat, max_payload_len)?;
  if consumed != raw.len() {
    return Err(Error::TrailingBytes);
  }
  Ok(frame)
}

/// Encodes an `AnyFrame v1` frame (`24 B hdr || payload`) into caller-provided `dst`.
pub fn encode_frame_into(spec: FrameSpec, payload: &[u8], dst: &mut [u8]) -> Result<usize, Error> {
  let total_len = ANYFRAME_HDR_LEN
    .checked_add(payload.len())
    .ok_or(Error::LengthOverflow)?;
  if dst.len() < total_len {
    return Err(Error::OutputTooSmall);
  }
  let hdr = AnyFrameHdr::for_payload(spec, payload)?;
  let hdr_bytes = hdr.encode();
  dst[..ANYFRAME_HDR_LEN].copy_from_slice(&hdr_bytes);
  dst[ANYFRAME_HDR_LEN..total_len].copy_from_slice(payload);
  Ok(total_len)
}

/// Encodes an `AnyFrame v1` frame (`24 B hdr || payload`) into an owned `Vec<u8>`.
#[cfg(feature = "alloc")]
pub fn encode_frame(spec: FrameSpec, payload: &[u8]) -> Result<Vec<u8>, Error> {
  let total_len = ANYFRAME_HDR_LEN
    .checked_add(payload.len())
    .ok_or(Error::LengthOverflow)?;
  let hdr = AnyFrameHdr::for_payload(spec, payload)?;
  let hdr_bytes = hdr.encode();
  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(&hdr_bytes);
  out.extend_from_slice(payload);
  Ok(out)
}

/// Zero-copy combines two adjacent payload CRC32C checksums (`crc1 || crc2`).
#[inline]
#[must_use]
pub fn combine_payload_crc(crc1: u32, crc2: u32, len2: u64) -> u32 {
  crc32c_combine(crc1, crc2, len2)
}
