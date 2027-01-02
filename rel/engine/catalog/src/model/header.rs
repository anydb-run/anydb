//! `AnyFrame v1` extended header for persisted table metadata.

use anyframe::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, CompAlg, EncAlg, INCOMPAT_CANONICAL_STRICT, INCOMPAT_HAS_EXT_HDR,
  decode_header,
};

use crate::error::{Error, Result};

/// 4-byte magic identifier of [`ObjHeader`].
pub const OBJ_HEADER_MAGIC: [u8; 4] = *b"OBJ1";
/// Current format version of [`ObjHeader`].
pub const OBJ_HEADER_FORMAT_VER: u16 = 1;
/// Byte width of the extended header section carrying `(table_version, catalog_epoch)`.
pub const OBJ_HEADER_EXT_LEN: usize = 16;
/// Extended header size in 32-bit words as stored in `AnyFrame v1`.
pub(crate) const OBJ_EXT_HDR_WORDS: u8 = 4;
/// Required `AnyFrame v1` `incompat_flags` bits for `OBJ1` table descriptors.
pub(crate) const OBJ_INCOMPAT_FLAGS: u16 = INCOMPAT_HAS_EXT_HDR | INCOMPAT_CANONICAL_STRICT;
/// Width of the encoded versioned object header written before a table value.
pub const OBJ_HEADER_LEN: usize = ANYFRAME_HDR_LEN + OBJ_HEADER_EXT_LEN;

const _: () = assert!(usize::from(OBJ_EXT_HDR_WORDS) * 4 == OBJ_HEADER_EXT_LEN);
const _: () = assert!(OBJ_HEADER_LEN == 40);

/// Fixed 40-byte little-endian `AnyFrame v1` + extended header prefix of a stored table value.
///
/// Uses the shared 24-byte `AnyFrame v1` envelope followed by a 16-byte extended
/// header (`table_version`, `catalog_epoch`) so version fencing and CDC epoch
/// probes avoid decoding the `icode` body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjHeader {
  /// Header format version (`OBJ_HEADER_FORMAT_VER`).
  pub format_ver: u16,
  /// Forward-compatible feature bits ignored by older readers.
  pub compat_flags: u16,
  /// Required feature bits; unknown bits force hard rejection.
  pub incompat_flags: u16,
  /// Byte length of the `AnyFrame v1` payload following the 24-byte base header.
  pub payload_len: u32,
  /// Castagnoli CRC32C of the `AnyFrame v1` payload following the 24-byte base header.
  pub payload_crc: u32,
  /// Table schema version.
  pub table_version: u64,
  /// Org catalog epoch at publication time.
  pub catalog_epoch: u64,
}

impl ObjHeader {
  /// Builds a versioned object header with default zero payload metadata.
  #[inline]
  #[must_use]
  pub const fn new(table_version: u64, catalog_epoch: u64) -> Self {
    Self {
      format_ver: OBJ_HEADER_FORMAT_VER,
      compat_flags: 0,
      incompat_flags: OBJ_INCOMPAT_FLAGS,
      payload_len: 0,
      payload_crc: 0,
      table_version,
      catalog_epoch,
    }
  }

  /// Reconstructs an [`ObjHeader`] from a validated [`AnyFrameHdr`] and its 16-byte ext header.
  #[inline]
  pub(crate) fn from_anyframe(hdr: AnyFrameHdr, ext: &[u8]) -> Result<Self> {
    if hdr.magic != OBJ_HEADER_MAGIC
      || hdr.format_ver != OBJ_HEADER_FORMAT_VER
      || hdr.comp_alg() != Ok(CompAlg::Raw)
      || hdr.enc_alg_kind() != Ok(EncAlg::None)
      || hdr.ext_hdr_words() != OBJ_EXT_HDR_WORDS
      || !hdr.has_incompat(OBJ_INCOMPAT_FLAGS)
    {
      return Err(Error::CorruptValue);
    }
    let ext_bytes: [u8; OBJ_HEADER_EXT_LEN] = ext.try_into().map_err(|_| Error::CorruptValue)?;
    let table_version = u64::from_le_bytes([
      ext_bytes[0],
      ext_bytes[1],
      ext_bytes[2],
      ext_bytes[3],
      ext_bytes[4],
      ext_bytes[5],
      ext_bytes[6],
      ext_bytes[7],
    ]);
    let catalog_epoch = u64::from_le_bytes([
      ext_bytes[8],
      ext_bytes[9],
      ext_bytes[10],
      ext_bytes[11],
      ext_bytes[12],
      ext_bytes[13],
      ext_bytes[14],
      ext_bytes[15],
    ]);
    Ok(Self {
      format_ver: hdr.format_ver,
      compat_flags: hdr.compat_flags,
      incompat_flags: hdr.incompat_flags,
      payload_len: hdr.payload_len,
      payload_crc: hdr.payload_crc,
      table_version,
      catalog_epoch,
    })
  }

  /// Encodes the fixed 40-byte `AnyFrame v1` + extended header with CRC32C over bytes `0..20`.
  #[inline]
  pub fn encode(&self) -> [u8; OBJ_HEADER_LEN] {
    let hdr = AnyFrameHdr {
      magic: OBJ_HEADER_MAGIC,
      format_ver: self.format_ver,
      comp_and_checksum: 0,
      enc_alg: OBJ_EXT_HDR_WORDS << 4,
      compat_flags: self.compat_flags,
      incompat_flags: self.incompat_flags,
      payload_len: self.payload_len,
      payload_crc: self.payload_crc,
      hdr_crc: 0,
    };
    let mut out = [0_u8; OBJ_HEADER_LEN];
    out[..ANYFRAME_HDR_LEN].copy_from_slice(&hdr.encode());
    out[ANYFRAME_HDR_LEN..ANYFRAME_HDR_LEN + 8].copy_from_slice(&self.table_version.to_le_bytes());
    out[ANYFRAME_HDR_LEN + 8..OBJ_HEADER_LEN].copy_from_slice(&self.catalog_epoch.to_le_bytes());
    out
  }

  /// Decodes and validates the `AnyFrame v1` + extended header from the start of `raw`.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let hdr_bytes = raw.get(..ANYFRAME_HDR_LEN).ok_or(Error::CorruptValue)?;
    let ext_bytes = raw
      .get(ANYFRAME_HDR_LEN..OBJ_HEADER_LEN)
      .ok_or(Error::CorruptValue)?;
    let hdr = decode_header(hdr_bytes, OBJ_INCOMPAT_FLAGS).map_err(|_| Error::CorruptValue)?;
    Self::from_anyframe(hdr, ext_bytes)
  }
}
