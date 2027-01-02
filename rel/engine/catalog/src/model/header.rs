//! Versioned CRC32C-protected object header for persisted table metadata.

use core::mem::size_of;

use anydb_spi_type::{KeyspaceId, RowKeyAad, row_frame_crc32};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32, U64},
  transmute,
};

use crate::error::{Error, Result};

/// 4-byte magic identifier of [`ObjHeader`].
pub const OBJ_HEADER_MAGIC: [u8; 4] = *b"OBJ1";
/// Current format version of [`ObjHeader`].
pub const OBJ_HEADER_FORMAT_VER: u16 = 1;
/// Width of the encoded versioned object header written before a table value.
pub const OBJ_HEADER_LEN: usize = 40;
/// Byte offset of `hdr_crc` inside [`ObjHeaderWire`].
const OBJ_HDR_CRC_POS: usize = 36;
/// Fixed domain AAD for `ObjHeader` header and payload CRC32C checks.
const OBJ_CRC_AAD: RowKeyAad<'static> = RowKeyAad::new(KeyspaceId::DEFAULT, b"");

/// Fixed 40-byte little-endian prefix of a stored table value.
///
/// Aligns with `AnyFrame v1` versioning, `incompat_flags` fail-closed gating,
/// and hardware CRC32C verification while keeping `table_version` and
/// `catalog_epoch` accessible without decoding the `icode` body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjHeader {
  /// Header format version (`OBJ_HEADER_FORMAT_VER`).
  pub format_ver: u16,
  /// Forward-compatible feature bits ignored by older readers.
  pub compat_flags: u16,
  /// Required feature bits; unknown bits force hard rejection.
  pub incompat_flags: u16,
  /// Byte length of the `icode` payload following the header.
  pub payload_len: u32,
  /// Castagnoli CRC32C of the `icode` payload following the header.
  pub payload_crc: u32,
  /// Table schema version.
  pub table_version: u64,
  /// Org catalog epoch at publication time.
  pub catalog_epoch: u64,
}

/// Fixed little-endian wire layout of [`ObjHeader`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ObjHeaderWire {
  magic: [u8; 4],
  format_ver: U16,
  compat_flags: U16,
  incompat_flags: U16,
  reserved: U16,
  payload_len: U32,
  payload_crc: U32,
  table_version: U64,
  catalog_epoch: U64,
  hdr_crc: U32,
}

const _: [(); OBJ_HEADER_LEN] = [(); size_of::<ObjHeaderWire>()];
const _: () = assert!(OBJ_HDR_CRC_POS + 4 == OBJ_HEADER_LEN);

impl ObjHeader {
  /// Builds a versioned object header with default zero payload metadata.
  #[inline]
  #[must_use]
  pub const fn new(table_version: u64, catalog_epoch: u64) -> Self {
    Self {
      format_ver: OBJ_HEADER_FORMAT_VER,
      compat_flags: 0,
      incompat_flags: 0,
      payload_len: 0,
      payload_crc: 0,
      table_version,
      catalog_epoch,
    }
  }

  /// Computes the Castagnoli CRC32C over `raw[OBJ_HEADER_LEN..]` zero-copy.
  ///
  /// Uses `&raw[OBJ_HDR_CRC_POS..]` with `crc_pos = 0` so `row_frame_crc32`
  /// hashes only the payload slice after the 40-byte header.
  #[inline]
  pub(crate) fn compute_payload_crc(raw: &[u8]) -> Result<u32> {
    let tail = raw.get(OBJ_HDR_CRC_POS..).ok_or(Error::CorruptValue)?;
    row_frame_crc32(tail, 0, OBJ_CRC_AAD).map_err(|_| Error::CorruptValue)
  }

  /// Encodes the fixed header with a Castagnoli CRC32C over bytes `0..36`.
  #[inline]
  pub fn encode(&self) -> [u8; OBJ_HEADER_LEN] {
    let mut out: [u8; OBJ_HEADER_LEN] = transmute!(ObjHeaderWire {
      magic: OBJ_HEADER_MAGIC,
      format_ver: U16::new(self.format_ver),
      compat_flags: U16::new(self.compat_flags),
      incompat_flags: U16::new(self.incompat_flags),
      reserved: U16::ZERO,
      payload_len: U32::new(self.payload_len),
      payload_crc: U32::new(self.payload_crc),
      table_version: U64::new(self.table_version),
      catalog_epoch: U64::new(self.catalog_epoch),
      hdr_crc: U32::ZERO,
    });
    let crc = row_frame_crc32(&out, OBJ_HDR_CRC_POS, OBJ_CRC_AAD).unwrap_or(0);
    out[OBJ_HDR_CRC_POS..].copy_from_slice(&crc.to_le_bytes());
    out
  }

  /// Decodes and validates the fixed header from the start of `raw`.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let (wire, _) = ObjHeaderWire::ref_from_prefix(raw).map_err(|_| Error::CorruptValue)?;
    let hdr_bytes = raw.get(..OBJ_HEADER_LEN).ok_or(Error::CorruptValue)?;
    let actual_crc =
      row_frame_crc32(hdr_bytes, OBJ_HDR_CRC_POS, OBJ_CRC_AAD).map_err(|_| Error::CorruptValue)?;
    if actual_crc != wire.hdr_crc.get() {
      return Err(Error::CorruptValue);
    }
    if wire.magic != OBJ_HEADER_MAGIC
      || wire.format_ver.get() != OBJ_HEADER_FORMAT_VER
      || wire.incompat_flags.get() != 0
      || wire.reserved.get() != 0
    {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      format_ver: wire.format_ver.get(),
      compat_flags: wire.compat_flags.get(),
      incompat_flags: wire.incompat_flags.get(),
      payload_len: wire.payload_len.get(),
      payload_crc: wire.payload_crc.get(),
      table_version: wire.table_version.get(),
      catalog_epoch: wire.catalog_epoch.get(),
    })
  }
}
