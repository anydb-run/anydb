//! Canonical row identity AAD and the shared whole-frame Castagnoli CRC32C trailer primitive.

use crate::keyspace::KeyspaceId;

/// Canonical row identity authenticated as AAD by a persistent row frame.
///
/// Binds the keyspace and full relative logical row key into the trailer CRC32C
/// without widening the wire trailer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowKeyAad<'a> {
  /// Keyspace identifier owning the row.
  pub keyspace_id: KeyspaceId,
  /// Full relative logical row key.
  pub row_key: &'a [u8],
}

impl<'a> RowKeyAad<'a> {
  /// Builds the canonical AAD for one physical row location.
  #[inline]
  pub const fn new(keyspace_id: KeyspaceId, row_key: &'a [u8]) -> Self {
    Self {
      keyspace_id,
      row_key,
    }
  }
}

/// Fixed trailer header byte (`FLAG_CHECKSUM_EXTRA | version(2)`).
pub const ROW_CHECKSUM_HEADER: u8 = 0x0A;
/// Fixed byte length of the persistent checksum trailer (`header(1) | crc32c(4) | xmin(8)`).
pub const ROW_CHECKSUM_TRAILER_LEN: usize = 13;

/// Failure modes of the shared row checksum trailer primitive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowChecksumErr {
  /// Trailer did not occupy exactly [`ROW_CHECKSUM_TRAILER_LEN`] bytes.
  Length(usize),
  /// Trailer version/header byte was not [`ROW_CHECKSUM_HEADER`].
  Header(u8),
  /// Stored CRC32C differed from the recomputed frame CRC32C.
  Mismatch {
    /// Checksum trailer value.
    stored: u32,
    /// Recomputed value.
    computed: u32,
  },
  /// The logical row key length does not fit the `u32_le` AAD length field.
  KeyLenOverflow,
}

/// Reflected Castagnoli CRC32C polynomial.
const CRC32C_POLY: u32 = 0x82F6_3B78;
/// Number of interleaved lookup tables in the slicing-by-4 implementation.
const CRC32C_TABLE_CNT: usize = 4;

/// Builds the compile-time slicing-by-4 Castagnoli CRC32C lookup tables.
const fn crc32c_tables() -> [[u32; 256]; CRC32C_TABLE_CNT] {
  let mut tables = [[0_u32; 256]; CRC32C_TABLE_CNT];
  let mut idx = 0_usize;
  while idx < 256 {
    let mut crc = idx as u32;
    let mut bit = 0_u32;
    while bit < 8 {
      crc = if crc & 1 != 0 {
        (crc >> 1) ^ CRC32C_POLY
      } else {
        crc >> 1
      };
      bit += 1;
    }
    tables[0][idx] = crc;
    idx += 1;
  }
  let mut slice = 1_usize;
  while slice < CRC32C_TABLE_CNT {
    let mut idx = 0_usize;
    while idx < 256 {
      let prev = tables[slice - 1][idx];
      tables[slice][idx] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
      idx += 1;
    }
    slice += 1;
  }
  tables
}

/// Compile-time slicing-by-4 Castagnoli CRC32C lookup tables.
const CRC32C_TABLES: [[u32; 256]; CRC32C_TABLE_CNT] = crc32c_tables();

/// Updates one Castagnoli CRC32C state with `data`.
#[inline]
fn crc32_update(mut crc: u32, data: &[u8]) -> u32 {
  let (chunk_li, rem) = data.as_chunks::<4>();
  for chunk in chunk_li {
    let word = u32::from_le_bytes(*chunk) ^ crc;
    crc = CRC32C_TABLES[3][(word & 0xFF) as usize]
      ^ CRC32C_TABLES[2][((word >> 8) & 0xFF) as usize]
      ^ CRC32C_TABLES[1][((word >> 16) & 0xFF) as usize]
      ^ CRC32C_TABLES[0][(word >> 24) as usize];
  }
  for &byte in rem {
    crc = (crc >> 8) ^ CRC32C_TABLES[0][((crc ^ u32::from(byte)) & 0xFF) as usize];
  }
  crc
}

/// Computes Castagnoli CRC32C over every byte of `frame` outside `frame[crc_pos..crc_pos + 4]`
/// together with `aad` (`prefix_bytes | row_key | row_key_len_u32_le`).
#[inline]
pub fn row_frame_crc32(
  frame: &[u8],
  crc_pos: usize,
  aad: RowKeyAad<'_>,
) -> Result<u32, RowChecksumErr> {
  let (head, rest) = frame
    .split_at_checked(crc_pos)
    .ok_or(RowChecksumErr::Length(frame.len()))?;
  let tail = rest.get(4..).ok_or(RowChecksumErr::Length(frame.len()))?;
  let key_len = u32::try_from(aad.row_key.len()).map_err(|_| RowChecksumErr::KeyLenOverflow)?;
  let mut crc = !0_u32;
  crc = crc32_update(crc, head);
  crc = crc32_update(crc, tail);
  crc = crc32_update(crc, &aad.keyspace_id.prefix_bytes());
  crc = crc32_update(crc, aad.row_key);
  crc = crc32_update(crc, &key_len.to_le_bytes());
  Ok(!crc)
}

/// Writes the fixed 13-byte trailer at `trailer_pos` and populates its AAD-bound CRC32C.
#[inline]
pub fn write_row_checksum_trailer(
  frame: &mut [u8],
  trailer_pos: usize,
  xmin: u64,
  aad: RowKeyAad<'_>,
) -> Result<(), RowChecksumErr> {
  let frame_len = frame.len();
  let end = trailer_pos
    .checked_add(ROW_CHECKSUM_TRAILER_LEN)
    .ok_or(RowChecksumErr::Length(frame_len))?;
  let trailer = frame
    .get_mut(trailer_pos..end)
    .ok_or(RowChecksumErr::Length(frame_len))?;
  trailer[0] = ROW_CHECKSUM_HEADER;
  trailer[1..5].fill(0);
  trailer[5..13].copy_from_slice(&xmin.to_le_bytes());
  let crc_pos = trailer_pos + 1;
  let crc = row_frame_crc32(frame, crc_pos, aad)?;
  frame
    .get_mut(crc_pos..crc_pos + 4)
    .ok_or(RowChecksumErr::Length(frame_len))?
    .copy_from_slice(&crc.to_le_bytes());
  Ok(())
}

/// Validates the fixed 13-byte trailer against `aad` and returns its 64-bit `xmin`.
#[inline]
pub fn verify_row_checksum_trailer(
  frame: &[u8],
  trailer_pos: usize,
  aad: RowKeyAad<'_>,
) -> Result<u64, RowChecksumErr> {
  let trailer = frame.get(trailer_pos..).ok_or(RowChecksumErr::Length(0))?;
  if trailer.len() != ROW_CHECKSUM_TRAILER_LEN {
    return Err(RowChecksumErr::Length(trailer.len()));
  }
  if trailer[0] != ROW_CHECKSUM_HEADER {
    return Err(RowChecksumErr::Header(trailer[0]));
  }
  let stored = u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]);
  let computed = row_frame_crc32(frame, trailer_pos + 1, aad)?;
  if computed != stored {
    return Err(RowChecksumErr::Mismatch { stored, computed });
  }
  Ok(u64::from_le_bytes([
    trailer[5],
    trailer[6],
    trailer[7],
    trailer[8],
    trailer[9],
    trailer[10],
    trailer[11],
    trailer[12],
  ]))
}
