//! Explicit versioned region header (`ACRG` v1) and record frame (`ACCH` v1).

use crc32fast::Hasher as Crc32;

/// Four-byte magic identifying a region file header.
pub const REGION_MAGIC: [u8; 4] = *b"ACRG";
/// Current region header format version.
pub const REGION_VER: u16 = 1;
/// Byte length of an encoded region header (`magic(4) + ver(2) + pad(2) + epoch(8) + crc(4)`).
pub const REGION_HDR_LEN: usize = 20;

/// Four-byte magic identifying an entry frame header.
pub const ENTRY_MAGIC: [u8; 4] = *b"ACCH";
/// Current entry frame format version.
pub const ENTRY_VER: u16 = 1;
/// Byte length of an encoded entry header (`magic(4) + ver(2) + pad(2) + key_len(4) + val_len(4) + val_crc(4) + hdr_crc(4)`).
pub const ENTRY_HDR_LEN: usize = 24;

/// Computes a CRC32 checksum for cache frames.
#[inline]
#[must_use]
pub fn crc32(data: &[u8]) -> u32 {
  let mut hasher = Crc32::new();
  hasher.update(data);
  hasher.finalize()
}

/// Encodes one 20-byte region generation header.
#[must_use]
pub fn encode_region_hdr(epoch: u64) -> [u8; REGION_HDR_LEN] {
  let mut out = [0_u8; REGION_HDR_LEN];
  out[0..4].copy_from_slice(&REGION_MAGIC);
  out[4..6].copy_from_slice(&REGION_VER.to_le_bytes());
  out[8..16].copy_from_slice(&epoch.to_le_bytes());
  let crc = crc32(&out[0..16]);
  out[16..20].copy_from_slice(&crc.to_le_bytes());
  out
}

/// Decodes and validates a 20-byte region header, returning its monotonic generation.
#[must_use]
pub fn decode_region_hdr(raw: &[u8]) -> Option<u64> {
  if raw.len() != REGION_HDR_LEN || raw[0..4] != REGION_MAGIC {
    return None;
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != REGION_VER {
    return None;
  }
  let expected = u32::from_le_bytes([raw[16], raw[17], raw[18], raw[19]]);
  if crc32(&raw[0..16]) != expected {
    return None;
  }
  Some(u64::from_le_bytes([
    raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
  ]))
}

/// Parsed metadata for one `ACCH` v1 frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryHdr {
  pub key_len: u32,
  pub val_len: u32,
  pub val_crc: u32,
}

impl EntryHdr {
  /// Total byte length including header, key, and value.
  #[inline]
  #[must_use]
  pub fn frame_len(self) -> Option<u64> {
    (ENTRY_HDR_LEN as u64)
      .checked_add(u64::from(self.key_len))?
      .checked_add(u64::from(self.val_len))
  }
}

/// Appends one cache entry frame (`header + key + value`) into `dst`, returning its byte length.
pub fn encode_entry_into(key: &[u8], val: &[u8], dst: &mut Vec<u8>) -> Option<usize> {
  let key_len = u32::try_from(key.len()).ok()?;
  let val_len = u32::try_from(val.len()).ok()?;
  let frame_len = ENTRY_HDR_LEN
    .checked_add(key.len())?
    .checked_add(val.len())?;
  let val_crc = crc32(val);
  let start = dst.len();
  dst.reserve(frame_len);
  dst.extend_from_slice(&ENTRY_MAGIC);
  dst.extend_from_slice(&ENTRY_VER.to_le_bytes());
  dst.extend_from_slice(&0_u16.to_le_bytes());
  dst.extend_from_slice(&key_len.to_le_bytes());
  dst.extend_from_slice(&val_len.to_le_bytes());
  dst.extend_from_slice(&val_crc.to_le_bytes());
  let hdr_crc = crc32(&dst[start..start + 20]);
  dst.extend_from_slice(&hdr_crc.to_le_bytes());
  dst.extend_from_slice(key);
  dst.extend_from_slice(val);
  Some(frame_len)
}

/// Decodes and validates a 24-byte entry frame header.
#[must_use]
pub fn decode_entry_hdr(raw: &[u8]) -> Option<EntryHdr> {
  if raw.len() != ENTRY_HDR_LEN || raw[0..4] != ENTRY_MAGIC {
    return None;
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != ENTRY_VER {
    return None;
  }
  let expected_hdr = u32::from_le_bytes([raw[20], raw[21], raw[22], raw[23]]);
  if crc32(&raw[0..20]) != expected_hdr {
    return None;
  }
  Some(EntryHdr {
    key_len: u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]),
    val_len: u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]),
    val_crc: u32::from_le_bytes([raw[16], raw[17], raw[18], raw[19]]),
  })
}
