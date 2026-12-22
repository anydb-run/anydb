//! Explicit versioned tail-footer on-disk object, fence, and version record formats.
//!
//! Layout (`OBJ_VERSION = 2`):
//! - `[0 .. payload_len)`: payload bytes starting at offset 0 (exact unpadded length)
//! - `[payload_len .. aligned_tail_off)`: zero-padding to `SECTOR_ALIGN` (4 KiB)
//! - `[aligned_tail_off .. aligned_tail_off + key_len)`: UTF-8 key bytes
//! - `[crc_table_off .. crc_table_off + block_cnt * 4)`: per-block CRC32 table (LE)
//! - `[file_len - OBJ_FOOTER_LEN .. file_len)`: fixed 56-byte checksummed footer

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, ObjResult};
use crc32fast::Hasher as Crc32;
use ihash::hash64;

/// Magic prefix/suffix identifying an `anydb_obj_disk` object file.
pub const OBJ_MAGIC: [u8; 4] = *b"AOBJ";

/// Current on-disk object format version (tail-footer layout, payload at offset 0).
pub const OBJ_VERSION: u16 = 2;

/// Sector alignment boundary separating unpadded payload from tail metadata.
pub const SECTOR_ALIGN: u64 = 4096;

/// Default block size for per-block CRC32 checksums (64 KiB).
pub const DEFAULT_BLOCK_BYTE: u32 = 64 * 1024;

/// Fixed byte length of the tail footer.
pub const OBJ_FOOTER_LEN: usize = 56;

/// Magic prefix identifying a persisted epoch-fence record.
pub const FENCE_MAGIC: [u8; 4] = *b"AFEN";

/// Fixed byte length of a persisted epoch-fence record.
pub const FENCE_RECORD_LEN: usize = 20;

/// Magic prefix identifying the persisted monotonic version counter record.
pub const VERSION_MAGIC: [u8; 4] = *b"AVER";

/// Fixed byte length of a persisted monotonic version counter record.
pub const VERSION_RECORD_LEN: usize = 16;

/// Parsed fixed-size footer of an on-disk object file.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RawFooter {
  pub(crate) block_byte: u32,
  pub(crate) epoch: Epoch,
  pub(crate) version: u64,
  pub(crate) payload_len: u64,
  pub(crate) etag: u64,
  pub(crate) payload_crc: u32,
  pub(crate) key_len: u32,
  pub(crate) block_cnt: u32,
}

impl RawFooter {
  /// Payload always starts at byte offset 0.
  #[inline]
  pub(crate) const fn payload_off(self) -> u64 {
    0
  }

  /// Byte offset where tail metadata (key + block CRCs + footer) starts.
  #[inline]
  pub(crate) const fn aligned_tail_off(self) -> u64 {
    if self.payload_len == 0 {
      0
    } else {
      self.payload_len.next_multiple_of(SECTOR_ALIGN)
    }
  }

  #[inline]
  pub(crate) const fn key_off(self) -> u64 {
    self.aligned_tail_off()
  }

  #[inline]
  pub(crate) fn crc_table_off(self) -> u64 {
    self.aligned_tail_off() + u64::from(self.key_len)
  }

  pub(crate) fn expected_file_len(self) -> Option<u64> {
    let crc_len = u64::from(self.block_cnt).checked_mul(4)?;
    self
      .aligned_tail_off()
      .checked_add(u64::from(self.key_len))?
      .checked_add(crc_len)?
      .checked_add(OBJ_FOOTER_LEN as u64)
  }

  pub(crate) fn into_meta(self, key: ObjKey) -> ObjMeta {
    ObjMeta {
      key,
      size_byte: self.payload_len,
      etag: self.etag,
      crc32c: self.payload_crc,
      epoch: self.epoch,
      version: self.version,
    }
  }
}

/// Computes CRC32 over a byte slice.
#[inline]
pub(crate) fn crc32(data: &[u8]) -> u32 {
  let mut h = Crc32::new();
  h.update(data);
  h.finalize()
}

fn footer_checksum(buf: &[u8; OBJ_FOOTER_LEN]) -> u32 {
  let mut h = Crc32::new();
  h.update(&buf[0..44]);
  h.update(&buf[48..52]);
  h.finalize()
}

/// Encodes a complete object file with payload at offset 0 and checksummed tail footer.
pub(crate) fn encode_object(
  key: &ObjKey,
  data: &[u8],
  epoch: Epoch,
  version: u64,
  block_byte: u32,
) -> (Vec<u8>, ObjMeta) {
  let key_bytes = key.as_str().as_bytes();
  let blk = block_byte as usize;
  let block_cnt = if data.is_empty() {
    0
  } else {
    data.len().div_ceil(blk)
  };
  let payload_len = data.len() as u64;
  let aligned_tail_off = if payload_len == 0 {
    0
  } else {
    payload_len.next_multiple_of(SECTOR_ALIGN)
  };
  let pad_len = (aligned_tail_off - payload_len) as usize;
  let total_len = aligned_tail_off as usize + key_bytes.len() + block_cnt * 4 + OBJ_FOOTER_LEN;

  let payload_crc = crc32(data);
  let etag = hash64(data) ^ version;

  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(data);
  if pad_len > 0 {
    out.resize(out.len() + pad_len, 0);
  }
  out.extend_from_slice(key_bytes);
  for chunk in data.chunks(blk) {
    out.extend_from_slice(&crc32(chunk).to_le_bytes());
  }

  let mut footer = [0_u8; OBJ_FOOTER_LEN];
  footer[0..4].copy_from_slice(&block_byte.to_le_bytes());
  footer[4..12].copy_from_slice(&epoch.0.to_le_bytes());
  footer[12..20].copy_from_slice(&version.to_le_bytes());
  footer[20..28].copy_from_slice(&payload_len.to_le_bytes());
  footer[28..36].copy_from_slice(&etag.to_le_bytes());
  footer[36..40].copy_from_slice(&payload_crc.to_le_bytes());
  footer[40..44].copy_from_slice(&(key_bytes.len() as u32).to_le_bytes());
  footer[48..50].copy_from_slice(&OBJ_VERSION.to_le_bytes());
  footer[50..52].copy_from_slice(&0_u16.to_le_bytes());
  footer[52..56].copy_from_slice(&OBJ_MAGIC);
  let f_crc = footer_checksum(&footer);
  footer[44..48].copy_from_slice(&f_crc.to_le_bytes());
  out.extend_from_slice(&footer);

  let meta = ObjMeta {
    key: key.clone(),
    size_byte: payload_len,
    etag,
    crc32c: payload_crc,
    epoch,
    version,
  };
  (out, meta)
}

/// Decodes and checksum-verifies the fixed 56-byte object tail footer.
pub(crate) fn decode_footer(buf: &[u8]) -> ObjResult<RawFooter> {
  if buf.len() != OBJ_FOOTER_LEN {
    return Err(ObjErr::Corrupt {
      expected: OBJ_FOOTER_LEN as u32,
      actual: buf.len() as u32,
    });
  }
  let mut raw = [0_u8; OBJ_FOOTER_LEN];
  raw.copy_from_slice(buf);
  if raw[52..56] != OBJ_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(OBJ_MAGIC),
      actual: u32::from_le_bytes([raw[52], raw[53], raw[54], raw[55]]),
    });
  }
  let version_tag = u16::from_le_bytes([raw[48], raw[49]]);
  if version_tag != OBJ_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(OBJ_VERSION),
      actual: u32::from(version_tag),
    });
  }
  let expected_crc = u32::from_le_bytes([raw[44], raw[45], raw[46], raw[47]]);
  let actual_crc = footer_checksum(&raw);
  if actual_crc != expected_crc {
    return Err(ObjErr::Corrupt {
      expected: expected_crc,
      actual: actual_crc,
    });
  }
  let block_byte = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
  if block_byte == 0 {
    return Err(ObjErr::Corrupt {
      expected: DEFAULT_BLOCK_BYTE,
      actual: 0,
    });
  }
  let payload_len = u64::from_le_bytes([
    raw[20], raw[21], raw[22], raw[23], raw[24], raw[25], raw[26], raw[27],
  ]);
  let block_cnt = if payload_len == 0 {
    0
  } else {
    u32::try_from(payload_len.div_ceil(u64::from(block_byte))).map_err(|_| ObjErr::Corrupt {
      expected: u32::MAX,
      actual: 0,
    })?
  };
  Ok(RawFooter {
    block_byte,
    epoch: Epoch(u64::from_le_bytes([
      raw[4], raw[5], raw[6], raw[7], raw[8], raw[9], raw[10], raw[11],
    ])),
    version: u64::from_le_bytes([
      raw[12], raw[13], raw[14], raw[15], raw[16], raw[17], raw[18], raw[19],
    ]),
    payload_len,
    etag: u64::from_le_bytes([
      raw[28], raw[29], raw[30], raw[31], raw[32], raw[33], raw[34], raw[35],
    ]),
    payload_crc: u32::from_le_bytes([raw[36], raw[37], raw[38], raw[39]]),
    key_len: u32::from_le_bytes([raw[40], raw[41], raw[42], raw[43]]),
    block_cnt,
  })
}

/// Encodes one epoch-fence record.
pub(crate) fn encode_fence(epoch: Epoch) -> [u8; FENCE_RECORD_LEN] {
  let mut buf = [0_u8; FENCE_RECORD_LEN];
  buf[0..4].copy_from_slice(&FENCE_MAGIC);
  buf[4..8].copy_from_slice(&u32::from(OBJ_VERSION).to_le_bytes());
  buf[8..16].copy_from_slice(&epoch.0.to_le_bytes());
  let crc = crc32(&buf[..16]);
  buf[16..20].copy_from_slice(&crc.to_le_bytes());
  buf
}

/// Decodes and checksum-verifies one epoch-fence record.
pub(crate) fn decode_fence(buf: &[u8]) -> ObjResult<Epoch> {
  if buf.len() != FENCE_RECORD_LEN || buf[0..4] != FENCE_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: FENCE_RECORD_LEN as u32,
      actual: buf.len() as u32,
    });
  }
  let expected_crc = u32::from_le_bytes([buf[16], buf[17], buf[18], buf[19]]);
  let actual_crc = crc32(&buf[..16]);
  if actual_crc != expected_crc {
    return Err(ObjErr::Corrupt {
      expected: expected_crc,
      actual: actual_crc,
    });
  }
  Ok(Epoch(u64::from_le_bytes([
    buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
  ])))
}

/// Encodes one persisted monotonic version counter record.
pub(crate) fn encode_version(version: u64) -> [u8; VERSION_RECORD_LEN] {
  let mut buf = [0_u8; VERSION_RECORD_LEN];
  buf[0..4].copy_from_slice(&VERSION_MAGIC);
  buf[4..12].copy_from_slice(&version.to_le_bytes());
  let crc = crc32(&buf[..12]);
  buf[12..16].copy_from_slice(&crc.to_le_bytes());
  buf
}

/// Decodes and checksum-verifies one monotonic version counter record.
pub(crate) fn decode_version(buf: &[u8]) -> ObjResult<u64> {
  if buf.len() != VERSION_RECORD_LEN || buf[0..4] != VERSION_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: VERSION_RECORD_LEN as u32,
      actual: buf.len() as u32,
    });
  }
  let expected_crc = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);
  let actual_crc = crc32(&buf[..12]);
  if actual_crc != expected_crc {
    return Err(ObjErr::Corrupt {
      expected: expected_crc,
      actual: actual_crc,
    });
  }
  Ok(u64::from_le_bytes([
    buf[4], buf[5], buf[6], buf[7], buf[8], buf[9], buf[10], buf[11],
  ]))
}
