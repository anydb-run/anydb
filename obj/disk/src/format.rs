//! Explicit versioned on-disk object and fence record formats.

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, ObjResult};
use crc32fast::Hasher as Crc32;
use ihash::hash64;

/// Magic prefix identifying an `anydb_obj_disk` object file.
pub const OBJ_MAGIC: [u8; 4] = *b"AOBJ";

/// Current on-disk object format version.
pub const OBJ_VERSION: u16 = 1;

/// Default block size for per-block CRC32C checksums (64 KiB).
pub const DEFAULT_BLOCK_BYTE: u32 = 64 * 1024;

/// Fixed byte length of the object header before key and block CRC table.
pub const OBJ_HEADER_LEN: usize = 48;

/// Magic prefix identifying a persisted epoch-fence file.
pub const FENCE_MAGIC: [u8; 4] = *b"AFEN";

/// Fixed byte length of a persisted epoch-fence record.
pub const FENCE_RECORD_LEN: usize = 20;

/// Parsed fixed-size header of an on-disk object file.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RawHeader {
  pub(crate) block_byte: u32,
  pub(crate) epoch: Epoch,
  pub(crate) payload_len: u64,
  pub(crate) etag: u64,
  pub(crate) payload_crc: u32,
  pub(crate) key_len: u32,
  pub(crate) block_cnt: u32,
}

impl RawHeader {
  pub(crate) fn payload_off(self) -> u64 {
    OBJ_HEADER_LEN as u64 + u64::from(self.key_len) + u64::from(self.block_cnt) * 4
  }

  pub(crate) fn crc_table_off(self) -> u64 {
    OBJ_HEADER_LEN as u64 + u64::from(self.key_len)
  }

  pub(crate) fn into_meta(self, key: ObjKey) -> ObjMeta {
    ObjMeta {
      key,
      size_byte: self.payload_len,
      etag: self.etag,
      crc32c: self.payload_crc,
      epoch: self.epoch,
      version: self.epoch.0,
    }
  }
}

/// Computes CRC32C/CRC32 over a byte slice.
#[inline]
pub(crate) fn crc32(data: &[u8]) -> u32 {
  let mut h = Crc32::new();
  h.update(data);
  h.finalize()
}

/// Encodes a complete object file (header + key + block CRC table + payload).
pub(crate) fn encode_object(
  key: &ObjKey,
  data: &[u8],
  epoch: Epoch,
  block_byte: u32,
) -> (Vec<u8>, ObjMeta) {
  let key_bytes = key.as_str().as_bytes();
  let blk = block_byte as usize;
  let block_cnt = if data.is_empty() {
    0
  } else {
    data.len().div_ceil(blk)
  };
  let payload_crc = crc32(data);
  let etag = hash64(data) ^ epoch.0;
  let header_bytes_len = OBJ_HEADER_LEN + key_bytes.len() + block_cnt * 4;
  let mut out = Vec::with_capacity(header_bytes_len + data.len());

  out.extend_from_slice(&OBJ_MAGIC);
  out.extend_from_slice(&OBJ_VERSION.to_le_bytes());
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&block_byte.to_le_bytes());
  out.extend_from_slice(&epoch.0.to_le_bytes());
  out.extend_from_slice(&(data.len() as u64).to_le_bytes());
  out.extend_from_slice(&etag.to_le_bytes());
  out.extend_from_slice(&payload_crc.to_le_bytes());
  out.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
  let header_crc = crc32(&out[..44]);
  out.extend_from_slice(&header_crc.to_le_bytes());

  out.extend_from_slice(key_bytes);
  for chunk in data.chunks(blk) {
    out.extend_from_slice(&crc32(chunk).to_le_bytes());
  }
  out.extend_from_slice(data);

  let meta = ObjMeta {
    key: key.clone(),
    size_byte: data.len() as u64,
    etag,
    crc32c: payload_crc,
    epoch,
    version: epoch.0,
  };
  (out, meta)
}

/// Decodes and checksum-verifies the fixed 48-byte object header.
pub(crate) fn decode_header(buf: &[u8]) -> ObjResult<RawHeader> {
  if buf.len() < OBJ_HEADER_LEN {
    return Err(ObjErr::Corrupt {
      expected: OBJ_HEADER_LEN as u32,
      actual: buf.len() as u32,
    });
  }
  if buf[0..4] != OBJ_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(OBJ_MAGIC),
      actual: u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]),
    });
  }
  let version = u16::from_le_bytes([buf[4], buf[5]]);
  if version != OBJ_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(OBJ_VERSION),
      actual: u32::from(version),
    });
  }
  let expected_crc = u32::from_le_bytes([buf[44], buf[45], buf[46], buf[47]]);
  let actual_crc = crc32(&buf[..44]);
  if actual_crc != expected_crc {
    return Err(ObjErr::Corrupt {
      expected: expected_crc,
      actual: actual_crc,
    });
  }
  let block_byte = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
  if block_byte == 0 {
    return Err(ObjErr::Corrupt {
      expected: DEFAULT_BLOCK_BYTE,
      actual: 0,
    });
  }
  Ok(RawHeader {
    block_byte,
    epoch: Epoch(u64::from_le_bytes([
      buf[12], buf[13], buf[14], buf[15], buf[16], buf[17], buf[18], buf[19],
    ])),
    payload_len: u64::from_le_bytes([
      buf[20], buf[21], buf[22], buf[23], buf[24], buf[25], buf[26], buf[27],
    ]),
    etag: u64::from_le_bytes([
      buf[28], buf[29], buf[30], buf[31], buf[32], buf[33], buf[34], buf[35],
    ]),
    payload_crc: u32::from_le_bytes([buf[36], buf[37], buf[38], buf[39]]),
    key_len: u32::from_le_bytes([buf[40], buf[41], buf[42], buf[43]]),
    block_cnt: {
      let payload_len = u64::from_le_bytes([
        buf[20], buf[21], buf[22], buf[23], buf[24], buf[25], buf[26], buf[27],
      ]);
      if payload_len == 0 {
        0
      } else {
        payload_len.div_ceil(u64::from(block_byte)) as u32
      }
    },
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
