//! Explicit versioned tail-footer on-disk object, fence, and version record formats.
//!
//! Layout (`OBJ_VERSION = 3`):
//! - `[0 .. payload_len)`: payload bytes starting at offset 0 (exact unpadded length)
//! - `[payload_len .. aligned_tail_off)`: zero-padding to `SECTOR_ALIGN` (4 KiB)
//! - `[aligned_tail_off .. aligned_tail_off + key_len)`: UTF-8 key bytes
//! - `[crc_table_off .. crc_table_off + block_cnt * 4)`: per-block checksum table (LE, tagged alg)
//! - `[file_len - OBJ_FOOTER_LEN .. file_len)`: fixed 56-byte CRC32C-checksummed footer

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult,
  StreamClass,
};
use anydb_spi_type::Epoch;
use ihash::hash64;

/// Magic prefix/suffix identifying an `anydb_obj_disk` object file.
pub const OBJ_MAGIC: [u8; 4] = *b"AOBJ";

/// Current on-disk object format version (tail-footer layout with explicit checksum alg tag).
pub const OBJ_VERSION: u16 = 3;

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

/// Packs compression codec, stream class, and high-entropy hint into one byte.
#[inline]
pub(crate) const fn pack_meta_flags(
  codec: CodecKind,
  stream_class: StreamClass,
  high_entropy_hint: bool,
) -> u8 {
  (codec.tag() & 0x03)
    | ((stream_class.tag() & 0x03) << 2)
    | ((if high_entropy_hint { 1 } else { 0 }) << 4)
}

/// Unpacks compression codec, stream class, and high-entropy hint from one byte.
#[inline]
pub(crate) fn unpack_meta_flags(flags: u8) -> ObjResult<(CodecKind, StreamClass, bool)> {
  if flags & 0xE0 != 0 {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(flags),
    });
  }
  let codec = CodecKind::from_tag(flags & 0x03).ok_or(ObjErr::Corrupt {
    expected: 0,
    actual: u32::from(flags),
  })?;
  let stream_class = StreamClass::from_tag((flags >> 2) & 0x03).ok_or(ObjErr::Corrupt {
    expected: 1,
    actual: u32::from(flags),
  })?;
  let high_entropy_hint = (flags & 0x10) != 0;
  Ok((codec, stream_class, high_entropy_hint))
}

/// Parsed fixed-size footer of an on-disk object file.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RawFooter {
  pub(crate) block_byte: u32,
  pub(crate) epoch: Epoch,
  pub(crate) version: u64,
  pub(crate) payload_len: u64,
  pub(crate) etag: u64,
  pub(crate) payload_checksum: Checksum,
  pub(crate) key_len: u32,
  pub(crate) block_cnt: u32,
  pub(crate) codec: CodecKind,
  pub(crate) high_entropy_hint: bool,
  pub(crate) stream_class: StreamClass,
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
      checksum: self.payload_checksum,
      epoch: self.epoch,
      version: self.version,
      codec: self.codec,
      high_entropy_hint: self.high_entropy_hint,
      stream_class: self.stream_class,
    }
  }
}

fn footer_checksum(buf: &[u8; OBJ_FOOTER_LEN]) -> u32 {
  let mut h = ChecksumHasher::new(ChecksumAlg::Crc32c);
  h.update(&buf[0..44]);
  h.update(&buf[48..52]);
  h.finalize().value
}

/// Metadata options bundled into [`encode_object`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct EncodeObjOpt {
  pub(crate) epoch: Epoch,
  pub(crate) version: u64,
  pub(crate) block_byte: u32,
  pub(crate) alg: ChecksumAlg,
  pub(crate) codec: CodecKind,
  pub(crate) high_entropy_hint: bool,
  pub(crate) stream_class: StreamClass,
}

/// Encodes a complete object file with payload at offset 0 and checksummed tail footer.
pub(crate) fn encode_object(key: &ObjKey, data: &[u8], opt: EncodeObjOpt) -> (Vec<u8>, ObjMeta) {
  let EncodeObjOpt {
    epoch,
    version,
    block_byte,
    alg,
    codec,
    high_entropy_hint,
    stream_class,
  } = opt;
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

  let payload_checksum = Checksum::compute(alg, data);
  let etag = hash64(data) ^ version;

  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(data);
  if pad_len > 0 {
    out.resize(out.len() + pad_len, 0);
  }
  out.extend_from_slice(key_bytes);
  for chunk in data.chunks(blk) {
    out.extend_from_slice(&Checksum::compute(alg, chunk).value.to_le_bytes());
  }

  let mut footer = [0_u8; OBJ_FOOTER_LEN];
  footer[0..4].copy_from_slice(&block_byte.to_le_bytes());
  footer[4..12].copy_from_slice(&epoch.0.to_le_bytes());
  footer[12..20].copy_from_slice(&version.to_le_bytes());
  footer[20..28].copy_from_slice(&payload_len.to_le_bytes());
  footer[28..36].copy_from_slice(&etag.to_le_bytes());
  footer[36..40].copy_from_slice(&payload_checksum.value.to_le_bytes());
  footer[40..44].copy_from_slice(&(key_bytes.len() as u32).to_le_bytes());
  footer[48..50].copy_from_slice(&OBJ_VERSION.to_le_bytes());
  footer[50] = alg.tag();
  footer[51] = pack_meta_flags(codec, stream_class, high_entropy_hint);
  footer[52..56].copy_from_slice(&OBJ_MAGIC);
  let f_crc = footer_checksum(&footer);
  footer[44..48].copy_from_slice(&f_crc.to_le_bytes());
  out.extend_from_slice(&footer);

  let meta = ObjMeta {
    key: key.clone(),
    size_byte: payload_len,
    etag,
    checksum: payload_checksum,
    epoch,
    version,
    codec,
    high_entropy_hint,
    stream_class,
  };
  (out, meta)
}

/// Decodes and CRC32C-verifies the fixed 56-byte object tail footer.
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
  let (codec, stream_class, high_entropy_hint) = unpack_meta_flags(raw[51])?;
  let expected_crc = u32::from_le_bytes([raw[44], raw[45], raw[46], raw[47]]);
  let actual_crc = footer_checksum(&raw);
  if actual_crc != expected_crc {
    return Err(ObjErr::Corrupt {
      expected: expected_crc,
      actual: actual_crc,
    });
  }
  let alg = ChecksumAlg::from_tag(raw[50])?;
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
  let payload_val = u32::from_le_bytes([raw[36], raw[37], raw[38], raw[39]]);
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
    payload_checksum: Checksum::new(alg, payload_val),
    key_len: u32::from_le_bytes([raw[40], raw[41], raw[42], raw[43]]),
    block_cnt,
    codec,
    high_entropy_hint,
    stream_class,
  })
}

/// Encodes one epoch-fence record protected by CRC32C.
pub(crate) fn encode_fence(epoch: Epoch) -> [u8; FENCE_RECORD_LEN] {
  let mut buf = [0_u8; FENCE_RECORD_LEN];
  buf[0..4].copy_from_slice(&FENCE_MAGIC);
  buf[4..8].copy_from_slice(&u32::from(OBJ_VERSION).to_le_bytes());
  buf[8..16].copy_from_slice(&epoch.0.to_le_bytes());
  let crc = Checksum::crc32c(&buf[..16]).value;
  buf[16..20].copy_from_slice(&crc.to_le_bytes());
  buf
}

/// Decodes and CRC32C-verifies one epoch-fence record, rejecting legacy versions.
pub(crate) fn decode_fence(buf: &[u8]) -> ObjResult<Epoch> {
  if buf.len() != FENCE_RECORD_LEN || buf[0..4] != FENCE_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: FENCE_RECORD_LEN as u32,
      actual: buf.len() as u32,
    });
  }
  let ver = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
  if ver != u32::from(OBJ_VERSION) {
    return Err(ObjErr::Corrupt {
      expected: u32::from(OBJ_VERSION),
      actual: ver,
    });
  }
  let expected_crc = u32::from_le_bytes([buf[16], buf[17], buf[18], buf[19]]);
  Checksum::new(ChecksumAlg::Crc32c, expected_crc).verify(&buf[..16])?;
  Ok(Epoch(u64::from_le_bytes([
    buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
  ])))
}
