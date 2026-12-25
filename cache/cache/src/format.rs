//! Explicit v2 region header (`ACRG`), aligned batch framing (`ACCB`/`ACCT`),
//! and single-CRC32C entry framing (`ACCH`) binding `(region_id, epoch, key, val)`.

use crc32c_simd::{crc32c, crc32c_append};

/// Four-byte magic identifying a v2 region file header.
pub const REGION_MAGIC: [u8; 4] = *b"ACRG";
/// Current region header format version.
pub const REGION_VER: u16 = 2;
/// Byte length of an encoded v2 region header inside dedicated sector 0.
pub const REGION_HDR_LEN: usize = 40;

/// Four-byte magic identifying a 4 KiB-aligned batch header.
pub const BATCH_MAGIC: [u8; 4] = *b"ACCB";
/// Four-byte magic identifying a batch commit trailer.
pub const BATCH_TAIL_MAGIC: [u8; 4] = *b"ACCT";
/// Current batch format version.
pub const BATCH_VER: u16 = 2;
/// Byte length of an encoded batch header (`40` bytes).
pub const BATCH_HDR_LEN: usize = 40;
/// Byte length of an encoded batch commit trailer (`24` bytes).
pub const BATCH_TAIL_LEN: usize = 24;

/// Four-byte magic identifying a v2 entry frame header.
pub const ENTRY_MAGIC: [u8; 4] = *b"ACCH";
/// Current entry frame format version.
pub const ENTRY_VER: u16 = 2;
/// Entry frame flag for a regular non-empty key/value data record (`key_len > 0 && val_len > 0`).
pub const ENTRY_FLAG_DATA: u16 = 0;
/// Entry frame flag for a zero-payload logical delete tombstone (`key_len > 0 && val_len == 0`).
pub const ENTRY_FLAG_TOMBSTONE: u16 = 1;
/// Byte length of an encoded v2 entry header (`32` bytes).
pub const ENTRY_HDR_LEN: usize = 32;

/// Computes a hardware-accelerated CRC32C checksum.
#[inline]
#[must_use]
pub fn crc32(data: &[u8]) -> u32 {
  crc32c(data)
}

/// Decoded metadata for a v2 `ACRG` sector-0 superblock.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegionHdr {
  pub magic: [u8; 4],
  pub ver: u16,
  pub pad: u16,
  pub region_id: u32,
  pub align: u32,
  pub epoch: u64,
  pub region_byte: u64,
  pub reserved: u32,
  pub hdr_crc: u32,
}

/// Encodes a v2 `ACRG` region header into the leading `REGION_HDR_LEN` bytes of sector 0.
pub fn encode_region_sector(
  region_id: u32,
  align: u32,
  epoch: u64,
  region_byte: u64,
  sector_dst: &mut [u8],
) {
  sector_dst.fill(0);
  sector_dst[0..4].copy_from_slice(&REGION_MAGIC);
  sector_dst[4..6].copy_from_slice(&REGION_VER.to_le_bytes());
  sector_dst[6..8].copy_from_slice(&0_u16.to_le_bytes());
  sector_dst[8..12].copy_from_slice(&region_id.to_le_bytes());
  sector_dst[12..16].copy_from_slice(&align.to_le_bytes());
  sector_dst[16..24].copy_from_slice(&epoch.to_le_bytes());
  sector_dst[24..32].copy_from_slice(&region_byte.to_le_bytes());
  sector_dst[32..36].copy_from_slice(&0_u32.to_le_bytes());
  let crc = crc32(&sector_dst[0..36]);
  sector_dst[36..40].copy_from_slice(&crc.to_le_bytes());
}

/// Decodes and validates a full sector-0 buffer against expected region geometry.
#[must_use]
pub fn decode_region_sector(
  sector: &[u8],
  expected_region_id: u32,
  expected_align: u32,
  expected_region_byte: u64,
) -> Option<RegionHdr> {
  if sector.len() < REGION_HDR_LEN || sector[0..4] != REGION_MAGIC {
    return None;
  }
  let ver = u16::from_le_bytes([sector[4], sector[5]]);
  let pad = u16::from_le_bytes([sector[6], sector[7]]);
  let region_id = u32::from_le_bytes([sector[8], sector[9], sector[10], sector[11]]);
  let align = u32::from_le_bytes([sector[12], sector[13], sector[14], sector[15]]);
  let epoch = u64::from_le_bytes([
    sector[16], sector[17], sector[18], sector[19], sector[20], sector[21], sector[22], sector[23],
  ]);
  let region_byte = u64::from_le_bytes([
    sector[24], sector[25], sector[26], sector[27], sector[28], sector[29], sector[30], sector[31],
  ]);
  let reserved = u32::from_le_bytes([sector[32], sector[33], sector[34], sector[35]]);
  let hdr_crc = u32::from_le_bytes([sector[36], sector[37], sector[38], sector[39]]);

  if ver != REGION_VER
    || pad != 0
    || reserved != 0
    || epoch == 0
    || region_id != expected_region_id
    || align != expected_align
    || region_byte != expected_region_byte
    || crc32(&sector[0..36]) != hdr_crc
    || !sector[REGION_HDR_LEN..].iter().all(|&b| b == 0)
  {
    return None;
  }
  Some(RegionHdr {
    magic: REGION_MAGIC,
    ver,
    pad,
    region_id,
    align,
    epoch,
    region_byte,
    reserved,
    hdr_crc,
  })
}

/// Metadata header at offset `0..40` of every aligned data batch.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchHdr {
  pub magic: [u8; 4],
  pub ver: u16,
  pub pad: u16,
  pub region_id: u32,
  pub entry_cnt: u32,
  pub epoch: u64,
  pub prev_batch_crc: u32,
  pub payload_len: u32,
  pub batch_crc: u32,
  pub hdr_crc: u32,
}

/// Encodes `BatchHdr` into `batch[0..BATCH_HDR_LEN]` and `BatchTail` right after `payload_len`,
/// returning `batch_crc`.
pub fn seal_batch(
  batch: &mut [u8],
  region_id: u32,
  epoch: u64,
  prev_batch_crc: u32,
  entry_cnt: u32,
  payload_len: u32,
) -> u32 {
  let plen = payload_len as usize;
  batch[0..4].copy_from_slice(&BATCH_MAGIC);
  batch[4..6].copy_from_slice(&BATCH_VER.to_le_bytes());
  batch[6..8].copy_from_slice(&0_u16.to_le_bytes());
  batch[8..12].copy_from_slice(&region_id.to_le_bytes());
  batch[12..16].copy_from_slice(&entry_cnt.to_le_bytes());
  batch[16..24].copy_from_slice(&epoch.to_le_bytes());
  batch[24..28].copy_from_slice(&prev_batch_crc.to_le_bytes());
  batch[28..32].copy_from_slice(&payload_len.to_le_bytes());
  let batch_crc = crc32c_append(
    crc32(&batch[0..32]),
    &batch[BATCH_HDR_LEN..BATCH_HDR_LEN + plen],
  );
  batch[32..36].copy_from_slice(&batch_crc.to_le_bytes());
  let hdr_crc = crc32(&batch[0..36]);
  batch[36..40].copy_from_slice(&hdr_crc.to_le_bytes());

  let tail_off = BATCH_HDR_LEN + plen;
  let tail = &mut batch[tail_off..tail_off + BATCH_TAIL_LEN];
  tail[0..4].copy_from_slice(&BATCH_TAIL_MAGIC);
  tail[4..6].copy_from_slice(&BATCH_VER.to_le_bytes());
  tail[6..8].copy_from_slice(&0_u16.to_le_bytes());
  tail[8..12].copy_from_slice(&region_id.to_le_bytes());
  tail[12..16].copy_from_slice(&batch_crc.to_le_bytes());
  tail[16..24].copy_from_slice(&epoch.to_le_bytes());
  batch_crc
}

/// Decodes and validates a 40-byte `BatchHdr`.
#[must_use]
pub fn decode_batch_hdr(raw: &[u8]) -> Option<BatchHdr> {
  if raw.len() < BATCH_HDR_LEN || raw[0..4] != BATCH_MAGIC {
    return None;
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  let pad = u16::from_le_bytes([raw[6], raw[7]]);
  let region_id = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
  let entry_cnt = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]);
  let epoch = u64::from_le_bytes([
    raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
  ]);
  let prev_batch_crc = u32::from_le_bytes([raw[24], raw[25], raw[26], raw[27]]);
  let payload_len = u32::from_le_bytes([raw[28], raw[29], raw[30], raw[31]]);
  let batch_crc = u32::from_le_bytes([raw[32], raw[33], raw[34], raw[35]]);
  let hdr_crc = u32::from_le_bytes([raw[36], raw[37], raw[38], raw[39]]);

  if ver != BATCH_VER || pad != 0 || epoch == 0 || crc32(&raw[0..36]) != hdr_crc {
    return None;
  }
  Some(BatchHdr {
    magic: BATCH_MAGIC,
    ver,
    pad,
    region_id,
    entry_cnt,
    epoch,
    prev_batch_crc,
    payload_len,
    batch_crc,
    hdr_crc,
  })
}

/// Validates a 24-byte `BatchTail` commit trailer against `hdr`.
#[must_use]
pub fn validate_batch_tail(raw: &[u8], hdr: &BatchHdr) -> bool {
  if raw.len() != BATCH_TAIL_LEN || raw[0..4] != BATCH_TAIL_MAGIC {
    return false;
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  let pad = u16::from_le_bytes([raw[6], raw[7]]);
  let region_id = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
  let batch_crc = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]);
  let epoch = u64::from_le_bytes([
    raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
  ]);
  ver == BATCH_VER
    && pad == 0
    && region_id == hdr.region_id
    && batch_crc == hdr.batch_crc
    && epoch == hdr.epoch
}

/// Verifies `batch_crc` across `BatchHdr[0..32]` + `payload[0..payload_len]`.
#[inline]
#[must_use]
pub fn verify_batch_crc(batch: &[u8], hdr: &BatchHdr) -> bool {
  let plen = hdr.payload_len as usize;
  let Some(payload) = batch.get(BATCH_HDR_LEN..BATCH_HDR_LEN + plen) else {
    return false;
  };
  crc32c_append(crc32(&batch[0..32]), payload) == hdr.batch_crc
}

/// Parsed metadata for one `ACCH` v2 frame.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryHdr {
  pub magic: [u8; 4],
  pub ver: u16,
  pub flags: u16,
  pub region_id: u32,
  pub key_len: u32,
  pub epoch: u64,
  pub val_len: u32,
  pub frame_crc: u32,
}

impl EntryHdr {
  /// Total byte length including header, key, and value.
  #[inline]
  #[must_use]
  pub fn frame_len(self) -> Option<usize> {
    ENTRY_HDR_LEN
      .checked_add(self.key_len as usize)?
      .checked_add(self.val_len as usize)
  }

  /// Returns `true` when this frame represents a logical delete tombstone.
  #[inline]
  #[must_use]
  pub const fn is_tombstone(self) -> bool {
    self.flags == ENTRY_FLAG_TOMBSTONE
  }
}

pub(crate) fn encode_entry_to_slice(
  region_id: u32,
  epoch: u64,
  key: &[u8],
  val: &[u8],
  dst: &mut [u8],
) -> Option<usize> {
  if key.is_empty() || val.is_empty() {
    return None;
  }
  let key_len = u32::try_from(key.len()).ok()?;
  let val_len = u32::try_from(val.len()).ok()?;
  let frame_len = ENTRY_HDR_LEN
    .checked_add(key.len())?
    .checked_add(val.len())?;
  let dst = dst.get_mut(..frame_len)?;
  dst[0..4].copy_from_slice(&ENTRY_MAGIC);
  dst[4..6].copy_from_slice(&ENTRY_VER.to_le_bytes());
  dst[6..8].copy_from_slice(&ENTRY_FLAG_DATA.to_le_bytes());
  dst[8..12].copy_from_slice(&region_id.to_le_bytes());
  dst[12..16].copy_from_slice(&key_len.to_le_bytes());
  dst[16..24].copy_from_slice(&epoch.to_le_bytes());
  dst[24..28].copy_from_slice(&val_len.to_le_bytes());
  let crc = crc32c_append(crc32c_append(crc32(&dst[0..28]), key), val);
  dst[28..32].copy_from_slice(&crc.to_le_bytes());
  let k_end = ENTRY_HDR_LEN + key.len();
  dst[ENTRY_HDR_LEN..k_end].copy_from_slice(key);
  dst[k_end..frame_len].copy_from_slice(val);
  Some(frame_len)
}

fn encode_entry_with_flags(
  region_id: u32,
  epoch: u64,
  flags: u16,
  key: &[u8],
  val: &[u8],
  dst: &mut Vec<u8>,
) -> Option<usize> {
  let valid_payload = (flags == ENTRY_FLAG_DATA && !val.is_empty())
    || (flags == ENTRY_FLAG_TOMBSTONE && val.is_empty());
  if key.is_empty() || !valid_payload {
    return None;
  }
  let key_len = u32::try_from(key.len()).ok()?;
  let val_len = u32::try_from(val.len()).ok()?;
  let frame_len = ENTRY_HDR_LEN
    .checked_add(key.len())?
    .checked_add(val.len())?;
  let start = dst.len();
  dst.reserve(frame_len);
  dst.extend_from_slice(&ENTRY_MAGIC);
  dst.extend_from_slice(&ENTRY_VER.to_le_bytes());
  dst.extend_from_slice(&flags.to_le_bytes());
  dst.extend_from_slice(&region_id.to_le_bytes());
  dst.extend_from_slice(&key_len.to_le_bytes());
  dst.extend_from_slice(&epoch.to_le_bytes());
  dst.extend_from_slice(&val_len.to_le_bytes());
  let crc = crc32c_append(crc32c_append(crc32(&dst[start..start + 28]), key), val);
  dst.extend_from_slice(&crc.to_le_bytes());
  dst.extend_from_slice(key);
  dst.extend_from_slice(val);
  Some(frame_len)
}

/// Appends one v2 cache entry frame (`EntryHdr + key + value`) with single `crc32c_simd`
/// covering `header[0..28] + key + value` into `dst`, returning total byte length.
pub fn encode_entry_into(
  region_id: u32,
  epoch: u64,
  key: &[u8],
  val: &[u8],
  dst: &mut Vec<u8>,
) -> Option<usize> {
  encode_entry_with_flags(region_id, epoch, ENTRY_FLAG_DATA, key, val, dst)
}

/// Appends one v2 zero-payload tombstone frame (`EntryHdr + key`) into `dst`.
pub fn encode_tombstone_into(
  region_id: u32,
  epoch: u64,
  key: &[u8],
  dst: &mut Vec<u8>,
) -> Option<usize> {
  encode_entry_with_flags(region_id, epoch, ENTRY_FLAG_TOMBSTONE, key, &[], dst)
}

/// Decodes and validates a 32-byte `ACCH` v2 entry frame header.
#[must_use]
pub fn decode_entry_hdr(raw: &[u8]) -> Option<EntryHdr> {
  if raw.len() < ENTRY_HDR_LEN || raw[0..4] != ENTRY_MAGIC {
    return None;
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  let flags = u16::from_le_bytes([raw[6], raw[7]]);
  let region_id = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
  let key_len = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]);
  let epoch = u64::from_le_bytes([
    raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
  ]);
  let val_len = u32::from_le_bytes([raw[24], raw[25], raw[26], raw[27]]);
  let frame_crc = u32::from_le_bytes([raw[28], raw[29], raw[30], raw[31]]);
  let valid_flags =
    (flags == ENTRY_FLAG_DATA && val_len > 0) || (flags == ENTRY_FLAG_TOMBSTONE && val_len == 0);
  if ver != ENTRY_VER || !valid_flags || epoch == 0 || key_len == 0 {
    return None;
  }
  Some(EntryHdr {
    magic: ENTRY_MAGIC,
    ver,
    flags,
    region_id,
    key_len,
    epoch,
    val_len,
    frame_crc,
  })
}

/// Result of verifying a point-read `ACCH` v2 entry frame.
pub enum EntryVerify<'a> {
  /// Checksum, generation, and exact key all matched.
  Hit(&'a [u8]),
  /// Frame checksum passed but full key differed (64-bit hash collision).
  KeyMismatch,
  /// Header, generation binding, frame length, or CRC32C failed.
  Corrupt,
}

/// Verifies a full `ACCH` v2 data entry frame against `(region_id, epoch, expected_key)`.
#[must_use]
pub fn verify_entry_frame<'a>(
  frame: &'a [u8],
  expected_region_id: u32,
  expected_epoch: u64,
  expected_key: &[u8],
) -> EntryVerify<'a> {
  let Some(hdr) = decode_entry_hdr(frame) else {
    return EntryVerify::Corrupt;
  };
  if hdr.region_id != expected_region_id || hdr.epoch != expected_epoch || hdr.is_tombstone() {
    return EntryVerify::Corrupt;
  }
  let Some(total) = hdr.frame_len() else {
    return EntryVerify::Corrupt;
  };
  if frame.len() != total {
    return EntryVerify::Corrupt;
  }
  let actual = crc32c_append(crc32(&frame[..28]), &frame[ENTRY_HDR_LEN..]);
  if actual != hdr.frame_crc {
    return EntryVerify::Corrupt;
  }
  let k_end = ENTRY_HDR_LEN + hdr.key_len as usize;
  if &frame[ENTRY_HDR_LEN..k_end] != expected_key {
    return EntryVerify::KeyMismatch;
  }
  EntryVerify::Hit(&frame[k_end..])
}
