//! Zero-copy v4 single-superblock region header (`ACRG`), separated tail index (`ACIX`),
//! aligned batch framing (`ACCB`/`ACCT`), and single-CRC32C entry framing (`ACCH`).

use core::mem::size_of;

use crc32c_simd::{crc32c, crc32c_append};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

/// Four-byte magic identifying a v4 single-superblock region file header.
pub const REGION_MAGIC: [u8; 4] = *b"ACRG";
/// Current region header format version (`ACRG` v4 unified superblock).
pub const REGION_VER: u16 = 4;
/// Byte length of an encoded v4 region header inside dedicated sector 0 (`96` bytes).
pub const REGION_HDR_LEN: usize = 96;
/// Superblock feature flag indicating bound `cluster_id`/`history_id`/`generation` fields.
pub const REGION_FLAG_HAS_IDENTITY: u16 = 1 << 0;
/// Superblock feature flag indicating small-item packed batch layout compatibility.
pub const REGION_FLAG_PACK_POOL: u16 = 1 << 1;
const REGION_KNOWN_FLAGS: u16 = REGION_FLAG_HAS_IDENTITY | REGION_FLAG_PACK_POOL;

/// Four-byte magic identifying a separated region tail index (`ACIX`).
pub const TAIL_INDEX_MAGIC: [u8; 4] = *b"ACIX";
/// Current separated tail index format version.
pub const TAIL_INDEX_VER: u16 = 1;
/// Byte length of an encoded separated tail index header (`48` bytes).
pub const TAIL_INDEX_HDR_LEN: usize = 48;
/// Byte length of one separated tail index record (`16` bytes).
pub const TAIL_INDEX_REC_LEN: usize = 16;

/// Four-byte magic identifying a 4 KiB-aligned batch header.
pub const BATCH_MAGIC: [u8; 4] = *b"ACCB";
/// Four-byte magic identifying a batch commit trailer.
pub const BATCH_TAIL_MAGIC: [u8; 4] = *b"ACCT";
/// Current batch format version.
pub const BATCH_VER: u16 = 3;
/// Byte length of an encoded batch header (`36` bytes).
pub const BATCH_HDR_LEN: usize = 36;
/// Byte length of an encoded batch commit trailer (`20` bytes).
pub const BATCH_TAIL_LEN: usize = 20;

/// Four-byte magic identifying a v3 entry frame header.
pub const ENTRY_MAGIC: [u8; 4] = *b"ACCH";
/// Current entry frame format version.
pub const ENTRY_VER: u16 = 3;
/// Entry frame flag for a regular non-empty key/value data record (`key_len > 0 && val_len > 0`).
pub const ENTRY_FLAG_DATA: u16 = 0;
/// Entry frame flag for a zero-payload logical delete tombstone (`key_len > 0 && val_len == 0`).
pub const ENTRY_FLAG_TOMBSTONE: u16 = 1;
/// Byte length of an encoded v3 entry header (`24` bytes).
pub const ENTRY_HDR_LEN: usize = 24;

const VER_SHIFT: u32 = 0;
const FLAGS_SHIFT: u32 = 4;
const RID_SHIFT: u32 = 8;
const KEY_LEN_SHIFT: u32 = 20;
const VAL_LEN_SHIFT: u32 = 42;
const NIBBLE_MASK: u64 = 0x0f;
const RID_MASK: u64 = 0x0fff;
const LEN22_MASK: u64 = (1_u64 << 22) - 1;
pub(crate) const MAX_KEY_LEN: usize = LEN22_MASK as usize;

const _: () = assert!(size_of::<RegionHdr>() == REGION_HDR_LEN);
const _: () = assert!(size_of::<TailIndexHdr>() == TAIL_INDEX_HDR_LEN);
const _: () = assert!(size_of::<TailIndexRec>() == TAIL_INDEX_REC_LEN);
const _: () = assert!(size_of::<BatchHdr>() == BATCH_HDR_LEN);
const _: () = assert!(size_of::<BatchTail>() == BATCH_TAIL_LEN);
const _: () = assert!(size_of::<EntryHdr>() == ENTRY_HDR_LEN);
const _: () = assert!(ENTRY_HDR_LEN <= 24);

/// Computes a hardware-accelerated CRC32C checksum.
#[inline]
#[must_use]
pub fn crc32(data: &[u8]) -> u32 {
  crc32c(data)
}

/// Extends an existing CRC32C accumulator over `data`.
#[inline]
#[must_use]
pub(crate) fn crc32_append(seed: u32, data: &[u8]) -> u32 {
  crc32c_append(seed, data)
}

/// Optional dataset identity embedded directly in v4 `ACRG` sector 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RegionSectorIdentity {
  pub(crate) cluster_id: [u8; 16],
  pub(crate) history_id: [u8; 16],
  pub(crate) generation: u64,
}

impl RegionSectorIdentity {
  #[inline]
  const fn is_non_zero(&self) -> bool {
    u128::from_le_bytes(self.cluster_id) != 0
      && u128::from_le_bytes(self.history_id) != 0
      && self.generation != 0
  }
}

/// Zero-copy v4 `ACRG` unified single-CRC sector-0 superblock (`96` bytes).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct RegionHdr {
  pub magic: [u8; 4],
  pub ver: U16,
  pub region_id: U16,
  pub flags: U16,
  pub incompat_flags: U16,
  pub align: U32,
  pub epoch: U64,
  pub region_byte: U64,
  pub cluster_id: [u8; 16],
  pub history_id: [u8; 16],
  pub generation: U64,
  pub reserved: [u8; 20],
  pub hdr_crc: U32,
}

/// Zero-copy separated tail index header (`48` bytes).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct TailIndexHdr {
  pub magic: [u8; 4],
  pub ver: U16,
  pub flags: U16,
  pub incompat_flags: U16,
  pub region_id: U16,
  pub entry_cnt: U32,
  pub epoch: U64,
  pub write_off: U64,
  pub last_batch_crc: U32,
  pub entries_crc: U32,
  pub reserved: U32,
  pub hdr_crc: U32,
}

/// Zero-copy separated tail index entry (`16` bytes).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct TailIndexRec {
  pub key_hash: [u8; 8],
  pub off: U32,
  pub frame_len: U32,
}

/// Encodes a v4 unified `ACRG` region header into sector 0 with one single-pass CRC32C.
#[must_use]
pub(crate) fn encode_region_sector(
  region_id: u32,
  align: u32,
  epoch: u64,
  region_byte: u64,
  dataset_id: Option<RegionSectorIdentity>,
  extra_flags: u16,
  sector_dst: &mut [u8],
) -> bool {
  let Ok(rid) = u16::try_from(region_id) else {
    return false;
  };
  if sector_dst.len() < REGION_HDR_LEN || epoch == 0 {
    return false;
  }
  let mut flags = extra_flags;
  let (cluster_id, history_id, generation) = match dataset_id {
    Some(id) => {
      if !id.is_non_zero() {
        return false;
      }
      flags |= REGION_FLAG_HAS_IDENTITY;
      (id.cluster_id, id.history_id, id.generation)
    }
    None => ([0_u8; 16], [0_u8; 16], 0),
  };
  if (flags & !REGION_KNOWN_FLAGS) != 0 {
    return false;
  }
  sector_dst.fill(0);
  let mut hdr = RegionHdr {
    magic: REGION_MAGIC,
    ver: U16::new(REGION_VER),
    region_id: U16::new(rid),
    flags: U16::new(flags),
    incompat_flags: U16::new(0),
    align: U32::new(align),
    epoch: U64::new(epoch),
    region_byte: U64::new(region_byte),
    cluster_id,
    history_id,
    generation: U64::new(generation),
    reserved: [0_u8; 20],
    hdr_crc: U32::new(0),
  };
  let crc = crc32(&hdr.as_bytes()[..REGION_HDR_LEN - 4]);
  hdr.hdr_crc = U32::new(crc);
  sector_dst[..REGION_HDR_LEN].copy_from_slice(hdr.as_bytes());
  true
}

/// Decodes and validates sector-0 v4 `RegionHdr` and trailing zero-padding in O(1).
#[must_use]
pub(crate) fn decode_region_sector(
  sector: &[u8],
  expected_region_id: u32,
  expected_align: u32,
  expected_region_byte: u64,
) -> Option<RegionHdr> {
  let raw = sector.get(..REGION_HDR_LEN)?;
  if !sector[REGION_HDR_LEN..].iter().all(|&b| b == 0) {
    return None;
  }
  let hdr = RegionHdr::ref_from_bytes(raw).ok()?;
  if hdr.magic != REGION_MAGIC
    || hdr.ver.get() != REGION_VER
    || hdr.incompat_flags.get() != 0
    || (hdr.flags.get() & !REGION_KNOWN_FLAGS) != 0
    || u32::from(hdr.region_id.get()) != expected_region_id
    || hdr.align.get() != expected_align
    || hdr.epoch.get() == 0
    || hdr.region_byte.get() != expected_region_byte
    || hdr.reserved != [0_u8; 20]
    || crc32(&raw[..REGION_HDR_LEN - 4]) != hdr.hdr_crc.get()
  {
    return None;
  }
  let has_identity = (hdr.flags.get() & REGION_FLAG_HAS_IDENTITY) != 0;
  let id_ok = if has_identity {
    RegionSectorIdentity {
      cluster_id: hdr.cluster_id,
      history_id: hdr.history_id,
      generation: hdr.generation.get(),
    }
    .is_non_zero()
  } else {
    hdr.cluster_id == [0_u8; 16] && hdr.history_id == [0_u8; 16] && hdr.generation.get() == 0
  };
  if !id_ok {
    return None;
  }
  Some(*hdr)
}

/// Zero-copy metadata header at offset `0..36` of every aligned data batch.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct BatchHdr {
  pub magic: [u8; 4],
  pub ver: U16,
  pub region_id: U16,
  pub entry_cnt: U32,
  pub epoch: U64,
  pub prev_batch_crc: U32,
  pub payload_len: U32,
  pub batch_crc: U32,
  pub hdr_crc: U32,
}

/// Zero-copy commit trailer immediately following batch payload (`20` bytes).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct BatchTail {
  pub magic: [u8; 4],
  pub ver: U16,
  pub region_id: U16,
  pub batch_crc: U32,
  pub epoch: U64,
}

fn build_batch_hdr_tail(
  rid: u16,
  epoch: u64,
  prev_batch_crc: u32,
  entry_cnt: u32,
  payload_len: u32,
  batch_crc: u32,
) -> (BatchHdr, BatchTail) {
  let mut hdr = BatchHdr {
    magic: BATCH_MAGIC,
    ver: U16::new(BATCH_VER),
    region_id: U16::new(rid),
    entry_cnt: U32::new(entry_cnt),
    epoch: U64::new(epoch),
    prev_batch_crc: U32::new(prev_batch_crc),
    payload_len: U32::new(payload_len),
    batch_crc: U32::new(batch_crc),
    hdr_crc: U32::new(0),
  };
  let hdr_crc = crc32(&hdr.as_bytes()[..BATCH_HDR_LEN - 4]);
  hdr.hdr_crc = U32::new(hdr_crc);
  let tail = BatchTail {
    magic: BATCH_TAIL_MAGIC,
    ver: U16::new(BATCH_VER),
    region_id: U16::new(rid),
    batch_crc: U32::new(batch_crc),
    epoch: U64::new(epoch),
  };
  (hdr, tail)
}

/// Computes `(BatchHdr, BatchTail, batch_crc)` for a pre-encoded `payload`, folding only
/// `BatchHdr` prefix and each entry's `frame_crc` so payload bytes are hashed once.
pub(crate) fn seal_batch_parts(
  region_id: u32,
  epoch: u64,
  prev_batch_crc: u32,
  entry_cnt: u32,
  payload: &[u8],
) -> Option<(BatchHdr, BatchTail, u32)> {
  let rid = u16::try_from(region_id).ok()?;
  let payload_len = u32::try_from(payload.len()).ok()?;
  if epoch == 0 || entry_cnt == 0 || payload.is_empty() {
    return None;
  }
  let prefix = BatchHdr {
    magic: BATCH_MAGIC,
    ver: U16::new(BATCH_VER),
    region_id: U16::new(rid),
    entry_cnt: U32::new(entry_cnt),
    epoch: U64::new(epoch),
    prev_batch_crc: U32::new(prev_batch_crc),
    payload_len: U32::new(payload_len),
    batch_crc: U32::new(0),
    hdr_crc: U32::new(0),
  };
  let mut acc = crc32(&prefix.as_bytes()[..BATCH_HDR_LEN - 8]);
  let mut cursor = 0_usize;
  let mut count = 0_u32;
  while cursor < payload.len() {
    let ehdr = decode_entry_hdr(&payload[cursor..])?;
    if ehdr.region_id() != region_id || ehdr.epoch() != epoch {
      return None;
    }
    let flen = ehdr.frame_len()?;
    let next = cursor.checked_add(flen)?;
    if next > payload.len() {
      return None;
    }
    acc = crc32c_append(acc, ehdr.frame_crc.as_bytes());
    cursor = next;
    count = count.checked_add(1)?;
  }
  if count != entry_cnt {
    return None;
  }
  let (hdr, tail) = build_batch_hdr_tail(rid, epoch, prev_batch_crc, entry_cnt, payload_len, acc);
  Some((hdr, tail, acc))
}

/// Seals a batch from already encoded entry headers without rescanning payload bytes,
/// folding `BatchHdr` prefix and each `EntryHdr::frame_crc` in a single pass.
pub(crate) fn seal_entry_hdrs(
  region_id: u32,
  epoch: u64,
  prev_batch_crc: u32,
  entry_hdrs: &[EntryHdr],
  payload_len: usize,
) -> Option<(BatchHdr, BatchTail, u32)> {
  let rid = u16::try_from(region_id).ok()?;
  let entry_cnt = u32::try_from(entry_hdrs.len()).ok()?;
  let payload_len = u32::try_from(payload_len).ok()?;
  if epoch == 0 || entry_cnt == 0 || payload_len == 0 {
    return None;
  }
  let prefix = BatchHdr {
    magic: BATCH_MAGIC,
    ver: U16::new(BATCH_VER),
    region_id: U16::new(rid),
    entry_cnt: U32::new(entry_cnt),
    epoch: U64::new(epoch),
    prev_batch_crc: U32::new(prev_batch_crc),
    payload_len: U32::new(payload_len),
    batch_crc: U32::new(0),
    hdr_crc: U32::new(0),
  };
  let mut acc = crc32(&prefix.as_bytes()[..BATCH_HDR_LEN - 8]);
  for ehdr in entry_hdrs {
    if ehdr.region_id() != region_id || ehdr.epoch() != epoch {
      return None;
    }
    acc = crc32c_append(acc, ehdr.frame_crc.as_bytes());
  }
  let (hdr, tail) = build_batch_hdr_tail(rid, epoch, prev_batch_crc, entry_cnt, payload_len, acc);
  Some((hdr, tail, acc))
}

pub(crate) struct SingleEntryParts {
  pub(crate) batch_hdr: BatchHdr,
  pub(crate) entry_hdr: EntryHdr,
  pub(crate) batch_tail: BatchTail,
  pub(crate) frame_len: usize,
  pub(crate) batch_crc: u32,
}

/// Encodes one data entry header for `(region_id, epoch, key, val)` with single-pass CRC.
pub(crate) fn encode_data_entry_hdr(
  region_id: u32,
  epoch: u64,
  key: &[u8],
  val: &[u8],
) -> Option<(EntryHdr, usize)> {
  build_entry_hdr(region_id, epoch, ENTRY_FLAG_DATA, key, val)
}

/// Computes `(BatchHdr, EntryHdr, BatchTail, frame_len, batch_crc)` for one direct entry
/// without touching destination buffers, hashing key and value exactly once.
pub(crate) fn encode_single_entry_parts(
  region_id: u32,
  epoch: u64,
  prev_batch_crc: u32,
  key: &[u8],
  val: &[u8],
) -> Option<SingleEntryParts> {
  let (entry_hdr, frame_len) = encode_data_entry_hdr(region_id, epoch, key, val)?;
  let (batch_hdr, batch_tail, batch_crc) =
    seal_entry_hdrs(region_id, epoch, prev_batch_crc, &[entry_hdr], frame_len)?;
  Some(SingleEntryParts {
    batch_hdr,
    entry_hdr,
    batch_tail,
    frame_len,
    batch_crc,
  })
}

/// Decodes and validates a 36-byte `BatchHdr`.
#[must_use]
pub fn decode_batch_hdr(raw: &[u8]) -> Option<BatchHdr> {
  let raw = raw.get(..BATCH_HDR_LEN)?;
  let hdr = BatchHdr::ref_from_bytes(raw).ok()?;
  if hdr.magic != BATCH_MAGIC
    || hdr.ver.get() != BATCH_VER
    || hdr.epoch.get() == 0
    || hdr.entry_cnt.get() == 0
    || hdr.payload_len.get() == 0
    || crc32(&raw[..BATCH_HDR_LEN - 4]) != hdr.hdr_crc.get()
  {
    return None;
  }
  Some(*hdr)
}

/// Validates a 20-byte `BatchTail` commit trailer against `hdr`.
#[must_use]
pub fn validate_batch_tail(raw: &[u8], hdr: &BatchHdr) -> bool {
  let Ok(tail) = BatchTail::ref_from_bytes(raw) else {
    return false;
  };
  tail.magic == BATCH_TAIL_MAGIC
    && tail.ver.get() == BATCH_VER
    && tail.region_id == hdr.region_id
    && tail.batch_crc == hdr.batch_crc
    && tail.epoch == hdr.epoch
}

/// Zero-copy compact header for one `ACCH` v3 entry frame (`24` bytes).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct EntryHdr {
  pub magic: [u8; 4],
  pub meta: U64,
  pub epoch: U64,
  pub frame_crc: U32,
}

#[inline]
const fn pack_entry_meta(ver: u16, flags: u16, region_id: u32, key_len: u32, val_len: u32) -> u64 {
  ((ver as u64 & NIBBLE_MASK) << VER_SHIFT)
    | ((flags as u64 & NIBBLE_MASK) << FLAGS_SHIFT)
    | ((region_id as u64 & RID_MASK) << RID_SHIFT)
    | ((key_len as u64 & LEN22_MASK) << KEY_LEN_SHIFT)
    | ((val_len as u64 & LEN22_MASK) << VAL_LEN_SHIFT)
}

impl EntryHdr {
  /// Format version encoded in the low 4 bits of `meta`.
  #[inline]
  #[must_use]
  pub const fn ver(self) -> u16 {
    ((self.meta.get() >> VER_SHIFT) & NIBBLE_MASK) as u16
  }

  /// Entry flags (`ENTRY_FLAG_DATA` or `ENTRY_FLAG_TOMBSTONE`).
  #[inline]
  #[must_use]
  pub const fn flags(self) -> u16 {
    ((self.meta.get() >> FLAGS_SHIFT) & NIBBLE_MASK) as u16
  }

  /// 12-bit region identifier bound to this frame.
  #[inline]
  #[must_use]
  pub const fn region_id(self) -> u32 {
    ((self.meta.get() >> RID_SHIFT) & RID_MASK) as u32
  }

  /// Key length in bytes (22-bit capacity).
  #[inline]
  #[must_use]
  pub const fn key_len(self) -> u32 {
    ((self.meta.get() >> KEY_LEN_SHIFT) & LEN22_MASK) as u32
  }

  /// Value length in bytes (22-bit capacity; `0` for tombstones).
  #[inline]
  #[must_use]
  pub const fn val_len(self) -> u32 {
    ((self.meta.get() >> VAL_LEN_SHIFT) & LEN22_MASK) as u32
  }

  /// 64-bit region epoch bound to this frame.
  #[inline]
  #[must_use]
  pub const fn epoch(self) -> u64 {
    self.epoch.get()
  }

  /// Stored CRC32C covering header prefix (`0..20`), key bytes, and value bytes.
  #[inline]
  #[must_use]
  pub const fn frame_crc(self) -> u32 {
    self.frame_crc.get()
  }

  /// Total byte length including header, key, and value.
  #[inline]
  #[must_use]
  pub fn frame_len(self) -> Option<usize> {
    ENTRY_HDR_LEN
      .checked_add(self.key_len() as usize)?
      .checked_add(self.val_len() as usize)
  }

  /// Returns `true` when this frame represents a logical delete tombstone.
  #[inline]
  #[must_use]
  pub const fn is_tombstone(self) -> bool {
    self.flags() == ENTRY_FLAG_TOMBSTONE
  }
}

fn build_entry_hdr(
  region_id: u32,
  epoch: u64,
  flags: u16,
  key: &[u8],
  val: &[u8],
) -> Option<(EntryHdr, usize)> {
  let valid_payload = (flags == ENTRY_FLAG_DATA && !val.is_empty())
    || (flags == ENTRY_FLAG_TOMBSTONE && val.is_empty());
  if key.is_empty()
    || !valid_payload
    || epoch == 0
    || u64::from(region_id) > RID_MASK
    || key.len() as u64 > LEN22_MASK
    || val.len() as u64 > LEN22_MASK
  {
    return None;
  }
  let frame_len = ENTRY_HDR_LEN
    .checked_add(key.len())?
    .checked_add(val.len())?;
  let meta = pack_entry_meta(
    ENTRY_VER,
    flags,
    region_id,
    key.len() as u32,
    val.len() as u32,
  );
  let mut hdr = EntryHdr {
    magic: ENTRY_MAGIC,
    meta: U64::new(meta),
    epoch: U64::new(epoch),
    frame_crc: U32::new(0),
  };
  let crc = crc32c_append(
    crc32c_append(crc32(&hdr.as_bytes()[..ENTRY_HDR_LEN - 4]), key),
    val,
  );
  hdr.frame_crc = U32::new(crc);
  Some((hdr, frame_len))
}

fn encode_entry_with_flags(
  region_id: u32,
  epoch: u64,
  flags: u16,
  key: &[u8],
  val: &[u8],
  dst: &mut Vec<u8>,
) -> Option<usize> {
  let (hdr, frame_len) = build_entry_hdr(region_id, epoch, flags, key, val)?;
  dst.reserve(frame_len);
  dst.extend_from_slice(hdr.as_bytes());
  dst.extend_from_slice(key);
  dst.extend_from_slice(val);
  Some(frame_len)
}

/// Appends one v3 cache entry frame (`EntryHdr + key + value`) with single `crc32c_simd`
/// covering `header[0..20] + key + value` into `dst`, returning total byte length.
pub fn encode_entry_into(
  region_id: u32,
  epoch: u64,
  key: &[u8],
  val: &[u8],
  dst: &mut Vec<u8>,
) -> Option<usize> {
  encode_entry_with_flags(region_id, epoch, ENTRY_FLAG_DATA, key, val, dst)
}

/// Appends one v3 zero-payload tombstone frame (`EntryHdr + key`) into `dst`.
pub fn encode_tombstone_into(
  region_id: u32,
  epoch: u64,
  key: &[u8],
  dst: &mut Vec<u8>,
) -> Option<usize> {
  encode_entry_with_flags(region_id, epoch, ENTRY_FLAG_TOMBSTONE, key, &[], dst)
}

/// Decodes and validates a 24-byte `ACCH` v3 entry frame header.
#[must_use]
pub fn decode_entry_hdr(raw: &[u8]) -> Option<EntryHdr> {
  let raw = raw.get(..ENTRY_HDR_LEN)?;
  let hdr = EntryHdr::ref_from_bytes(raw).ok()?;
  let flags = hdr.flags();
  let key_len = hdr.key_len();
  let val_len = hdr.val_len();
  let valid_flags =
    (flags == ENTRY_FLAG_DATA && val_len > 0) || (flags == ENTRY_FLAG_TOMBSTONE && val_len == 0);
  if hdr.magic != ENTRY_MAGIC
    || hdr.ver() != ENTRY_VER
    || !valid_flags
    || hdr.epoch() == 0
    || key_len == 0
  {
    return None;
  }
  Some(*hdr)
}

/// Verifies `frame_crc` across an exact-length `ACCH` v3 frame (`EntryHdr[0..20] + key + val`).
#[inline]
#[must_use]
pub fn verify_entry_crc(frame: &[u8], hdr: &EntryHdr) -> bool {
  let Some(prefix) = frame.get(..ENTRY_HDR_LEN - 4) else {
    return false;
  };
  let Some(body) = frame.get(ENTRY_HDR_LEN..) else {
    return false;
  };
  crc32c_append(crc32(prefix), body) == hdr.frame_crc()
}

/// Result of verifying a point-read `ACCH` v3 entry frame.
pub enum EntryVerify<'a> {
  /// Checksum, generation, and exact key all matched.
  Hit(&'a [u8]),
  /// Frame checksum passed but full key differed (64-bit hash collision).
  KeyMismatch,
  /// Header, generation binding, frame length, or CRC32C failed.
  Corrupt,
}

/// Verifies a full `ACCH` v3 data entry frame against `(region_id, epoch, expected_key)`.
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
  if hdr.region_id() != expected_region_id || hdr.epoch() != expected_epoch || hdr.is_tombstone() {
    return EntryVerify::Corrupt;
  }
  let Some(total) = hdr.frame_len() else {
    return EntryVerify::Corrupt;
  };
  if frame.len() != total || !verify_entry_crc(frame, &hdr) {
    return EntryVerify::Corrupt;
  }
  let k_end = ENTRY_HDR_LEN + hdr.key_len() as usize;
  if &frame[ENTRY_HDR_LEN..k_end] != expected_key {
    return EntryVerify::KeyMismatch;
  }
  EntryVerify::Hit(&frame[k_end..])
}
