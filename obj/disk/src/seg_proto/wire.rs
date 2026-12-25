//! Explicit little-endian zero-copy binary layouts and `icode` seal TLV extensions.

use anydb_spi_obj::{CodecKind, StreamClass};
use crc32c_simd::crc32c;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

use crate::seg_proto::error::SegProtoErr;

/// Leading device window inspected and reserved for dual alternating superblocks (256 KiB).
pub const SUPERBLOCK_GUARD_SIZE: usize = 256 * 1024;
/// Byte offset of Superblock Slot A (`128 KiB`).
pub const SUPERBLOCK_SLOT_A_OFFSET: u64 = 128 * 1024;
/// Byte offset of Superblock Slot B (`144 KiB`).
pub const SUPERBLOCK_SLOT_B_OFFSET: u64 = 144 * 1024;

/// Superblock and segment header format version.
pub const SEG_PROTO_VERSION: u32 = 1;
/// Frame header format version.
pub const FRAME_PROTO_VERSION: u16 = 1;

/// Magic bytes for [`Superblock`].
pub const SUPERBLOCK_MAGIC: [u8; 8] = *b"ANYDBSB1";
/// Magic bytes for [`SegmentHeader`].
pub const SEGMENT_MAGIC: [u8; 8] = *b"ANYDBSG1";
/// Magic bytes for [`FrameHeader`].
pub const FRAME_MAGIC: [u8; 4] = *b"AFRM";
/// Magic bytes for [`SealFooter`].
pub const SEAL_MAGIC: [u8; 8] = *b"ANYDBSL1";

/// Frame flag indicating a delete tombstone record.
pub const FRAME_FLAG_TOMBSTONE: u32 = 1 << 0;
/// Frame flag preserving caller/probed high-entropy status across layers.
pub const FRAME_FLAG_HIGH_ENTROPY: u32 = 1 << 1;

/// No volume shrink in progress.
pub const SHRINK_STATE_NONE: u32 = 0;
/// Volume shrink phase 1: evacuating live records from tail segments.
pub const SHRINK_STATE_EVACUATING: u32 = 1;
/// Volume shrink phase 2: issuing block discards on evacuated tail segments.
pub const SHRINK_STATE_DISCARDING: u32 = 2;

const KNOWN_SB_INCOMPAT: u32 = 0;
const KNOWN_SEG_INCOMPAT: u32 = 0;
const KNOWN_SEAL_INCOMPAT: u32 = 0;
const KNOWN_FRAME_FLAGS: u32 = FRAME_FLAG_TOMBSTONE | FRAME_FLAG_HIGH_ENTROPY;

/// Fixed 128-byte dual-slot volume superblock (`0x20000` / `0x24000`).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct Superblock {
  /// Magic signature (`ANYDBSB1`).
  pub magic: [u8; 8],
  /// Protocol version (`1`).
  pub version: U32,
  /// Monotonic sequence number used to select the newest valid alternating slot.
  pub seq: U64,
  /// Unique 128-bit volume identifier.
  pub vol_uuid: [u8; 16],
  /// Total formatted capacity in bytes.
  pub vol_bytes: U64,
  /// Uniform segment stride in bytes.
  pub seg_bytes: U64,
  /// Required I/O alignment in bytes (`4096` or `16384`).
  pub block_align: U32,
  /// Incompatible feature bitmask; any unknown bit must fail mounting cleanly.
  pub incompat_flags: U32,
  /// Backward-compatible informational feature bitmask.
  pub compat_flags: U32,
  /// Currently active append segment ID (`u64::MAX` if no active segment yet).
  pub active_seg_id: U64,
  /// Next monotonically allocated segment ID.
  pub next_seg_id: U64,
  /// Latest catalog checkpoint epoch.
  pub catalog_epoch: U64,
  /// Byte offset within `active_seg_id` for tail append cursor recovery.
  pub active_seg_off: U64,
  /// Target segment count during `shrink_to` (`u64::MAX` when idle).
  pub shrink_target_seg: U64,
  /// Current shrink state machine (`SHRINK_STATE_*`).
  pub shrink_state: U32,
  /// Zero-initialized reserved bytes for future compatible fields.
  pub reserved: [u8; 16],
  /// Hardware-accelerated CRC32C over bytes `0..124`.
  pub crc32c: U32,
}

impl Superblock {
  /// Constructs a fresh superblock and computes its CRC32C.
  #[must_use]
  pub fn new(vol_uuid: [u8; 16], vol_bytes: u64, seg_bytes: u64, block_align: u32) -> Self {
    let mut sb = Self {
      magic: SUPERBLOCK_MAGIC,
      version: U32::new(SEG_PROTO_VERSION),
      seq: U64::new(1),
      vol_uuid,
      vol_bytes: U64::new(vol_bytes),
      seg_bytes: U64::new(seg_bytes),
      block_align: U32::new(block_align),
      incompat_flags: U32::new(0),
      compat_flags: U32::new(0),
      active_seg_id: U64::new(u64::MAX),
      next_seg_id: U64::new(0),
      catalog_epoch: U64::new(0),
      active_seg_off: U64::new(0),
      shrink_target_seg: U64::new(u64::MAX),
      shrink_state: U32::new(SHRINK_STATE_NONE),
      reserved: [0; 16],
      crc32c: U32::new(0),
    };
    sb.seal_crc();
    sb
  }

  /// Updates `crc32c` over bytes `0..124`.
  pub fn seal_crc(&mut self) {
    let sum = crc32c(&self.as_bytes()[..124]);
    self.crc32c = U32::new(sum);
  }

  /// Serializes this superblock into a fixed 128-byte array after updating CRC32C.
  #[must_use]
  pub fn to_bytes_sealed(&mut self) -> [u8; 128] {
    self.seal_crc();
    let mut out = [0u8; 128];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Zero-copy parses and validates a superblock slice (`>= 128` bytes).
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.len() < 128 {
      return Err(SegProtoErr::Truncated {
        need: 128,
        got: buf.len() as u32,
      });
    }
    let sb = Self::ref_from_bytes(&buf[..128]).map_err(|_| SegProtoErr::InvalidField("align"))?;
    if sb.magic != SUPERBLOCK_MAGIC {
      return Err(SegProtoErr::InvalidMagic("superblock"));
    }
    let ver = sb.version.get();
    if ver != SEG_PROTO_VERSION {
      return Err(SegProtoErr::UnsupportedVersion(ver));
    }
    let incompat = sb.incompat_flags.get();
    if incompat & !KNOWN_SB_INCOMPAT != 0 {
      return Err(SegProtoErr::IncompatibleFlags(incompat));
    }
    let expected = crc32c(&buf[..124]);
    if sb.crc32c.get() != expected {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    let align = sb.block_align.get();
    if !align.is_power_of_two() || !(4096..=65536).contains(&align) {
      return Err(SegProtoErr::InvalidField("block_align"));
    }
    if sb.seg_bytes.get() == 0 || sb.seg_bytes.get() % u64::from(align) != 0 {
      return Err(SegProtoErr::InvalidField("seg_bytes"));
    }
    Ok(*sb)
  }
}

/// Selects the valid superblock with the higher sequence number across slots A and B,
/// returning `(superblock, next_slot_offset_to_write)`.
#[must_use]
pub fn select_newest_superblock(slot_a: &[u8], slot_b: &[u8]) -> Option<(Superblock, u64)> {
  let a = Superblock::decode(slot_a).ok();
  let b = Superblock::decode(slot_b).ok();
  match (a, b) {
    (Some(sa), Some(sb)) => {
      if sb.seq.get() >= sa.seq.get() {
        Some((sb, SUPERBLOCK_SLOT_A_OFFSET))
      } else {
        Some((sa, SUPERBLOCK_SLOT_B_OFFSET))
      }
    }
    (Some(sa), None) => Some((sa, SUPERBLOCK_SLOT_B_OFFSET)),
    (None, Some(sb)) => Some((sb, SUPERBLOCK_SLOT_A_OFFSET)),
    (None, None) => None,
  }
}

/// Fixed 64-byte header placed at byte offset 0 of every segment.
///
/// Noticeably omits `ec_k_m_packed` because erasure coding lives solely in `obj/pool`.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct SegmentHeader {
  /// Magic signature (`ANYDBSG1`).
  pub magic: [u8; 8],
  /// Protocol version (`1`).
  pub version: U32,
  /// Monotonic segment identifier.
  pub seg_id: U64,
  /// Reserved `TierProfile` identifier (`0` = hot default).
  pub tier_id: U16,
  /// Reserved `StreamClass` tag (`0` = Default).
  pub stream_class: u8,
  /// Segment header flags (currently 0).
  pub flags: u8,
  /// Incompatible feature bitmask.
  pub incompat_flags: U32,
  /// Reserved shared Zstd dictionary identifier (`0` = none).
  pub dict_id: U32,
  /// Catalog epoch when this segment was opened.
  pub created_epoch: U64,
  /// Segment byte capacity.
  pub seg_bytes: U64,
  /// Zero-initialized reserved bytes.
  pub reserved: [u8; 12],
  /// CRC32C checksum over bytes `0..60`.
  pub crc32c: U32,
}

impl SegmentHeader {
  /// Constructs a segment header with reserved tier/stream/dict hooks and sealed CRC32C.
  #[must_use]
  pub fn new(
    seg_id: u64,
    seg_bytes: u64,
    created_epoch: u64,
    tier_id: u16,
    stream_class: StreamClass,
    dict_id: u32,
  ) -> Self {
    let mut hdr = Self {
      magic: SEGMENT_MAGIC,
      version: U32::new(SEG_PROTO_VERSION),
      seg_id: U64::new(seg_id),
      tier_id: U16::new(tier_id),
      stream_class: stream_class.tag(),
      flags: 0,
      incompat_flags: U32::new(0),
      dict_id: U32::new(dict_id),
      created_epoch: U64::new(created_epoch),
      seg_bytes: U64::new(seg_bytes),
      reserved: [0; 12],
      crc32c: U32::new(0),
    };
    let sum = crc32c(&hdr.as_bytes()[..60]);
    hdr.crc32c = U32::new(sum);
    hdr
  }

  /// Serializes this segment header into 64 bytes with an updated CRC32C.
  #[must_use]
  pub fn to_bytes_sealed(&mut self) -> [u8; 64] {
    let sum = crc32c(&self.as_bytes()[..60]);
    self.crc32c = U32::new(sum);
    let mut out = [0u8; 64];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Zero-copy decodes and validates a 64-byte segment header.
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.len() < 64 {
      return Err(SegProtoErr::Truncated {
        need: 64,
        got: buf.len() as u32,
      });
    }
    let hdr = Self::ref_from_bytes(&buf[..64]).map_err(|_| SegProtoErr::InvalidField("align"))?;
    if hdr.magic != SEGMENT_MAGIC {
      return Err(SegProtoErr::InvalidMagic("segment_header"));
    }
    let ver = hdr.version.get();
    if ver != SEG_PROTO_VERSION {
      return Err(SegProtoErr::UnsupportedVersion(ver));
    }
    let incompat = hdr.incompat_flags.get();
    if incompat & !KNOWN_SEG_INCOMPAT != 0 {
      return Err(SegProtoErr::IncompatibleFlags(incompat));
    }
    if hdr.crc32c.get() != crc32c(&buf[..60]) {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    if hdr.seg_bytes.get() == 0 {
      return Err(SegProtoErr::InvalidField("seg_bytes"));
    }
    Ok(*hdr)
  }
}

/// Fixed 48-byte (16-byte aligned) record frame header preceding key bytes and stored payload.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct FrameHeader {
  /// Magic signature (`AFRM`).
  pub magic: [u8; 4],
  /// Frame protocol version (`1`).
  pub version: U16,
  /// UTF-8 key byte length immediately following this 48-byte header.
  pub key_len: U16,
  /// Stored payload codec (`CodecKind as u8`).
  pub codec: u8,
  /// Reserved `StreamClass` tag (`StreamClass::as_u8`).
  pub stream_class: u8,
  /// Reserved `TierProfile` identifier.
  pub tier_id: U16,
  /// Bitflags (`FRAME_FLAG_TOMBSTONE`, `FRAME_FLAG_HIGH_ENTROPY`).
  pub flags: U32,
  /// Object version generation or fence sequence.
  pub seq: U64,
  /// Uncompressed payload length in bytes.
  pub raw_len: U64,
  /// Stored payload length in bytes following the key bytes.
  pub stored_len: U32,
  /// CRC32C of the stored payload bytes `[key_end .. key_end + stored_len]`.
  pub payload_crc32c: U32,
  /// Reserved Zstd dictionary identifier used to encode this frame (`0` = none).
  pub dict_id: U32,
  /// CRC32C over header bytes `0..44`.
  pub header_crc32c: U32,
}

/// Input parameters for constructing a validated [`FrameHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameMeta {
  /// UTF-8 key byte length immediately following the 48-byte header.
  pub key_len: u16,
  /// Stored payload compression codec.
  pub codec: CodecKind,
  /// Stream workload classification.
  pub stream_class: StreamClass,
  /// Reserved `TierProfile` identifier (`0` = hot default).
  pub tier_id: u16,
  /// Reserved Zstd dictionary identifier (`0` = none).
  pub dict_id: u32,
  /// Frame bitflags (`FRAME_FLAG_*`).
  pub flags: u32,
  /// Object generation / fence sequence number.
  pub seq: u64,
  /// Uncompressed payload length in bytes.
  pub raw_len: u64,
}

impl FrameHeader {
  /// Constructs a frame header for metadata and a stored payload slice.
  #[must_use]
  pub fn new(meta: FrameMeta, stored_payload: &[u8]) -> Self {
    Self::new_with_crc(meta, stored_payload.len() as u32, crc32c(stored_payload))
  }

  /// Constructs a frame header using a precomputed stored payload length and CRC32C.
  #[must_use]
  pub fn new_with_crc(meta: FrameMeta, stored_len: u32, payload_crc32c: u32) -> Self {
    let mut hdr = Self {
      magic: FRAME_MAGIC,
      version: U16::new(FRAME_PROTO_VERSION),
      key_len: U16::new(meta.key_len),
      codec: meta.codec.tag(),
      stream_class: meta.stream_class.tag(),
      tier_id: U16::new(meta.tier_id),
      flags: U32::new(meta.flags),
      seq: U64::new(meta.seq),
      raw_len: U64::new(meta.raw_len),
      stored_len: U32::new(stored_len),
      payload_crc32c: U32::new(payload_crc32c),
      dict_id: U32::new(meta.dict_id),
      header_crc32c: U32::new(0),
    };
    let sum = crc32c(&hdr.as_bytes()[..44]);
    hdr.header_crc32c = U32::new(sum);
    hdr
  }

  /// Zero-copy decodes and validates a 48-byte frame header.
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.len() < 48 {
      return Err(SegProtoErr::Truncated {
        need: 48,
        got: buf.len() as u32,
      });
    }
    let hdr = Self::ref_from_bytes(&buf[..48]).map_err(|_| SegProtoErr::InvalidField("align"))?;
    if hdr.magic != FRAME_MAGIC {
      return Err(SegProtoErr::InvalidMagic("frame_header"));
    }
    let ver = hdr.version.get();
    if ver != FRAME_PROTO_VERSION {
      return Err(SegProtoErr::UnsupportedVersion(u32::from(ver)));
    }
    if hdr.flags.get() & !KNOWN_FRAME_FLAGS != 0 {
      return Err(SegProtoErr::IncompatibleFlags(hdr.flags.get()));
    }
    if hdr.header_crc32c.get() != crc32c(&buf[..44]) {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    if CodecKind::from_tag(hdr.codec).is_none() {
      return Err(SegProtoErr::InvalidField("codec"));
    }
    if StreamClass::from_tag(hdr.stream_class).is_none() {
      return Err(SegProtoErr::InvalidField("stream_class"));
    }
    Ok(*hdr)
  }

  /// Verifies a stored payload slice matches `stored_len` and `payload_crc32c`.
  pub fn verify_payload(&self, payload: &[u8]) -> Result<(), SegProtoErr> {
    if payload.len() != self.stored_len.get() as usize {
      return Err(SegProtoErr::Truncated {
        need: self.stored_len.get(),
        got: payload.len().min(u32::MAX as usize) as u32,
      });
    }
    if crc32c(payload) != self.payload_crc32c.get() {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    Ok(())
  }

  /// Parses the strongly typed `CodecKind` after decode validation.
  #[inline]
  #[must_use]
  pub fn codec_kind(&self) -> CodecKind {
    CodecKind::from_tag(self.codec).unwrap_or(CodecKind::Raw)
  }

  /// Parses the strongly typed `StreamClass` after decode validation.
  #[inline]
  #[must_use]
  pub fn stream(&self) -> StreamClass {
    StreamClass::from_tag(self.stream_class).unwrap_or(StreamClass::Fresh)
  }
}

/// Fixed 64-byte footer anchored at the end of a sealed segment.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct SealFooter {
  /// Magic signature (`ANYDBSL1`).
  pub magic: [u8; 8],
  /// Protocol version (`1`).
  pub version: U32,
  /// Identifier of the sealed segment.
  pub seg_id: U64,
  /// Number of live objects indexed in this sealed footer.
  pub live_count: U32,
  /// Segment-relative offset of `xor_filter::Bf8` blob.
  pub filter_offset: U32,
  /// Byte length of `xor_filter::Bf8` blob.
  pub filter_len: U32,
  /// Segment-relative offset of `ptr_mph::PtrMph` blob.
  pub mph_offset: U32,
  /// Byte length of `ptr_mph::PtrMph` blob.
  pub mph_len: U32,
  /// Segment-relative offset of per-object slot table (`prefix_block` / `eliasfano`).
  pub entries_offset: U32,
  /// Byte length of per-object slot table.
  pub entries_len: U32,
  /// Segment-relative offset of optional `icode` TLV metadata (`0` if absent).
  pub ext_offset: U32,
  /// Byte length of optional `icode` TLV metadata (`0` if absent).
  pub ext_len: U32,
  /// Incompatible feature bitmask.
  pub incompat_flags: U32,
  /// CRC32C over bytes `0..60`.
  pub crc32c: U32,
}

impl SealFooter {
  /// Seals CRC32C over bytes `0..60` and returns serialized 64-byte array.
  #[must_use]
  pub fn to_bytes_sealed(&mut self) -> [u8; 64] {
    let sum = crc32c(&self.as_bytes()[..60]);
    self.crc32c = U32::new(sum);
    let mut out = [0u8; 64];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Zero-copy decodes and validates a 64-byte seal footer.
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.len() < 64 {
      return Err(SegProtoErr::Truncated {
        need: 64,
        got: buf.len() as u32,
      });
    }
    let f = Self::ref_from_bytes(&buf[..64]).map_err(|_| SegProtoErr::InvalidField("align"))?;
    if f.magic != SEAL_MAGIC {
      return Err(SegProtoErr::InvalidMagic("seal_footer"));
    }
    let ver = f.version.get();
    if ver != SEG_PROTO_VERSION {
      return Err(SegProtoErr::UnsupportedVersion(ver));
    }
    let incompat = f.incompat_flags.get();
    if incompat & !KNOWN_SEAL_INCOMPAT != 0 {
      return Err(SegProtoErr::IncompatibleFlags(incompat));
    }
    if f.crc32c.get() != crc32c(&buf[..60]) {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    Ok(*f)
  }
}

/// Optional `icode`-encoded variable metadata extension referenced by [`SealFooter::ext_offset`].
///
/// Unknown TLV tags are ignored cleanly by forward-compatible readers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SealMetaExt {
  /// Reserved `TierProfile` tag (`Tag = 1`).
  pub tier_id: Option<u16>,
  /// Reserved Zstd shared dictionary ID (`Tag = 2`).
  pub dict_id: Option<u32>,
  /// Unknown forward-compatible TLV records preserved as `(tag, payload)`.
  pub unknown_tlvs: Vec<(u16, Vec<u8>)>,
}

const EXT_TAG_TIER_ID: u16 = 1;
const EXT_TAG_DICT_ID: u16 = 2;

impl SealMetaExt {
  /// Encodes all metadata fields into an `icode` columnar TLV byte stream.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut tlvs: Vec<(u16, Vec<u8>)> = Vec::with_capacity(2 + self.unknown_tlvs.len());
    if let Some(tid) = self.tier_id {
      tlvs.push((EXT_TAG_TIER_ID, tid.to_le_bytes().to_vec()));
    }
    if let Some(did) = self.dict_id {
      tlvs.push((EXT_TAG_DICT_ID, did.to_le_bytes().to_vec()));
    }
    tlvs.extend(self.unknown_tlvs.iter().cloned());
    icode::encode(&tlvs)
  }

  /// Decodes an `icode` TLV metadata extension, skipping unknown tags cleanly.
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    let tlvs: Vec<(u16, Vec<u8>)> = icode::decode(buf).map_err(|_| SegProtoErr::CorruptExtTlv)?;
    if tlvs.len() > 4096 {
      return Err(SegProtoErr::CorruptExtTlv);
    }
    let mut out = Self::default();
    for (tag, val) in tlvs {
      match tag {
        EXT_TAG_TIER_ID => {
          if val.len() != 2 {
            return Err(SegProtoErr::CorruptExtTlv);
          }
          out.tier_id = Some(u16::from_le_bytes([val[0], val[1]]));
        }
        EXT_TAG_DICT_ID => {
          if val.len() != 4 {
            return Err(SegProtoErr::CorruptExtTlv);
          }
          out.dict_id = Some(u32::from_le_bytes([val[0], val[1], val[2], val[3]]));
        }
        _ => out.unknown_tlvs.push((tag, val)),
      }
    }
    Ok(out)
  }
}
