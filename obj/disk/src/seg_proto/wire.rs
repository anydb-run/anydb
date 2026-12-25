//! Explicit little-endian zero-copy binary layouts and `icode` seal TLV extensions.

use core::{cmp::Reverse, mem::size_of};

use anydb_spi_obj::{CodecKind, StreamClass};
use crc32c_simd::crc32c;
use ihash::hash128;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

use crate::seg_proto::error::SegProtoErr;

/// Leading device window inspected and reserved for 4 redundant 64 KiB superblocks (512 KiB).
pub const SUPERBLOCK_GUARD_SIZE: usize = 512 * 1024;
/// Number of independent 64 KiB superblock replica slots.
pub const SUPERBLOCK_SLOT_COUNT: usize = 4;
/// Physical stride and direct-write size of each superblock slot (64 KiB).
pub const SUPERBLOCK_SLOT_SIZE: usize = 64 * 1024;
/// Byte offsets of the 4 independent 64 KiB superblock slots (`0x20000..0x50000`).
pub const SUPERBLOCK_SLOT_OFFSETS: [u64; SUPERBLOCK_SLOT_COUNT] =
  [0x2_0000, 0x3_0000, 0x4_0000, 0x5_0000];

/// Segment header protocol version.
pub const SEG_PROTO_VERSION: u32 = 1;
/// Superblock protocol version (4-slot 256 B layout with 128-bit chained checksum).
pub const SUPERBLOCK_VERSION: u32 = 2;
/// Seal footer protocol version (full-body `meta_crc32c` + zero-copy slot table).
pub const SEAL_PROTO_VERSION: u32 = 2;
/// Frame header format version (32 B zero-copy with full-record `record_crc32c`).
pub const FRAME_PROTO_VERSION: u16 = 2;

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
/// Reserved frame flag for Phase-2 envelope encryption (`G06`, written as 0 in Phase 1).
pub const FRAME_FLAG_ENCRYPTED: u32 = 1 << 2;
/// Frame flag indicating a trailing 128 KiB block CRC32C bitrot index appended after raw payload.
pub const FRAME_FLAG_BLOCK_CRC32C: u32 = 1 << 3;
/// Block stride (128 KiB) protected by each 4-byte CRC32C trailer entry when [`FRAME_FLAG_BLOCK_CRC32C`] is set.
pub const BITROT_BLOCK_BYTES: usize = 128 * 1024;

/// Reserved superblock incompatible flag for Phase-2 envelope encryption (`G06`).
pub const SB_INCOMPAT_ENVELOPE_ENC: u32 = 1 << 0;
/// Reserved superblock incompatible flag for Phase-2 multi-region placement/replication (`G07`).
pub const SB_INCOMPAT_MULTI_REGION: u32 = 1 << 1;
/// Reserved superblock compatible flag for inline geo-locality tuple in `reserved[0..8]`.
pub const SB_COMPAT_GEO_LOCALITY: u32 = 1 << 0;

/// No volume shrink in progress.
pub const SHRINK_STATE_NONE: u32 = 0;
/// Volume shrink phase 1: evacuating live records from tail segments.
pub const SHRINK_STATE_EVACUATING: u32 = 1;
/// Volume shrink phase 2: issuing block discards on evacuated tail segments.
pub const SHRINK_STATE_DISCARDING: u32 = 2;

const KNOWN_SB_INCOMPAT: u32 = 0;
const KNOWN_SEG_INCOMPAT: u32 = 0;
const KNOWN_SEAL_INCOMPAT: u32 = 0;
const KNOWN_FRAME_FLAGS: u32 =
  FRAME_FLAG_TOMBSTONE | FRAME_FLAG_HIGH_ENTROPY | FRAME_FLAG_BLOCK_CRC32C;

const SB_CHECKSUM_COVER: usize = 238;
const _: [(); 1] = [(); (size_of::<Superblock>() == 256) as usize];
const _: [(); 1] = [(); (size_of::<FrameHeader>() == 32) as usize];
const _: [(); 1] = [(); (size_of::<SealFooter>() == 64) as usize];
const _: [(); 1] = [(); (size_of::<Bf8Header>() == 20) as usize];
const _: [(); 1] = [(); (size_of::<SealSlot>() == 16) as usize];

/// Fixed 256-byte 4-slot volume superblock (`0x20000`, `0x30000`, `0x40000`, `0x50000`).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct Superblock {
  /// Magic signature (`ANYDBSB1`).
  pub magic: [u8; 8],
  /// Protocol version (`2`).
  pub version: U32,
  /// Required I/O alignment in bytes (`4096..=65536`).
  pub block_align: U32,
  /// Cluster UUID binding this physical volume to its owning cluster.
  pub cluster_uuid: [u8; 16],
  /// Unique 128-bit volume identifier.
  pub vol_uuid: [u8; 16],
  /// 128-bit checksum of the immediate predecessor superblock (`[0; 16]` for `seq == 1`).
  pub parent_checksum: [u8; 16],
  /// Monotonic sequence number used for 2/4 read quorum and chain validation.
  pub seq: U64,
  /// Total formatted capacity in bytes.
  pub vol_bytes: U64,
  /// Uniform segment stride in bytes.
  pub seg_bytes: U64,
  /// Byte offset where segment data begins (`512 KiB`).
  pub data_start_offset: U64,
  /// Currently active append segment ID (`u64::MAX` if no active segment yet).
  pub active_seg_id: U64,
  /// Next monotonically allocated segment ID.
  pub next_seg_id: U64,
  /// Latest catalog checkpoint epoch.
  pub catalog_epoch: U64,
  /// Target segment count during `shrink_to` (`u64::MAX` when idle).
  pub shrink_target_seg: U64,
  /// Current shrink state machine (`SHRINK_STATE_*`).
  pub shrink_state: U32,
  /// Incompatible feature bitmask; any unknown bit must fail mounting cleanly.
  pub incompat_flags: U32,
  /// Backward-compatible informational feature bitmask.
  pub compat_flags: U32,
  /// Zero-initialized reserved bytes for future compatible fields.
  pub reserved: [u8; 98],
  /// Replica slot index (`0..4`), excluded from `checksum` to detect misdirected reads.
  pub copy: U16,
  /// 128-bit `ihash::hash128` over bytes `0..238` (excluding `copy` and `checksum`).
  pub checksum: [u8; 16],
}

impl Superblock {
  /// Constructs a fresh superblock (`seq = 1`) and computes its 128-bit chained checksum.
  #[must_use]
  pub fn new(
    cluster_uuid: [u8; 16],
    vol_uuid: [u8; 16],
    vol_bytes: u64,
    seg_bytes: u64,
    block_align: u32,
  ) -> Self {
    let mut sb = Self {
      magic: SUPERBLOCK_MAGIC,
      version: U32::new(SUPERBLOCK_VERSION),
      block_align: U32::new(block_align),
      cluster_uuid,
      vol_uuid,
      parent_checksum: [0; 16],
      seq: U64::new(1),
      vol_bytes: U64::new(vol_bytes),
      seg_bytes: U64::new(seg_bytes),
      data_start_offset: U64::new(SUPERBLOCK_GUARD_SIZE as u64),
      active_seg_id: U64::new(u64::MAX),
      next_seg_id: U64::new(0),
      catalog_epoch: U64::new(0),
      shrink_target_seg: U64::new(u64::MAX),
      shrink_state: U32::new(SHRINK_STATE_NONE),
      incompat_flags: U32::new(0),
      compat_flags: U32::new(0),
      reserved: [0; 98],
      copy: U16::new(0),
      checksum: [0; 16],
    };
    sb.seal_checksum();
    sb
  }

  /// Advances `seq` by 1, chains `parent_checksum = prev.checksum`, and reseals `checksum`.
  pub fn advance_chain(&mut self) {
    self.parent_checksum = self.checksum;
    self.seq.set(self.seq.get().saturating_add(1));
    self.seal_checksum();
  }

  /// Recomputes `checksum` over bytes `0..238` (excluding `copy`).
  pub fn seal_checksum(&mut self) {
    let digest = hash128(&self.as_bytes()[..SB_CHECKSUM_COVER]);
    self.checksum = digest.to_le_bytes();
  }

  /// Serializes this superblock for replica `copy` (`0..4`) into a fixed 256-byte array.
  #[must_use]
  pub fn to_bytes_for_copy(&mut self, copy: u16) -> [u8; 256] {
    self.seal_checksum();
    self.copy = U16::new(copy);
    let mut out = [0u8; 256];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Zero-copy parses and validates a superblock slice (`>= 256` bytes) without pinning `copy`.
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    let sb = Self::decode_common(buf)?;
    if usize::from(sb.copy.get()) >= SUPERBLOCK_SLOT_COUNT {
      return Err(SegProtoErr::InvalidField("copy"));
    }
    Ok(sb)
  }

  /// Zero-copy parses and validates a superblock slice for a specific replica slot `expected_copy`.
  pub fn decode_slot(buf: &[u8], expected_copy: u16) -> Result<Self, SegProtoErr> {
    let sb = Self::decode_common(buf)?;
    if sb.copy.get() != expected_copy {
      return Err(SegProtoErr::InvalidField("copy"));
    }
    Ok(sb)
  }

  fn decode_common(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.len() < 256 {
      return Err(SegProtoErr::Truncated {
        need: 256,
        got: buf.len() as u32,
      });
    }
    let sb = Self::ref_from_bytes(&buf[..256]).map_err(|_| SegProtoErr::InvalidField("align"))?;
    if sb.magic != SUPERBLOCK_MAGIC {
      return Err(SegProtoErr::InvalidMagic("superblock"));
    }
    let ver = sb.version.get();
    if ver != SUPERBLOCK_VERSION {
      return Err(SegProtoErr::UnsupportedVersion(ver));
    }
    let incompat = sb.incompat_flags.get();
    if incompat & !KNOWN_SB_INCOMPAT != 0 {
      return Err(SegProtoErr::IncompatibleFlags(incompat));
    }
    let expected = hash128(&buf[..SB_CHECKSUM_COVER]).to_le_bytes();
    if sb.checksum != expected {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    let align = sb.block_align.get();
    if !align.is_power_of_two() || !(4096..=65536).contains(&align) {
      return Err(SegProtoErr::InvalidField("block_align"));
    }
    if sb.seg_bytes.get() == 0 || sb.seg_bytes.get() % u64::from(align) != 0 {
      return Err(SegProtoErr::InvalidField("seg_bytes"));
    }
    if sb.data_start_offset.get() != SUPERBLOCK_GUARD_SIZE as u64 {
      return Err(SegProtoErr::InvalidField("data_start_offset"));
    }
    Ok(*sb)
  }
}

/// Result of 4-slot quorum superblock selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuperblockQuorum {
  /// Validated winning superblock.
  pub sb: Superblock,
  /// Per-slot flags marking damaged, misdirected, or stale replicas needing repair.
  pub needs_repair: [bool; SUPERBLOCK_SLOT_COUNT],
}

#[derive(Clone, Copy)]
struct SbQuorumGroup {
  seq: u64,
  checksum: [u8; 16],
  count: usize,
  sb: Superblock,
}

/// Selects the valid superblock using 2/4 read quorum and `parent_checksum` chain verification.
pub fn select_superblock_quorum(
  slots: [&[u8]; SUPERBLOCK_SLOT_COUNT],
) -> Result<SuperblockQuorum, SegProtoErr> {
  let mut decoded: [Option<Superblock>; SUPERBLOCK_SLOT_COUNT] = [None; SUPERBLOCK_SLOT_COUNT];
  let mut groups: Vec<SbQuorumGroup> = Vec::with_capacity(4);

  for (idx, raw) in slots.iter().enumerate() {
    if let Ok(sb) = Superblock::decode_slot(raw, idx as u16) {
      decoded[idx] = Some(sb);
      if let Some(g) = groups
        .iter_mut()
        .find(|g| g.seq == sb.seq.get() && g.checksum == sb.checksum)
      {
        g.count += 1;
      } else {
        groups.push(SbQuorumGroup {
          seq: sb.seq.get(),
          checksum: sb.checksum,
          count: 1,
          sb,
        });
      }
    }
  }

  groups.sort_unstable_by_key(|g| Reverse(g.seq));
  let quorum_groups: Vec<SbQuorumGroup> = groups.into_iter().filter(|g| g.count >= 2).collect();

  let Some(top) = quorum_groups.first().copied() else {
    return Err(SegProtoErr::ChecksumMismatch);
  };

  // When two distinct versions both have 2/4 quorum (e.g. crash mid-commit vs rollback),
  // accept the newer one only if it strictly chains to the older quorum via parent_checksum.
  if top.count < 3
    && let Some(prev) = quorum_groups.get(1).copied()
    && (top.seq != prev.seq.saturating_add(1) || top.sb.parent_checksum != prev.checksum)
  {
    return Err(SegProtoErr::ChecksumMismatch);
  }

  let mut needs_repair = [false; SUPERBLOCK_SLOT_COUNT];
  for (idx, slot) in decoded.iter().enumerate() {
    needs_repair[idx] = match slot {
      Some(sb) => sb.seq.get() != top.seq || sb.checksum != top.checksum,
      None => true,
    };
  }

  Ok(SuperblockQuorum {
    sb: top.sb,
    needs_repair,
  })
}

/// Fixed 64-byte header placed at byte offset 0 of every segment.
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

/// Fixed 32-byte (16-byte aligned) record frame header preceding key bytes and stored payload.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct FrameHeader {
  /// Magic signature (`AFRM`).
  pub magic: [u8; 4],
  /// Frame protocol version (`2`).
  pub version: U16,
  /// UTF-8 key byte length immediately following this 32-byte header.
  pub key_len: U16,
  /// Stored payload codec (`CodecKind as u8`).
  pub codec: u8,
  /// Reserved `StreamClass` tag (`StreamClass::as_u8`).
  pub stream_class: u8,
  /// Reserved `TierProfile` identifier.
  pub tier_id: U16,
  /// Bitflags (`FRAME_FLAG_TOMBSTONE`, `FRAME_FLAG_HIGH_ENTROPY`, reserved `FRAME_FLAG_ENCRYPTED`).
  pub flags: U32,
  /// Uncompressed payload length in bytes.
  pub raw_len: U32,
  /// Stored payload length in bytes following the key bytes.
  pub stored_len: U32,
  /// Reserved Zstd dictionary identifier used to encode this frame (`0` = none).
  pub dict_id: U32,
  /// Single full-record CRC32C over `header[0..28] || key_bytes || stored_payload`.
  pub record_crc32c: U32,
}

/// Input parameters for constructing a validated [`FrameHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameMeta {
  /// UTF-8 key byte length immediately following the 32-byte header.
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
  /// Uncompressed payload length in bytes.
  pub raw_len: u32,
}

impl FrameHeader {
  /// Returns `true` when this frame appends a 128 KiB block-level CRC32C bitrot trailer.
  #[inline]
  pub const fn has_block_crc32c(&self) -> bool {
    (self.flags.get() & FRAME_FLAG_BLOCK_CRC32C) != 0
  }

  /// Constructs a 32-byte frame header and computes `record_crc32c` over `header[0..28] + key + payload`.
  #[must_use]
  pub fn new(meta: FrameMeta, key_bytes: &[u8], stored_payload: &[u8]) -> Self {
    Self::new_with_trailer(meta, key_bytes, stored_payload, &[])
  }

  /// Constructs a 32-byte frame header and computes `record_crc32c` over
  /// `header[0..28] || key_bytes || payload || trailer`.
  #[must_use]
  pub fn new_with_trailer(
    meta: FrameMeta,
    key_bytes: &[u8],
    payload: &[u8],
    trailer: &[u8],
  ) -> Self {
    let mut hdr = Self {
      magic: FRAME_MAGIC,
      version: U16::new(FRAME_PROTO_VERSION),
      key_len: U16::new(meta.key_len),
      codec: meta.codec.tag(),
      stream_class: meta.stream_class.tag(),
      tier_id: U16::new(meta.tier_id),
      flags: U32::new(meta.flags),
      raw_len: U32::new(meta.raw_len),
      stored_len: U32::new((payload.len() + trailer.len()) as u32),
      dict_id: U32::new(meta.dict_id),
      record_crc32c: U32::new(0),
    };
    let mut h = anydb_spi_obj::ChecksumHasher::new(anydb_spi_obj::ChecksumAlg::Crc32c);
    h.update(&hdr.as_bytes()[..28]);
    h.update(key_bytes);
    h.update(payload);
    if !trailer.is_empty() {
      h.update(trailer);
    }
    hdr.record_crc32c = U32::new(h.finalize().value);
    hdr
  }

  /// Zero-copy decodes and validates the fixed fields of a 32-byte frame header.
  pub fn decode(buf: &[u8]) -> Result<Self, SegProtoErr> {
    if buf.len() < 32 {
      return Err(SegProtoErr::Truncated {
        need: 32,
        got: buf.len() as u32,
      });
    }
    let hdr = Self::ref_from_bytes(&buf[..32]).map_err(|_| SegProtoErr::InvalidField("align"))?;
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
    if CodecKind::from_tag(hdr.codec).is_none() {
      return Err(SegProtoErr::InvalidField("codec"));
    }
    if StreamClass::from_tag(hdr.stream_class).is_none() {
      return Err(SegProtoErr::InvalidField("stream_class"));
    }
    Ok(*hdr)
  }

  /// Verifies `record_crc32c` over `header[0..28] || key_bytes || stored_payload`.
  pub fn verify_record(&self, key_bytes: &[u8], stored_payload: &[u8]) -> Result<(), SegProtoErr> {
    if key_bytes.len() != usize::from(self.key_len.get()) {
      return Err(SegProtoErr::Truncated {
        need: u32::from(self.key_len.get()),
        got: key_bytes.len().min(u32::MAX as usize) as u32,
      });
    }
    if stored_payload.len() != self.stored_len.get() as usize {
      return Err(SegProtoErr::Truncated {
        need: self.stored_len.get(),
        got: stored_payload.len().min(u32::MAX as usize) as u32,
      });
    }
    let mut h = anydb_spi_obj::ChecksumHasher::new(anydb_spi_obj::ChecksumAlg::Crc32c);
    h.update(&self.as_bytes()[..28]);
    h.update(key_bytes);
    h.update(stored_payload);
    if h.finalize().value != self.record_crc32c.get() {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    Ok(())
  }

  /// Parses the strongly typed `CodecKind` after decode validation.
  #[inline]
  #[must_use]
  pub fn codec_kind(&self) -> CodecKind {
    match CodecKind::from_tag(self.codec) {
      Some(kind) => kind,
      None => CodecKind::Raw,
    }
  }

  /// Parses the strongly typed `StreamClass` after decode validation.
  #[inline]
  #[must_use]
  pub fn stream(&self) -> StreamClass {
    match StreamClass::from_tag(self.stream_class) {
      Some(class) => class,
      None => StreamClass::Fresh,
    }
  }
}

/// Fixed 20-byte zero-copy header for serialized `xor_filter::Bf8` blobs.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct Bf8Header {
  /// Number of indexed keys.
  pub len: U32,
  /// Binary fuse mixer seed.
  pub seed: U64,
  /// Segment length parameter.
  pub seg_len: U32,
  /// Segment count length parameter.
  pub seg_count_len: U32,
}

/// Fixed 16-byte zero-copy slot entry mapping `PtrMph` index -> `(key_hash, frame_off)`.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct SealSlot {
  /// 64-bit `ihash::hash64` key fingerprint for false-positive rejection.
  pub key_hash: U64,
  /// Segment-relative byte offset of the object frame.
  pub frame_off: U64,
}

/// Fixed 64-byte footer anchored at the end of a sealed segment.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct SealFooter {
  /// Magic signature (`ANYDBSL1`).
  pub magic: [u8; 8],
  /// Protocol version (`2`).
  pub version: U32,
  /// Incompatible feature bitmask.
  pub incompat_flags: U32,
  /// Identifier of the sealed segment.
  pub seg_id: U64,
  /// Segment-relative start offset of the contiguous seal metadata body `[Bf8 | PtrMph | slots | ext]`.
  pub meta_start: U64,
  /// Number of live objects indexed in this sealed footer.
  pub live_count: U32,
  /// Byte length of `xor_filter::Bf8` blob (`Bf8Header` + fingerprints).
  pub filter_len: U32,
  /// Byte length of `ptr_mph::PtrMph` blob.
  pub mph_len: U32,
  /// Byte length of zero-copy `[SealSlot; live_count]` table.
  pub entries_len: U32,
  /// Byte length of optional `icode` TLV metadata (`0` if absent).
  pub ext_len: U32,
  /// CRC32C over the entire seal metadata body `[meta_start .. seg_bytes - 64]`.
  pub meta_crc32c: U32,
  /// Reserved padding (must be `0`).
  pub reserved: U32,
  /// CRC32C over footer bytes `0..60`.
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

  /// Validates and computes `(meta_start, meta_total_len)` against `seg_bytes` without underflow.
  pub fn validate_bounds(&self, seg_bytes: u64) -> Result<(u64, usize), SegProtoErr> {
    let footer_off = seg_bytes
      .checked_sub(64)
      .ok_or(SegProtoErr::InvalidField("seg_bytes"))?;
    let meta_total_u64 = u64::from(self.filter_len.get())
      .checked_add(u64::from(self.mph_len.get()))
      .and_then(|v| v.checked_add(u64::from(self.entries_len.get())))
      .and_then(|v| v.checked_add(u64::from(self.ext_len.get())))
      .ok_or(SegProtoErr::InvalidField("meta_len"))?;
    let meta_start = self.meta_start.get();
    let meta_end = meta_start
      .checked_add(meta_total_u64)
      .ok_or(SegProtoErr::InvalidField("meta_start"))?;
    if meta_end != footer_off {
      return Err(SegProtoErr::InvalidField("meta_bounds"));
    }
    let meta_len =
      usize::try_from(meta_total_u64).map_err(|_| SegProtoErr::InvalidField("meta_len"))?;
    Ok((meta_start, meta_len))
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
    if ver != SEAL_PROTO_VERSION {
      return Err(SegProtoErr::UnsupportedVersion(ver));
    }
    let incompat = f.incompat_flags.get();
    if incompat & !KNOWN_SEAL_INCOMPAT != 0 {
      return Err(SegProtoErr::IncompatibleFlags(incompat));
    }
    if f.reserved.get() != 0 {
      return Err(SegProtoErr::InvalidField("reserved"));
    }
    if f.crc32c.get() != crc32c(&buf[..60]) {
      return Err(SegProtoErr::ChecksumMismatch);
    }
    Ok(*f)
  }
}

/// Optional `icode`-encoded variable metadata extension at the tail of the seal metadata body.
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
