//! Pure zero-I/O binary wire protocol and raw-device format guard for object segments.

pub mod error;
pub mod guard;
pub mod wire;

pub use error::{ForeignFsKind, FormatGuardError, SegProtoErr};
pub use guard::verify_raw_volume_safe_to_format;
pub use wire::{
  BITROT_BLOCK_BYTES, Bf8Header, FRAME_FLAG_BLOCK_CRC32C, FRAME_FLAG_ENCRYPTED,
  FRAME_FLAG_HIGH_ENTROPY, FRAME_FLAG_TOMBSTONE, FRAME_MAGIC, FRAME_PROTO_VERSION, FrameHeader,
  FrameMeta, SB_COMPAT_GEO_LOCALITY, SB_INCOMPAT_ENVELOPE_ENC, SB_INCOMPAT_MULTI_REGION,
  SEAL_MAGIC, SEAL_PROTO_VERSION, SEG_PROTO_VERSION, SEGMENT_MAGIC, SHRINK_STATE_DISCARDING,
  SHRINK_STATE_EVACUATING, SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC,
  SUPERBLOCK_SLOT_COUNT, SUPERBLOCK_SLOT_OFFSETS, SUPERBLOCK_SLOT_SIZE, SUPERBLOCK_VERSION,
  SealFooter, SealMetaExt, SealSlot, SegmentHeader, Superblock, SuperblockQuorum,
  select_superblock_quorum,
};
