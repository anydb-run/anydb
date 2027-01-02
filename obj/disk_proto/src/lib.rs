//! Pure zero-I/O binary wire protocol and raw-device format guard for object segments.

#![forbid(unsafe_code)]

pub mod error;
pub mod guard;
mod seal;
pub mod wire;

pub use error::{ForeignFsKind, FormatGuardError, SegProtoErr};
pub use guard::verify_raw_volume_safe_to_format;
pub use wire::{
  BITROT_BLOCK_BYTES, FRAME_FLAG_BLOCK_CRC32C, FRAME_FLAG_HIGH_ENTROPY, FRAME_MAGIC,
  FRAME_PROTO_VERSION, FrameHeader, FrameMeta, SEAL_MAGIC, SEAL_PROTO_VERSION, SEG_PROTO_VERSION,
  SEGMENT_MAGIC, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC, SUPERBLOCK_SLOT_COUNT,
  SUPERBLOCK_SLOT_OFFSETS, SUPERBLOCK_SLOT_SIZE, SUPERBLOCK_VERSION, SealFooter, SealMetaExt,
  SegmentHeader, Superblock, SuperblockQuorum, select_superblock_quorum,
};
