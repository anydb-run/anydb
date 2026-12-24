//! Pure zero-I/O binary wire protocol and raw-device format guard for object segments.

pub mod error;
pub mod guard;
pub mod wire;

pub use error::{ForeignFsKind, FormatGuardError, SegProtoErr};
pub use guard::verify_raw_volume_safe_to_format;
pub use wire::{
  FRAME_FLAG_HIGH_ENTROPY, FRAME_FLAG_TOMBSTONE, FRAME_MAGIC, FRAME_PROTO_VERSION, FrameHeader,
  FrameMeta, SEAL_MAGIC, SEG_PROTO_VERSION, SEGMENT_MAGIC, SHRINK_STATE_DISCARDING,
  SHRINK_STATE_EVACUATING, SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC,
  SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET, SealFooter, SealMetaExt, SegmentHeader,
  Superblock, select_newest_superblock,
};
