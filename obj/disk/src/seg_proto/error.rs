//! Compact `<= 24` byte non-exhaustive errors for segment wire protocol and format guard.

use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  mem::size_of,
};

use thiserror::Error;

/// Blacklisted foreign filesystem or partition table signature detected on a raw block volume.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ForeignFsKind {
  /// GUID Partition Table header.
  Gpt = 1,
  /// Master Boot Record signature.
  Mbr = 2,
  /// XFS superblock.
  Xfs = 3,
  /// LUKS encrypted volume header.
  Luks = 4,
  /// NTFS volume boot record.
  Ntfs = 5,
  /// Apple File System container/volume superblock.
  Apfs = 6,
  /// Linux LVM2 physical volume label.
  Lvm2Pv = 7,
  /// Linux ext2/ext3/ext4 superblock.
  Ext = 8,
  /// Btrfs superblock.
  Btrfs = 9,
}

impl Display for ForeignFsKind {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let label = match self {
      Self::Gpt => "GPT",
      Self::Mbr => "MBR",
      Self::Xfs => "XFS",
      Self::Luks => "LUKS",
      Self::Ntfs => "NTFS",
      Self::Apfs => "APFS",
      Self::Lvm2Pv => "LVM2_PV",
      Self::Ext => "ext2/3/4",
      Self::Btrfs => "Btrfs",
    };
    f.write_str(label)
  }
}

/// Errors produced while encoding, decoding, or validating `seg_proto` binary structures.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum SegProtoErr {
  /// Header magic bytes do not match the expected structure.
  #[error("invalid segment protocol magic: {0}")]
  InvalidMagic(&'static str),
  /// Structure format version is unsupported.
  #[error("unsupported segment protocol version: {0}")]
  UnsupportedVersion(u32),
  /// Unknown incompatible feature flags were set by a newer writer.
  #[error("incompatible feature flags: 0x{0:08x}")]
  IncompatibleFlags(u32),
  /// Header or payload CRC32C checksum mismatch.
  #[error("segment protocol checksum mismatch")]
  ChecksumMismatch,
  /// Input buffer is shorter than required by the binary header.
  #[error("truncated buffer: need {need} bytes, got {got}")]
  Truncated {
    /// Minimum bytes required.
    need: u32,
    /// Actual bytes provided.
    got: u32,
  },
  /// Header field contains an invalid alignment, codec, or offset.
  #[error("invalid segment protocol field: {0}")]
  InvalidField(&'static str),
  /// Corrupt or truncated `icode` TLV extension payload.
  #[error("corrupt seal metadata extension")]
  CorruptExtTlv,
}

/// Errors raised when inspecting a raw block device prior to formatting.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum FormatGuardError {
  /// Provided device header buffer is smaller than the 256 KiB guard window.
  #[error("raw volume header too small: need {need} bytes, got {got}")]
  BufferTooSmall {
    /// Required guard size in bytes.
    need: u32,
    /// Provided buffer size in bytes.
    got: u32,
  },
  /// Existing AnyDB superblock signature found at one of the redundant slots.
  #[error("existing AnyDB superblock detected at offset 0x{slot_offset:x}")]
  ExistingAnyDbSuperblock {
    /// Byte offset where the superblock signature was found.
    slot_offset: u64,
  },
  /// Foreign partition table or filesystem signature detected.
  #[error("foreign {kind} signature detected at offset 0x{offset:x}")]
  ForeignSignature {
    /// Identified filesystem or partition format.
    kind: ForeignFsKind,
    /// Byte offset of the signature.
    offset: u64,
  },
  /// Unrecognized non-zero residual data detected in the first 256 KiB.
  #[error("non-zero residual bytes on raw volume at offset 0x{first_nonzero_offset:x}")]
  NonZeroResidualData {
    /// Offset of the first non-zero byte.
    first_nonzero_offset: u64,
  },
}

const _: [(); 1] = [(); (size_of::<SegProtoErr>() <= 24) as usize];
const _: [(); 1] = [(); (size_of::<FormatGuardError>() <= 24) as usize];
