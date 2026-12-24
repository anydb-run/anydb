//! Anti-footgun inspection ensuring a raw block device is blank before formatting.

use crate::seg_proto::{
  error::{ForeignFsKind, FormatGuardError},
  wire::{
    SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC, SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET,
  },
};

fn matches_at(buf: &[u8], off: usize, pat: &[u8]) -> bool {
  buf
    .get(off..off.saturating_add(pat.len()))
    .is_some_and(|slice| slice == pat)
}

/// Verifies that the leading 256 KiB of a raw block device contains no AnyDB
/// superblock, no foreign filesystem or partition signature, and no non-zero
/// residual bytes before formatting a fresh volume.
pub fn verify_raw_volume_safe_to_format(head: &[u8]) -> Result<(), FormatGuardError> {
  if head.len() < SUPERBLOCK_GUARD_SIZE {
    return Err(FormatGuardError::BufferTooSmall {
      need: SUPERBLOCK_GUARD_SIZE as u32,
      got: head.len().min(u32::MAX as usize) as u32,
    });
  }
  let guard = &head[..SUPERBLOCK_GUARD_SIZE];

  let slot_a = SUPERBLOCK_SLOT_A_OFFSET as usize;
  if matches_at(guard, slot_a, &SUPERBLOCK_MAGIC) {
    return Err(FormatGuardError::ExistingAnyDbSuperblock {
      slot_offset: SUPERBLOCK_SLOT_A_OFFSET,
    });
  }
  let slot_b = SUPERBLOCK_SLOT_B_OFFSET as usize;
  if matches_at(guard, slot_b, &SUPERBLOCK_MAGIC) {
    return Err(FormatGuardError::ExistingAnyDbSuperblock {
      slot_offset: SUPERBLOCK_SLOT_B_OFFSET,
    });
  }

  struct ForeignCheck<'a> {
    kind: ForeignFsKind,
    offset: usize,
    magic: &'a [u8],
  }

  let foreign_checks: &[ForeignCheck<'_>] = &[
    ForeignCheck {
      kind: ForeignFsKind::Xfs,
      offset: 0,
      magic: b"XFSB",
    },
    ForeignCheck {
      kind: ForeignFsKind::Luks,
      offset: 0,
      magic: b"LUKS\xba\xbe",
    },
    ForeignCheck {
      kind: ForeignFsKind::Ntfs,
      offset: 3,
      magic: b"NTFS    ",
    },
    ForeignCheck {
      kind: ForeignFsKind::Apfs,
      offset: 32,
      magic: b"NXSB",
    },
    ForeignCheck {
      kind: ForeignFsKind::Apfs,
      offset: 32,
      magic: b"APSB",
    },
    ForeignCheck {
      kind: ForeignFsKind::Apfs,
      offset: 0x1000 + 32,
      magic: b"NXSB",
    },
    ForeignCheck {
      kind: ForeignFsKind::Gpt,
      offset: 512,
      magic: b"EFI PART",
    },
    ForeignCheck {
      kind: ForeignFsKind::Gpt,
      offset: 4096,
      magic: b"EFI PART",
    },
    ForeignCheck {
      kind: ForeignFsKind::Lvm2Pv,
      offset: 512,
      magic: b"LABELONE",
    },
    ForeignCheck {
      kind: ForeignFsKind::Lvm2Pv,
      offset: 1024,
      magic: b"LABELONE",
    },
    ForeignCheck {
      kind: ForeignFsKind::Ext,
      offset: 0x438,
      magic: &[0x53, 0xEF],
    },
    ForeignCheck {
      kind: ForeignFsKind::Btrfs,
      offset: 0x10040,
      magic: b"_BHRfS_M",
    },
    ForeignCheck {
      kind: ForeignFsKind::Mbr,
      offset: 510,
      magic: &[0x55, 0xAA],
    },
  ];

  for check in foreign_checks {
    if matches_at(guard, check.offset, check.magic) {
      return Err(FormatGuardError::ForeignSignature {
        kind: check.kind,
        offset: check.offset as u64,
      });
    }
  }

  if let Some(first_nonzero) = guard.iter().position(|&b| b != 0) {
    return Err(FormatGuardError::NonZeroResidualData {
      first_nonzero_offset: first_nonzero as u64,
    });
  }

  Ok(())
}
