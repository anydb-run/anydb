//! Tests for SY1_44 structured `ObjErr` variants and RV4_04 `CodecTier` mapping.

use core::mem::size_of;

use anydb_spi_obj::{CodecKind, CodecTier, ObjErr};

#[test]
fn obj_err_size_and_transient_classification() {
  assert!(size_of::<ObjErr>() <= 24);

  let transient = [
    ObjErr::AlreadyExists,
    ObjErr::VersionConflict {
      expected: 1,
      actual: 2,
    },
    ObjErr::QuorumUnavailable("wal quorum unreachable"),
    ObjErr::UnresolvedPrepare("wal unresolved prepare pending timeout"),
  ];
  for err in &transient {
    assert!(err.is_transient_conflict(), "expected transient: {err:?}");
  }

  let non_transient = [
    ObjErr::NotFound,
    ObjErr::InvalidKey,
    ObjErr::InvalidRange,
    ObjErr::InvalidArg("bad arg".into()),
    ObjErr::Cancelled,
    ObjErr::Corrupt {
      expected: 1,
      actual: 2,
    },
    ObjErr::Backend("fatal disk failure".into()),
  ];
  for err in &non_transient {
    assert!(
      !err.is_transient_conflict(),
      "expected non-transient: {err:?}"
    );
  }
}

#[test]
fn codec_kind_maps_to_canonical_tier() {
  assert_eq!(CodecKind::Raw.codec_tier(), CodecTier::Hot);
  assert_eq!(CodecKind::Lz4Fast.codec_tier(), CodecTier::Hot);
  assert_eq!(CodecKind::MzstdFrame.codec_tier(), CodecTier::Warm);
  assert_eq!(CodecKind::MzstdSolidSubBlock.codec_tier(), CodecTier::Cold);
}
