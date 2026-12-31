//! Tests for SY1_44 structured `ObjErr` variants and RV4_04 `CodecTier` mapping.

use core::mem::size_of;
use std::io::Error as StdIoError;

use anydb_spi_obj::{CodecKind, CodecTier, ObjErr};
use anydb_spi_type::Epoch;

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
fn obj_err_transient_classification_ignores_message_text() {
  let structured_transient = [
    ObjErr::QuorumUnavailable("unrelated quorum text"),
    ObjErr::UnresolvedPrepare("unrelated prepare text"),
  ];
  for err in &structured_transient {
    assert!(
      err.is_transient_conflict(),
      "expected structured transient: {err:?}"
    );
  }

  // Legacy substring wording inside a terminal backend error must stay terminal.
  let legacy_text = ObjErr::Backend(
    "unresolved prepare wal quorum wal prepared slot active lease not expired".into(),
  );
  assert!(!legacy_text.is_transient_conflict());
}

#[test]
fn obj_err_retryable_classification() {
  let retryable = [
    ObjErr::Io(Box::new(StdIoError::other("transient"))),
    ObjErr::PeerDraining,
    ObjErr::RpcTransport("connection reset".into()),
    ObjErr::RpcTransient("overloaded"),
    ObjErr::QuorumUnavailable("quorum unavailable"),
    ObjErr::UnresolvedPrepare("prepare pending"),
  ];
  for err in &retryable {
    assert!(err.is_retryable(), "expected retryable: {err:?}");
  }
  let deterministic = [
    ObjErr::NotFound,
    ObjErr::AlreadyExists,
    ObjErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    },
    ObjErr::Corrupt {
      expected: 1,
      actual: 2,
    },
    ObjErr::InvalidKey,
    ObjErr::InvalidArg("bad arg".into()),
    ObjErr::Cancelled,
    ObjErr::Protocol("bad wire".into()),
    ObjErr::Backend("fatal".into()),
  ];
  for err in &deterministic {
    assert!(!err.is_retryable(), "expected deterministic: {err:?}");
  }
}

#[test]
fn codec_kind_maps_to_canonical_tier() {
  assert_eq!(CodecKind::Raw.codec_tier(), CodecTier::Hot);
  assert_eq!(CodecKind::Lz4Fast.codec_tier(), CodecTier::Hot);
  assert_eq!(CodecKind::MzstdFrame.codec_tier(), CodecTier::Warm);
  assert_eq!(CodecKind::MzstdSolidSubBlock.codec_tier(), CodecTier::Cold);
}
