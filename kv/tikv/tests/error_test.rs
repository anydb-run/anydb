//! Authoritative `KvError` SQLSTATE, retry and timeout classification.

use std::io;

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_flow::FlowError;
use anydb_grpc::GrpcError;
use anydb_kv::KvError;
use anydb_tuple::Error;
use hio::IoError;

#[test]
fn error_classification_is_lossless_for_every_layer() {
  let case_li = [
    (KvError::Timeout(TimeoutKind::Statement), "57014"),
    (KvError::Timeout(TimeoutKind::Lock), "55P03"),
    (KvError::Conflict, "40001"),
    (KvError::Deadlock, "40P01"),
    (KvError::CommitTsExpired, "40001"),
    (KvError::TxnNotFound, "40001"),
    (KvError::TxnLockNotFound, "40001"),
    (KvError::PrimaryMismatch, "40001"),
    (KvError::Flow(FlowError::Canceled), "57014"),
    (KvError::Flow(FlowError::RetryExhausted), "54000"),
    (
      KvError::Grpc(GrpcError::Timeout(TimeoutKind::Transaction)),
      "25P04",
    ),
    (KvError::Tuple(Error::VarInt), "22000"),
    // A wrapped tuple failure keeps its own class instead of collapsing to a
    // generic data exception.
    (KvError::Tuple(Error::Temporal("date")), "22023"),
    (KvError::Tuple(Error::VectorNotFinite(0)), "22003"),
    (KvError::Base(BaseError::Conflict), "40001"),
    (KvError::InvalidKeyspace("missing"), "42501"),
    (KvError::UnsafeDestroyRejected("range"), "42501"),
    (KvError::RegionError("stale"), "58030"),
    (KvError::DataNotReady, "58030"),
    (KvError::Coprocessor("failed"), "58030"),
    (KvError::Cdc("failed"), "58030"),
  ];
  for (error, sqlstate) in case_li {
    assert_eq!(error.sqlstate(), sqlstate);
    // The base-layer conversion keeps the same code for every representable
    // failure.
    assert_eq!(BaseError::from(error).sqlstate(), sqlstate);
  }
}

#[test]
fn retry_and_timeout_kind_follow_the_recovery_class() {
  for error in [
    KvError::Conflict,
    KvError::Deadlock,
    KvError::CommitTsExpired,
    KvError::RegionError("stale"),
  ] {
    assert!(error.is_retryable());
  }
  for error in [
    KvError::Timeout(TimeoutKind::Statement),
    KvError::InvalidKeyspace("missing"),
    KvError::Coprocessor("failed"),
  ] {
    assert!(!error.is_retryable());
  }
  assert_eq!(
    KvError::Timeout(TimeoutKind::IdleSession).timeout_kind(),
    Some(TimeoutKind::IdleSession)
  );
  assert_eq!(
    KvError::Grpc(GrpcError::Timeout(TimeoutKind::Lock)).timeout_kind(),
    Some(TimeoutKind::Lock)
  );
  assert_eq!(KvError::Conflict.timeout_kind(), None);
}

#[test]
fn base_conversion_keeps_the_sqlstate_of_each_supported_class() {
  let io_err = IoError::from(io::Error::new(io::ErrorKind::TimedOut, "timed out"));
  let grpc_li = [
    GrpcError::Timeout(TimeoutKind::Statement),
    GrpcError::Io(io_err),
    GrpcError::Protocol("bad frame"),
  ];
  for inner in grpc_li {
    let kv = KvError::Grpc(inner);
    let sqlstate = kv.sqlstate();
    assert_eq!(BaseError::from(kv).sqlstate(), sqlstate);
  }
}
