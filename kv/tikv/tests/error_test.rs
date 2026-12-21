//! Authoritative `KvError` SQLSTATE, retry and timeout classification.

use std::io;

use anydb_base::{Error as BaseError, FlowError, TimeoutKind};
use anydb_grpc::{GrpcError, GrpcStatus};
use anydb_kv::{KvError, TiKvClient};
use anydb_kv_proto::kvrpcpb::KeyError;
use anydb_tuple::Error;
use hio::IoError;

fn grpc_status(code: i32) -> GrpcError {
  GrpcError::Status(Box::new(GrpcStatus {
    code,
    message: String::new(),
  }))
}

#[test]
fn error_classification_is_lossless_for_every_layer() {
  let case_li = [
    (KvError::Timeout(TimeoutKind::Statement), "57014"),
    (KvError::Timeout(TimeoutKind::Lock), "55P03"),
    (KvError::Conflict, "40001"),
    (KvError::Undetermined, "58030"),
    (KvError::Deadlock, "40P01"),
    (KvError::CommitTsExpired, "40001"),
    (KvError::TxnNotFound, "40001"),
    (KvError::TxnLockNotFound, "40001"),
    (KvError::LockUpgradeConflict, "40001"),
    (KvError::SharedLockLost, "40001"),
    (
      KvError::IncompatibleRequest(Box::new(anydb_kv::IncompatibleInfo {
        reason: 1,
        message: String::from("unsupported"),
        provided: 2,
        min_compatible: 0,
        max_compatible: 1,
      })),
      "58030",
    ),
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
    (KvError::Base(BaseError::Deadlock), "40P01"),
    // IO failures keep the transport layer's SQLSTATE and expose the concrete
    // kind that the retry matrix reads.
    (
      KvError::Base(BaseError::Io(io::Error::from(
        io::ErrorKind::ConnectionReset,
      ))),
      "58030",
    ),
    (
      KvError::Base(BaseError::Io(io::Error::other("io"))),
      "58030",
    ),
    (
      KvError::Base(BaseError::Timeout(TimeoutKind::Statement)),
      "57014",
    ),
    (KvError::Grpc(GrpcError::Closed), "58030"),
    (KvError::Grpc(GrpcError::Unavailable), "58030"),
    (KvError::Grpc(grpc_status(14)), "58030"),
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

  // The retry class must survive the same layer crossing as the SQLSTATE.
  let retry_li = [
    (KvError::Grpc(GrpcError::Closed), true),
    (KvError::Grpc(GrpcError::Unavailable), true),
    (KvError::Grpc(grpc_status(14)), true),
    (KvError::Base(BaseError::Conflict), true),
    (KvError::Base(BaseError::Deadlock), true),
    (KvError::LockUpgradeConflict, true),
    (KvError::SharedLockLost, false),
    (KvError::Undetermined, false),
    (
      KvError::IncompatibleRequest(Box::new(anydb_kv::IncompatibleInfo {
        reason: 1,
        message: String::new(),
        provided: 2,
        min_compatible: 0,
        max_compatible: 1,
      })),
      false,
    ),
    // A reset connection is worth replaying; an unrelated IO failure is final.
    (
      KvError::Base(BaseError::Io(io::Error::from(
        io::ErrorKind::ConnectionReset,
      ))),
      true,
    ),
    (KvError::Base(BaseError::Io(io::Error::other("io"))), false),
    (
      KvError::Base(BaseError::Timeout(TimeoutKind::Statement)),
      false,
    ),
  ];
  for (error, retryable) in retry_li {
    let state = error.sqlstate();
    let actual = error.is_retryable();
    assert_eq!(state, BaseError::from(error).sqlstate());
    assert_eq!(actual, retryable);
  }

  // `BaseError` has no unique-violation category, so `AlreadyExist` is the one
  // failure whose SQLSTATE is not lossless across the base conversion.
  assert_eq!(KvError::AlreadyExist.sqlstate(), "23505");
  assert!(matches!(
    BaseError::from(KvError::AlreadyExist),
    BaseError::Conflict
  ));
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
    KvError::AlreadyExist,
    KvError::Undetermined,
  ] {
    assert!(!error.is_retryable());
  }
  assert_eq!(KvError::AlreadyExist.timeout_kind(), None);
  assert_eq!(
    KvError::Timeout(TimeoutKind::IdleSession).timeout_kind(),
    Some(TimeoutKind::IdleSession)
  );
  assert_eq!(
    KvError::Grpc(GrpcError::Timeout(TimeoutKind::Lock)).timeout_kind(),
    Some(TimeoutKind::Lock)
  );
  assert_eq!(KvError::Conflict.timeout_kind(), None);
  // An expired deadline needs a renewed budget and must not be replayed by the
  // PD leader-following loop.
  assert!(!KvError::Grpc(GrpcError::Timeout(TimeoutKind::Statement)).is_retryable());
  assert!(!KvError::Grpc(grpc_status(4)).is_retryable());
  assert_eq!(
    KvError::Grpc(grpc_status(4)).timeout_kind(),
    Some(TimeoutKind::Statement)
  );
  assert_eq!(KvError::Grpc(grpc_status(1)).timeout_kind(), None);
  for code in [8, 10, 14] {
    assert!(KvError::Grpc(grpc_status(code)).is_retryable());
  }
}

#[test]
fn grpc_failure_keeps_its_base_category() {
  let closed = BaseError::from(KvError::Grpc(GrpcError::Closed));
  assert!(matches!(
    closed,
    BaseError::Io(ref err) if err.kind() == io::ErrorKind::ConnectionReset
  ));
  assert_eq!(closed.sqlstate(), "58030");

  let unavailable = BaseError::from(KvError::Grpc(GrpcError::Unavailable));
  assert!(matches!(
    unavailable,
    BaseError::Io(ref err) if err.kind() == io::ErrorKind::ConnectionAborted
  ));
  assert_eq!(unavailable.sqlstate(), "58030");

  let cancelled = BaseError::from(KvError::Grpc(grpc_status(1)));
  assert!(matches!(cancelled, BaseError::Canceled));
  assert_eq!(cancelled.sqlstate(), "57014");

  let deadline = BaseError::from(KvError::Grpc(grpc_status(4)));
  assert!(matches!(
    deadline,
    BaseError::Timeout(TimeoutKind::Statement)
  ));
  assert_eq!(deadline.sqlstate(), "57014");

  let unavailable_status = BaseError::from(KvError::Grpc(grpc_status(14)));
  assert!(matches!(
    unavailable_status,
    BaseError::Io(ref err) if err.kind() == io::ErrorKind::ConnectionAborted
  ));
  assert_eq!(unavailable_status.sqlstate(), "58030");

  assert!(matches!(
    BaseError::from(KvError::Grpc(grpc_status(3))),
    BaseError::Internal(_)
  ));
  assert_eq!(
    BaseError::from(KvError::Grpc(GrpcError::Protocol("bad"))).sqlstate(),
    "08P01"
  );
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

#[test]
fn structured_txn_lock_not_found_wins_over_retryable_text() {
  let error = KeyError {
    retryable: "txn lock not found".to_owned(),
    txn_lock_not_found: Some(Box::default()),
    ..KeyError::default()
  };
  assert!(matches!(
    TiKvClient::key_error(error),
    KvError::TxnLockNotFound
  ));
}
