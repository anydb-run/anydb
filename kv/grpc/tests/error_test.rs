//! gRPC retry classification and SQLSTATE mapping.

use anydb_base::TimeoutKind;
use anydb_grpc::{GrpcError, GrpcStatus};

fn status(code: i32) -> GrpcError {
  GrpcError::Status(Box::new(GrpcStatus {
    code,
    message: String::new(),
  }))
}

#[test]
fn expired_deadline_is_never_replayed() {
  assert!(!GrpcError::Timeout(TimeoutKind::Statement).is_retryable());
  assert!(!GrpcError::Timeout(TimeoutKind::Transaction).is_retryable());
  let deadline = status(4);
  assert!(deadline.is_timeout());
  assert!(!deadline.is_retryable());
  // An expired deadline must not be masked as a transient connection failure.
  assert!(!status(4).is_retryable());
}

#[test]
fn only_transient_status_stays_replayable() {
  // `RESOURCE_EXHAUSTED`, `ABORTED` and `UNAVAILABLE` are transient.
  for code in [8, 10, 14] {
    assert!(status(code).is_retryable(), "status {code} must retry");
  }
  for code in [1, 2, 3, 4, 13] {
    assert!(!status(code).is_retryable(), "status {code} must not retry");
  }
  assert!(GrpcError::Closed.is_retryable());
  assert!(GrpcError::Unavailable.is_retryable());
  assert!(!GrpcError::Protocol("bad frame").is_retryable());
}

#[test]
fn cancelled_and_deadline_status_map_to_query_canceled() {
  assert_eq!(status(1).sqlstate(), "57014");
  assert_eq!(status(4).sqlstate(), "57014");
  assert_eq!(status(14).sqlstate(), "58030");
  // A closed or unavailable connection is an I/O failure on every layer.
  assert_eq!(GrpcError::Closed.sqlstate(), "58030");
  assert_eq!(GrpcError::Unavailable.sqlstate(), "58030");
  assert_eq!(status(2).sqlstate(), "XX000");
  assert_eq!(
    GrpcError::Timeout(TimeoutKind::Transaction).sqlstate(),
    "25P04"
  );
}
