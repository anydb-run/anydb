//! Errors crossing the gRPC transport.

use core::mem::size_of;

use anydb_base::{
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_IO_ERROR, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED,
  TimeoutKind,
};
use hio::IoError;
use prost::{DecodeError, EncodeError};
use thiserror::Error;

/// gRPC status code for success.
pub(crate) const STATUS_OK: i32 = 0;
/// gRPC status code for a cancelled call.
pub(crate) const STATUS_CANCELLED: i32 = 1;
/// gRPC status code for an unknown failure.
pub(crate) const STATUS_UNKNOWN: i32 = 2;
/// gRPC status code for a deadline exceeded.
pub(crate) const STATUS_DEADLINE_EXCEEDED: i32 = 4;
/// gRPC status code for an unavailable server.
pub(crate) const STATUS_UNAVAILABLE: i32 = 14;

/// gRPC status returned by a server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrpcStatus {
  /// Status code from the `grpc-status` trailer.
  pub code: i32,
  /// Human readable message from the `grpc-message` trailer.
  pub message: String,
}

impl GrpcStatus {
  /// Whether this status code allows replaying the call.
  ///
  /// An expired deadline is final: replaying it would outlive the caller's
  /// budget, so only the transient server-side statuses stay replayable.
  const fn retryable_code(code: i32) -> bool {
    matches!(
      code,
      8 /* RESOURCE_EXHAUSTED */ | 10 /* ABORTED */ | STATUS_UNAVAILABLE
    )
  }
}

/// Failure of one gRPC call or of the connection underneath it.
#[derive(Clone, Debug, Error)]
pub enum GrpcError {
  /// Transport failure.
  #[error(transparent)]
  Io(#[from] IoError),
  /// Request could not be encoded.
  #[error(transparent)]
  Encode(#[from] EncodeError),
  /// Response could not be decoded.
  #[error(transparent)]
  Decode(#[from] DecodeError),
  /// Peer violated the HTTP/2 or gRPC framing.
  #[error("protocol: {0}")]
  Protocol(&'static str),
  /// Server replied with a non-zero status.
  #[error("grpc status {0:?}")]
  Status(Box<GrpcStatus>),
  /// Stream or connection is gone.
  #[error("connection closed")]
  Closed,
  /// Connection or stream cannot serve the call right now.
  #[error("service unavailable")]
  Unavailable,
  /// Deadline from the caller budget expired.
  #[error("deadline exceeded: {0:?}")]
  Timeout(TimeoutKind),
}

impl GrpcError {
  /// Wraps one server status, folding `UNAVAILABLE` into the connection-level
  /// classification so every caller retries it the same way.
  #[inline]
  pub(crate) fn status(status: GrpcStatus) -> Self {
    if status.code == STATUS_UNAVAILABLE {
      return Self::Unavailable;
    }
    Self::Status(Box::new(status))
  }

  /// Whether replaying the call may succeed.
  ///
  /// A protocol violation, an encode or decode failure is permanent. A closed
  /// or unavailable connection and the transient gRPC status codes are
  /// replayable; an expired deadline is not, because another attempt would
  /// outlive the caller's budget.
  #[inline]
  pub const fn is_retryable(&self) -> bool {
    match self {
      Self::Io(_) | Self::Closed | Self::Unavailable => true,
      Self::Status(status) => GrpcStatus::retryable_code(status.code),
      Self::Timeout(_) | Self::Protocol(_) | Self::Encode(_) | Self::Decode(_) => false,
    }
  }

  /// Whether the call ended because its deadline expired.
  #[inline]
  pub const fn is_timeout(&self) -> bool {
    match self {
      Self::Timeout(_) => true,
      Self::Status(status) => status.code == STATUS_DEADLINE_EXCEEDED,
      _ => false,
    }
  }

  /// PostgreSQL SQLSTATE this failure maps to.
  #[inline]
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Io(_) => SQLSTATE_IO_ERROR,
      Self::Protocol(_) | Self::Encode(_) | Self::Decode(_) => SQLSTATE_PROTOCOL_VIOLATION,
      // A closed or unavailable connection is an I/O failure, matching the
      // `From<KvError> for BaseError` mapping of `Io` to `58030`.
      Self::Closed | Self::Unavailable => SQLSTATE_IO_ERROR,
      Self::Status(status) => {
        if status.code == STATUS_CANCELLED || status.code == STATUS_DEADLINE_EXCEEDED {
          SQLSTATE_QUERY_CANCELED
        } else if status.code == STATUS_UNAVAILABLE {
          SQLSTATE_IO_ERROR
        } else {
          SQLSTATE_INTERNAL_ERROR
        }
      }
    }
  }
}

const _: () = assert!(size_of::<GrpcError>() <= 24);
