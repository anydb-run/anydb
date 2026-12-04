//! Errors crossing the gRPC transport.

use anydb_base::TimeoutKind;
use hio::IoError;
use prost::{DecodeError, EncodeError};
use thiserror::Error;

/// gRPC status returned by a server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrpcStatus {
  /// Status code from the `grpc-status` trailer.
  pub code: i32,
  /// Human readable message from the `grpc-message` trailer.
  pub message: String,
}

/// gRPC status code for success.
pub const STATUS_OK: i32 = 0;
/// gRPC status code for a cancelled call.
pub const STATUS_CANCELLED: i32 = 1;
/// gRPC status code for an unknown failure.
pub const STATUS_UNKNOWN: i32 = 2;
/// gRPC status code for a deadline exceeded.
pub const STATUS_DEADLINE_EXCEEDED: i32 = 4;
/// gRPC status code for an unavailable server.
pub const STATUS_UNAVAILABLE: i32 = 14;

/// Failure of one gRPC call or of the connection underneath it.
#[derive(Debug, Error)]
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
  /// HPACK block could not be encoded or decoded.
  #[error("hpack: {0}")]
  Hpack(String),
  /// Peer violated the HTTP/2 or gRPC framing.
  #[error("protocol: {0}")]
  Protocol(&'static str),
  /// Server replied with a non-zero status.
  #[error("grpc status {0:?}")]
  Status(GrpcStatus),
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
