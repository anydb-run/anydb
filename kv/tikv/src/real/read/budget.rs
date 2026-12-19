//! Read projection, request byte budget and scan row limits.

use anydb_grpc::GrpcError;

use crate::{
  backend::SCAN_REQ_ROW_MAX,
  error::{KvError, KvResult},
  keyspace::KeyspaceCodec,
};

/// Output projection of one scan row.
///
/// The projection controls the wire `key_only` flag and converts each raw
/// physical row, so key-only and value scans share routing, retry, accounting
/// and boundary advancement without sharing a result type.
pub(in super::super) trait ScanProjection {
  /// Wire `key_only` request flag.
  const KEY_ONLY: bool;
  /// Proven upper bound of one physical row width, or `None` when the
  /// projection carries unbounded values.
  const ROW_BYTE_MAX: Option<usize>;
  /// One projected row.
  type Out;

  /// Converts one physical row into its logical output.
  fn convert(keyspace: &KeyspaceCodec, key: &[u8], value: Vec<u8>) -> KvResult<Self::Out>;

  /// Logical key of one projected row.
  fn out_key(out: &Self::Out) -> &[u8];

  /// Payload bytes of one projected row.
  fn out_byte(out: &Self::Out) -> usize;
}

/// Projection keeping full values, where an empty vector is a stored value.
pub(in super::super) struct PairProj;

impl ScanProjection for PairProj {
  const KEY_ONLY: bool = false;
  const ROW_BYTE_MAX: Option<usize> = None;
  type Out = (Vec<u8>, Vec<u8>);

  fn convert(keyspace: &KeyspaceCodec, key: &[u8], value: Vec<u8>) -> KvResult<Self::Out> {
    Ok((keyspace.strip_key(key)?.to_vec(), value))
  }

  fn out_key(out: &Self::Out) -> &[u8] {
    &out.0
  }

  fn out_byte(out: &Self::Out) -> usize {
    out.0.len().saturating_add(out.1.len())
  }
}

/// Projection keeping only keys.
pub(in super::super) struct KeyProj;

impl ScanProjection for KeyProj {
  const KEY_ONLY: bool = true;
  const ROW_BYTE_MAX: Option<usize> = Some(SCAN_KEY_BYTE_MAX);
  type Out = Vec<u8>;

  fn convert(keyspace: &KeyspaceCodec, key: &[u8], _value: Vec<u8>) -> KvResult<Self::Out> {
    Ok(keyspace.strip_key(key)?.to_vec())
  }

  fn out_key(out: &Self::Out) -> &[u8] {
    out
  }

  fn out_byte(out: &Self::Out) -> usize {
    out.len()
  }
}

/// Key and value byte budget observed by one region scan request.
pub(in super::super) const SCAN_REQ_BYTE_MAX: usize = 1_usize << 20;
/// gRPC status code for a rejected oversized message.
const STATUS_RESOURCE_EXHAUSTED: i32 = 8;
/// Explicit failure when one single-row scan response still exceeds the
/// gRPC message limit.
pub(in super::super) const SCAN_RESPONSE_TOO_LARGE: &str =
  "scan response exceeds the gRPC message size limit at one row";
/// TiKV's default `storage.max_key_size`, the proven physical key width
/// ceiling enforced on every stored key.
const SCAN_KEY_BYTE_MAX: usize = 8 * 1024;
/// Conservative framing bytes reserved for the response envelope itself.
const SCAN_RESP_PROTO_OVERHEAD: usize = 4 * 1024;
/// Conservative protobuf framing bytes per key/value row.
const SCAN_ROW_PROTO_OVERHEAD: usize = 64;

/// Computes the row count of one region scan request within `byte_max` bytes.
///
/// The count comes from the projection's proven row width ceiling plus fixed
/// protocol overhead, never from previously observed rows. A projection with
/// an unbounded value uses the fixed batch [`SCAN_REQ_ROW_MAX`]: its page bytes
/// are truncated by the caller and an oversized response shrinks the request
/// limit on the next attempt.
pub(in super::super) fn scan_req_limit<P: ScanProjection>(remaining: u32, byte_max: usize) -> u32 {
  let row_cap = match P::ROW_BYTE_MAX {
    None => SCAN_REQ_ROW_MAX,
    Some(row_byte_max) => {
      let usable = byte_max
        .min(SCAN_REQ_BYTE_MAX)
        .saturating_sub(SCAN_RESP_PROTO_OVERHEAD);
      let row_byte = row_byte_max.saturating_add(SCAN_ROW_PROTO_OVERHEAD);
      let fit = usable / row_byte.max(1);
      u32::try_from(fit).map_or(SCAN_REQ_ROW_MAX, |cnt| cnt.min(SCAN_REQ_ROW_MAX))
    }
  };
  remaining.min(row_cap).max(1)
}

/// Whether a transport failure reports that one gRPC message exceeded the
/// configured size limit.
pub(in super::super) fn is_message_too_large(error: &KvError) -> bool {
  match error {
    KvError::Grpc(GrpcError::Protocol(msg)) => matches!(
      *msg,
      "response frame exceeds max_decode_byte_cnt"
        | "decompressed response exceeds max_decode_byte_cnt"
        | "message too large"
        | "frame exceeds maximum size"
    ),
    KvError::Grpc(GrpcError::Status(status)) => {
      if status.code != STATUS_RESOURCE_EXHAUSTED {
        return false;
      }
      let message = status.message.to_ascii_lowercase();
      message.is_empty()
        || message.contains("large")
        || message.contains("exceed")
        || message.contains("length")
        || message.contains("size")
    }
    _ => false,
  }
}

/// Builds the explicit failure for a one-row scan response that still exceeds
/// the gRPC message limit.
pub(in super::super) fn scan_response_too_large() -> KvError {
  KvError::Grpc(GrpcError::Protocol(SCAN_RESPONSE_TOO_LARGE))
}
