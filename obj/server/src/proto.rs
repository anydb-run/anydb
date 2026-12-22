//! `icode` wire protocol messages and structured `ObjErr` status mapping.

use std::io::Error as StdIoError;

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, ObjResult, PutMode};

/// Service identifier for peer object-storage RPCs.
pub const SVC_OBJ: u32 = 0x10;
/// `put(key, data, mode) -> ObjMeta`.
pub const M_PUT: u32 = 1;
/// `get(key) -> bytes`.
pub const M_GET: u32 = 2;
/// `range_read(key, off, len) -> bytes`.
pub const M_RANGE_READ: u32 = 3;
/// `head(key) -> ObjMeta`.
pub const M_HEAD: u32 = 4;
/// `delete(key) -> bool`.
pub const M_DELETE: u32 = 5;
/// `list_prefix(prefix, limit) -> Vec<ObjMeta>`.
pub const M_LIST_PREFIX: u32 = 6;
/// `fence_epoch(scope, epoch) -> Epoch`.
pub const M_FENCE_EPOCH: u32 = 7;
/// `list_page(prefix, start_after, limit) -> ListPage`.
pub const M_LIST_PAGE: u32 = 8;
/// Bidirectional chunked upload stream with credit-based backpressure.
pub const M_PUT_STREAM: u32 = 9;
/// Bidirectional chunked download stream with credit-based backpressure.
pub const M_GET_STREAM: u32 = 10;
/// `query_idem(idem_key) -> ObjIdemQueryResp`.
pub const M_QUERY_IDEM: u32 = 11;

/// Idempotency state: unknown or expired.
pub const IDEM_UNKNOWN: u8 = 0;
/// Idempotency state: first attempt currently executing.
pub const IDEM_IN_FLIGHT: u8 = 1;
/// Idempotency state: committed with success.
pub const IDEM_DONE_OK: u8 = 2;
/// Idempotency state: committed with deterministic error.
pub const IDEM_DONE_ERR: u8 = 3;

pub const ERR_NOT_FOUND: u16 = 1;
pub const ERR_ALREADY_EXISTS: u16 = 2;
pub const ERR_STALE_EPOCH: u16 = 3;
pub const ERR_CORRUPT: u16 = 4;
pub const ERR_INVALID_RANGE: u16 = 5;
pub const ERR_INVALID_KEY: u16 = 6;
pub const ERR_IO: u16 = 7;
pub const ERR_INVALID_ARG: u16 = 8;
pub const ERR_PAYLOAD_TOO_LARGE: u16 = 9;
pub const ERR_PROTOCOL: u16 = 10;
pub const ERR_CANCELLED: u16 = 11;
pub const ERR_BACKEND: u16 = 12;

fn encode_mode_fields(mode: &PutMode) -> (u8, String, u64) {
  match mode {
    PutMode::Overwrite => (0, String::new(), 0),
    PutMode::IfAbsent => (1, String::new(), 0),
    PutMode::Fence { scope, epoch } => (2, scope.as_ref().to_owned(), epoch.0),
  }
}

fn decode_mode_fields(tag: u8, fence_scope: &str, fence_epoch: u64) -> ObjResult<PutMode> {
  match tag {
    0 => Ok(PutMode::Overwrite),
    1 => Ok(PutMode::IfAbsent),
    2 => Ok(PutMode::Fence {
      scope: fence_scope.into(),
      epoch: Epoch(fence_epoch),
    }),
    other => Err(ObjErr::Protocol(format!("unknown PutMode tag {other}").into())),
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutReq {
  pub key: String,
  pub data: Vec<u8>,
  /// `0 = Overwrite`, `1 = IfAbsent`, `2 = Fence`.
  pub mode: u8,
  pub fence_scope: String,
  pub fence_epoch: u64,
}

impl PutReq {
  pub fn from_args(key: &ObjKey, data: &[u8], mode: &PutMode) -> Self {
    let (m, fence_scope, fence_epoch) = encode_mode_fields(mode);
    Self {
      key: key.as_str().to_owned(),
      data: data.to_vec(),
      mode: m,
      fence_scope,
      fence_epoch,
    }
  }

  /// Strictly decodes `mode`, rejecting unknown tags without defaulting.
  pub fn to_mode(&self) -> ObjResult<PutMode> {
    decode_mode_fields(self.mode, &self.fence_scope, self.fence_epoch)
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct MetaMsg {
  pub key: String,
  pub size_byte: u64,
  pub etag: u64,
  pub crc32c: u32,
  pub epoch: u64,
  pub version: u64,
}

impl MetaMsg {
  pub fn from_meta(m: &ObjMeta) -> Self {
    Self {
      key: m.key.as_str().to_owned(),
      size_byte: m.size_byte,
      etag: m.etag,
      crc32c: m.crc32c,
      epoch: m.epoch.0,
      version: m.version,
    }
  }

  pub fn into_meta(self) -> ObjResult<ObjMeta> {
    Ok(ObjMeta {
      key: ObjKey::parse(&self.key)?,
      size_byte: self.size_byte,
      etag: self.etag,
      crc32c: self.crc32c,
      epoch: Epoch(self.epoch),
      version: self.version,
    })
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct KeyReq {
  pub key: String,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct BytesResp {
  pub data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct RangeReq {
  pub key: String,
  pub off: u64,
  pub len: u32,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct DeleteResp {
  pub deleted: bool,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct ListReq {
  pub prefix: String,
  pub limit: u32,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct ListResp {
  pub item_li: Vec<MetaMsg>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct ListPageReqMsg {
  pub prefix: String,
  pub start_after: Option<String>,
  pub limit: u32,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct ListPageRespMsg {
  pub item_li: Vec<MetaMsg>,
  pub next_cursor: Option<String>,
  pub truncated: bool,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct FenceReq {
  pub scope: String,
  pub epoch: u64,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct FenceResp {
  pub epoch: u64,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutStreamInitMsg {
  pub key: String,
  pub mode: u8,
  pub fence_scope: String,
  pub fence_epoch: u64,
  pub chunk_byte: u32,
  pub max_inflight: u8,
}

impl PutStreamInitMsg {
  pub fn from_args(key: &ObjKey, mode: &PutMode, chunk_byte: usize, max_inflight: usize) -> Self {
    let (m, fence_scope, fence_epoch) = encode_mode_fields(mode);
    Self {
      key: key.as_str().to_owned(),
      mode: m,
      fence_scope,
      fence_epoch,
      chunk_byte: chunk_byte as u32,
      max_inflight: max_inflight as u8,
    }
  }

  pub fn to_mode(&self) -> ObjResult<PutMode> {
    decode_mode_fields(self.mode, &self.fence_scope, self.fence_epoch)
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutChunkMsg {
  pub seq: u64,
  pub data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutCommitMsg {
  pub total_bytes: u64,
  pub chunk_cnt: u64,
  pub crc32c: u32,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct StreamCreditMsg {
  pub grant: u32,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct GetStreamInitMsg {
  pub key: String,
  pub has_range: bool,
  pub off: u64,
  pub len: u32,
  pub chunk_byte: u32,
  pub max_inflight: u8,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct GetChunkMsg {
  pub seq: u64,
  pub data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct GetEndMsg {
  pub total_bytes: u64,
  pub chunk_cnt: u64,
}

/// Maps an [`ObjErr`] to a compact `(code, detail)` pair for `RespErr`.
pub fn encode_obj_err(err: &ObjErr) -> (u16, String) {
  match err {
    ObjErr::NotFound => (ERR_NOT_FOUND, String::new()),
    ObjErr::AlreadyExists => (ERR_ALREADY_EXISTS, String::new()),
    ObjErr::StaleEpoch { expected, actual } => {
      (ERR_STALE_EPOCH, format!("{}:{}", expected.0, actual.0))
    }
    ObjErr::Corrupt { expected, actual } => (ERR_CORRUPT, format!("{expected}:{actual}")),
    ObjErr::InvalidRange => (ERR_INVALID_RANGE, String::new()),
    ObjErr::InvalidKey => (ERR_INVALID_KEY, String::new()),
    ObjErr::InvalidArg(msg) => (ERR_INVALID_ARG, msg.as_ref().to_owned()),
    ObjErr::PayloadTooLarge { limit, actual } => (ERR_PAYLOAD_TOO_LARGE, format!("{limit}:{actual}")),
    ObjErr::Protocol(msg) => (ERR_PROTOCOL, msg.as_ref().to_owned()),
    ObjErr::Cancelled => (ERR_CANCELLED, String::new()),
    ObjErr::Io(e) => (ERR_IO, e.to_string()),
    ObjErr::Backend(msg) => (ERR_BACKEND, msg.as_ref().to_owned()),
  }
}

fn parse_pair_u64(code: u16, msg: &str) -> ObjResult<(u64, u64)> {
  let Some((a, b)) = msg.split_once(':') else {
    return Err(ObjErr::Protocol(
      format!("malformed error payload for code {code}: {msg}").into(),
    ));
  };
  let first = a.parse::<u64>().map_err(|_| {
    ObjErr::Protocol(format!("invalid first integer for code {code}: {msg}").into())
  })?;
  let second = b.parse::<u64>().map_err(|_| {
    ObjErr::Protocol(format!("invalid second integer for code {code}: {msg}").into())
  })?;
  Ok((first, second))
}

fn parse_pair_u32(code: u16, msg: &str) -> ObjResult<(u32, u32)> {
  let (a, b) = parse_pair_u64(code, msg)?;
  let first = u32::try_from(a).map_err(|_| {
    ObjErr::Protocol(format!("out-of-range first u32 for code {code}: {msg}").into())
  })?;
  let second = u32::try_from(b).map_err(|_| {
    ObjErr::Protocol(format!("out-of-range second u32 for code {code}: {msg}").into())
  })?;
  Ok((first, second))
}

/// Decodes a `(code, detail)` pair from `RespErr` back into [`ObjErr`].
///
/// Rejects unknown status codes and malformed numeric details as [`ObjErr::Protocol`]
/// instead of substituting zero.
pub fn decode_obj_err(code: u16, msg: &str) -> ObjErr {
  match code {
    ERR_NOT_FOUND => ObjErr::NotFound,
    ERR_ALREADY_EXISTS => ObjErr::AlreadyExists,
    ERR_STALE_EPOCH => match parse_pair_u64(code, msg) {
      Ok((exp, act)) => ObjErr::StaleEpoch {
        expected: Epoch(exp),
        actual: Epoch(act),
      },
      Err(err) => err,
    },
    ERR_CORRUPT => match parse_pair_u32(code, msg) {
      Ok((exp, act)) => ObjErr::Corrupt {
        expected: exp,
        actual: act,
      },
      Err(err) => err,
    },
    ERR_INVALID_RANGE => ObjErr::InvalidRange,
    ERR_INVALID_KEY => ObjErr::InvalidKey,
    ERR_INVALID_ARG => ObjErr::InvalidArg(msg.into()),
    ERR_PAYLOAD_TOO_LARGE => match parse_pair_u64(code, msg) {
      Ok((limit, actual)) => {
        let Ok(limit) = usize::try_from(limit) else {
          return ObjErr::Protocol(
            format!("out-of-range limit for code {code}: {msg}").into(),
          );
        };
        let Ok(actual) = usize::try_from(actual) else {
          return ObjErr::Protocol(
            format!("out-of-range actual for code {code}: {msg}").into(),
          );
        };
        ObjErr::PayloadTooLarge { limit, actual }
      }
      Err(err) => err,
    },
    ERR_PROTOCOL => ObjErr::Protocol(msg.into()),
    ERR_CANCELLED => ObjErr::Cancelled,
    ERR_IO => ObjErr::Io(Box::new(StdIoError::other(msg.to_owned()))),
    ERR_BACKEND => ObjErr::Backend(msg.into()),
    _ => ObjErr::Protocol(format!("unknown obj error code {code}: {msg}").into()),
  }
}

/// Request message for `M_QUERY_IDEM`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct ObjIdemQueryReq {
  /// Idempotency key to inspect.
  pub idem_key: u64,
}

/// Response message for `M_QUERY_IDEM`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct ObjIdemQueryResp {
  /// Lifecycle state (`IDEM_UNKNOWN` / `IDEM_IN_FLIGHT` / `IDEM_DONE_OK` / `IDEM_DONE_ERR`).
  pub state: u8,
  /// Status code when `state == IDEM_DONE_ERR`.
  pub err_code: u16,
  /// Error detail when `state == IDEM_DONE_ERR`.
  pub err_msg: String,
}
