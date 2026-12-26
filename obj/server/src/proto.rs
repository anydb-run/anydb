//! `icode` wire protocol messages and structured `ObjErr` status mapping.

use std::io::Error as StdIoError;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, DeleteMatch, FenceReq as SpiFenceReq, ObjErr,
  ObjKey, ObjMeta, ObjResult, PutCond, PutMatch, StreamClass,
};
use anydb_spi_type::Epoch;

/// Wire format version for object RPC messages (v5 adds fenced conditional `DeleteReq`).
pub const OBJ_WIRE_VERSION: u16 = 5;

/// Service identifier for peer object-storage RPCs.
pub const SVC_OBJ: u32 = 0x10;
/// Reserved `drive_id` targeting the logical pool (or single default store) rather than a raw drive slot.
pub const POOL_DRIVE_ID: u16 = u16::MAX;
/// `put(key, data, mode) -> ObjMeta`.
pub const M_PUT: u32 = 1;
/// `get(key) -> bytes`.
pub const M_GET: u32 = 2;
/// `range_read(key, off, len) -> bytes`.
pub const M_RANGE_READ: u32 = 3;
/// `head(key) -> ObjMeta`.
pub const M_HEAD: u32 = 4;
/// `delete(key, cond) -> bool`.
pub const M_DELETE: u32 = 5;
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
/// `describe_drives() -> DescribeDrivesResp`.
pub const M_DESCRIBE_DRIVES: u32 = 12;

/// Idempotency state: unknown or expired.
pub const IDEM_UNKNOWN: u8 = hio_rpc::IDEM_UNKNOWN;
/// Idempotency state: first attempt currently executing.
pub const IDEM_IN_FLIGHT: u8 = hio_rpc::IDEM_IN_FLIGHT;
/// Idempotency state: committed with success.
pub const IDEM_DONE_OK: u8 = hio_rpc::IDEM_DONE_OK;
/// Idempotency state: committed with deterministic error.
pub const IDEM_DONE_ERR: u8 = hio_rpc::IDEM_DONE_ERR;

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
pub const ERR_CHECKSUM_ALG_MISMATCH: u16 = 13;
pub const ERR_UNKNOWN_CHECKSUM_ALG: u16 = 14;
pub const ERR_VERSION_CONFLICT: u16 = 15;

struct WireCond {
  match_tag: u8,
  expected_version: u64,
  has_fence: bool,
  fence_scope: String,
  fence_epoch: u64,
  codec: u8,
  high_entropy_hint: bool,
  stream_class: u8,
}

fn encode_cond_fields(cond: &PutCond) -> WireCond {
  let (match_tag, expected_version) = match cond.match_cond {
    PutMatch::Overwrite => (0, 0),
    PutMatch::IfAbsent => (1, 0),
    PutMatch::IfVersion(ver) => (2, ver),
  };
  let (has_fence, fence_scope, fence_epoch) = match &cond.fence {
    Some(f) => (true, f.scope.as_ref().to_owned(), f.epoch.0),
    None => (false, String::new(), 0),
  };
  WireCond {
    match_tag,
    expected_version,
    has_fence,
    fence_scope,
    fence_epoch,
    codec: cond.codec.tag(),
    high_entropy_hint: cond.high_entropy_hint,
    stream_class: cond.stream_class.tag(),
  }
}

struct WireCondRef<'a> {
  match_tag: u8,
  expected_version: u64,
  has_fence: bool,
  fence_scope: &'a str,
  fence_epoch: u64,
  codec_tag: u8,
  high_entropy_hint: bool,
  stream_class_tag: u8,
}

fn decode_cond_fields(w: WireCondRef<'_>) -> ObjResult<PutCond> {
  let match_cond = match w.match_tag {
    0 => PutMatch::Overwrite,
    1 => PutMatch::IfAbsent,
    2 => PutMatch::IfVersion(w.expected_version),
    other => {
      return Err(ObjErr::Protocol(
        format!("unknown PutMatch tag {other}").into(),
      ));
    }
  };
  let fence = if w.has_fence {
    Some(SpiFenceReq::new(w.fence_scope, Epoch(w.fence_epoch)))
  } else {
    None
  };
  let codec = CodecKind::from_tag(w.codec_tag)
    .ok_or_else(|| ObjErr::Protocol(format!("unknown CodecKind tag {}", w.codec_tag).into()))?;
  let stream_class = StreamClass::from_tag(w.stream_class_tag).ok_or_else(|| {
    ObjErr::Protocol(format!("unknown StreamClass tag {}", w.stream_class_tag).into())
  })?;
  Ok(PutCond {
    fence,
    match_cond,
    codec,
    high_entropy_hint: w.high_entropy_hint,
    stream_class,
  })
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutReq {
  pub drive_id: u16,
  pub wire_ver: u16,
  pub key: String,
  pub data: Vec<u8>,
  /// `0 = Overwrite`, `1 = IfAbsent`, `2 = IfVersion`.
  pub mode: u8,
  pub expected_version: u64,
  pub has_fence: bool,
  pub fence_scope: String,
  pub fence_epoch: u64,
  pub codec: u8,
  pub high_entropy_hint: bool,
  pub stream_class: u8,
  pub checksum_alg: u8,
  pub checksum_val: u32,
}

impl PutReq {
  pub fn from_args(key: &ObjKey, data: &[u8], cond: &PutCond) -> Self {
    Self::from_drive_args(0, key, data, cond)
  }

  pub fn from_drive_args(drive_id: u16, key: &ObjKey, data: &[u8], cond: &PutCond) -> Self {
    Self::from_args_with_checksum(drive_id, key, data, cond, Checksum::crc32c(data))
  }

  pub fn from_args_with_checksum(
    drive_id: u16,
    key: &ObjKey,
    data: &[u8],
    cond: &PutCond,
    checksum: Checksum,
  ) -> Self {
    let w = encode_cond_fields(cond);
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      key: key.as_str().to_owned(),
      data: data.to_vec(),
      mode: w.match_tag,
      expected_version: w.expected_version,
      has_fence: w.has_fence,
      fence_scope: w.fence_scope,
      fence_epoch: w.fence_epoch,
      codec: w.codec,
      high_entropy_hint: w.high_entropy_hint,
      stream_class: w.stream_class,
      checksum_alg: checksum.alg.tag(),
      checksum_val: checksum.value,
    }
  }

  /// Validates wire version, checksum algorithm tag, and payload digest before publishing.
  pub fn validate_wire_and_checksum(&self) -> ObjResult<Checksum> {
    validate_wire_version(self.wire_ver)?;
    let alg = ChecksumAlg::from_tag(self.checksum_alg)?;
    let checksum = Checksum::new(alg, self.checksum_val);
    checksum.verify(&self.data)?;
    Ok(checksum)
  }

  /// Strictly decodes `PutCond`, rejecting unknown tags without defaulting.
  pub fn to_cond(&self) -> ObjResult<PutCond> {
    decode_cond_fields(WireCondRef {
      match_tag: self.mode,
      expected_version: self.expected_version,
      has_fence: self.has_fence,
      fence_scope: &self.fence_scope,
      fence_epoch: self.fence_epoch,
      codec_tag: self.codec,
      high_entropy_hint: self.high_entropy_hint,
      stream_class_tag: self.stream_class,
    })
  }
}

fn validate_wire_version(ver: u16) -> ObjResult<()> {
  if ver != OBJ_WIRE_VERSION {
    return Err(ObjErr::Protocol(
      format!("unsupported obj wire version {ver}, expected {OBJ_WIRE_VERSION}").into(),
    ));
  }
  Ok(())
}

/// Validates wire version on an incoming or outgoing response header.
pub(crate) fn check_wire_version(ver: u16) -> ObjResult<()> {
  validate_wire_version(ver)
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct MetaMsg {
  pub wire_ver: u16,
  pub key: String,
  pub size_byte: u64,
  pub etag: u64,
  pub checksum_alg: u8,
  pub checksum_val: u32,
  pub epoch: u64,
  pub version: u64,
  pub codec: u8,
  pub high_entropy_hint: bool,
  pub stream_class: u8,
}

impl MetaMsg {
  pub fn from_meta(m: &ObjMeta) -> Self {
    Self {
      wire_ver: OBJ_WIRE_VERSION,
      key: m.key.as_str().to_owned(),
      size_byte: m.size_byte,
      etag: m.etag,
      checksum_alg: m.checksum.alg.tag(),
      checksum_val: m.checksum.value,
      epoch: m.epoch.0,
      version: m.version,
      codec: m.codec.tag(),
      high_entropy_hint: m.high_entropy_hint,
      stream_class: m.stream_class.tag(),
    }
  }

  pub fn into_meta(self) -> ObjResult<ObjMeta> {
    validate_wire_version(self.wire_ver)?;
    let alg = ChecksumAlg::from_tag(self.checksum_alg)?;
    let codec = CodecKind::from_tag(self.codec)
      .ok_or_else(|| ObjErr::Protocol(format!("unknown CodecKind tag {}", self.codec).into()))?;
    let stream_class = StreamClass::from_tag(self.stream_class).ok_or_else(|| {
      ObjErr::Protocol(format!("unknown StreamClass tag {}", self.stream_class).into())
    })?;
    Ok(ObjMeta {
      key: ObjKey::parse(&self.key)?,
      size_byte: self.size_byte,
      etag: self.etag,
      checksum: Checksum::new(alg, self.checksum_val),
      epoch: Epoch(self.epoch),
      version: self.version,
      codec,
      high_entropy_hint: self.high_entropy_hint,
      stream_class,
    })
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct KeyReq {
  pub drive_id: u16,
  pub key: String,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct DeleteReq {
  pub drive_id: u16,
  pub wire_ver: u16,
  pub key: String,
  /// `0 = Any`, `1 = IfVersion`.
  pub match_tag: u8,
  pub expected_version: u64,
  pub has_fence: bool,
  pub fence_scope: String,
  pub fence_epoch: u64,
}

impl DeleteReq {
  pub fn from_cond(drive_id: u16, key: &ObjKey, cond: &DeleteCond) -> Self {
    let (match_tag, expected_version) = match cond.match_cond {
      DeleteMatch::Any => (0, 0),
      DeleteMatch::IfVersion(ver) => (1, ver),
    };
    let (has_fence, fence_scope, fence_epoch) = match &cond.fence {
      Some(f) => (true, f.scope.as_ref().to_owned(), f.epoch.0),
      None => (false, String::new(), 0),
    };
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      key: key.as_str().to_owned(),
      match_tag,
      expected_version,
      has_fence,
      fence_scope,
      fence_epoch,
    }
  }

  /// Strictly decodes `DeleteCond`, rejecting unknown wire versions or match tags.
  pub fn to_cond(&self) -> ObjResult<DeleteCond> {
    validate_wire_version(self.wire_ver)?;
    let match_cond = match self.match_tag {
      0 => DeleteMatch::Any,
      1 => DeleteMatch::IfVersion(self.expected_version),
      other => {
        return Err(ObjErr::Protocol(
          format!("unknown delete match tag {other}").into(),
        ));
      }
    };
    let fence = if self.has_fence {
      if self.fence_scope.is_empty() {
        return Err(ObjErr::InvalidArg("fence scope cannot be empty".into()));
      }
      Some(SpiFenceReq::new(
        self.fence_scope.as_str(),
        Epoch(self.fence_epoch),
      ))
    } else {
      None
    };
    Ok(DeleteCond { fence, match_cond })
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct BytesResp {
  pub data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct ObjDataResp {
  pub meta: MetaMsg,
  pub data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct RangeReq {
  pub drive_id: u16,
  pub key: String,
  pub off: u64,
  pub len: u32,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct DeleteResp {
  pub deleted: bool,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct ListPageReqMsg {
  pub drive_id: u16,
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
  pub drive_id: u16,
  pub scope: String,
  pub epoch: u64,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct FenceResp {
  pub epoch: u64,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutStreamInitMsg {
  pub drive_id: u16,
  pub wire_ver: u16,
  pub key: String,
  pub mode: u8,
  pub expected_version: u64,
  pub has_fence: bool,
  pub fence_scope: String,
  pub fence_epoch: u64,
  pub codec: u8,
  pub high_entropy_hint: bool,
  pub stream_class: u8,
  pub chunk_byte: u32,
  pub max_inflight: u8,
  pub checksum_alg: u8,
}

impl PutStreamInitMsg {
  pub fn from_args(
    key: &ObjKey,
    cond: &PutCond,
    chunk_byte: usize,
    max_inflight: usize,
    checksum_alg: ChecksumAlg,
  ) -> Self {
    Self::from_drive_args(0, key, cond, chunk_byte, max_inflight, checksum_alg)
  }

  pub fn from_drive_args(
    drive_id: u16,
    key: &ObjKey,
    cond: &PutCond,
    chunk_byte: usize,
    max_inflight: usize,
    checksum_alg: ChecksumAlg,
  ) -> Self {
    let w = encode_cond_fields(cond);
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      key: key.as_str().to_owned(),
      mode: w.match_tag,
      expected_version: w.expected_version,
      has_fence: w.has_fence,
      fence_scope: w.fence_scope,
      fence_epoch: w.fence_epoch,
      codec: w.codec,
      high_entropy_hint: w.high_entropy_hint,
      stream_class: w.stream_class,
      chunk_byte: chunk_byte as u32,
      max_inflight: max_inflight as u8,
      checksum_alg: checksum_alg.tag(),
    }
  }

  pub fn validate_wire(&self) -> ObjResult<ChecksumAlg> {
    validate_wire_version(self.wire_ver)?;
    ChecksumAlg::from_tag(self.checksum_alg)
  }

  pub fn to_cond(&self) -> ObjResult<PutCond> {
    decode_cond_fields(WireCondRef {
      match_tag: self.mode,
      expected_version: self.expected_version,
      has_fence: self.has_fence,
      fence_scope: &self.fence_scope,
      fence_epoch: self.fence_epoch,
      codec_tag: self.codec,
      high_entropy_hint: self.high_entropy_hint,
      stream_class_tag: self.stream_class,
    })
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutChunkMsg {
  pub seq: u64,
  pub data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct PutCommitMsg {
  pub wire_ver: u16,
  pub total_bytes: u64,
  pub chunk_cnt: u64,
  pub checksum_alg: u8,
  pub checksum_val: u32,
}

impl PutCommitMsg {
  pub fn validate_wire(&self) -> ObjResult<Checksum> {
    validate_wire_version(self.wire_ver)?;
    let alg = ChecksumAlg::from_tag(self.checksum_alg)?;
    Ok(Checksum::new(alg, self.checksum_val))
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct StreamCreditMsg {
  pub grant: u32,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct GetStreamInitMsg {
  pub drive_id: u16,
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
    ObjErr::VersionConflict { expected, actual } => {
      (ERR_VERSION_CONFLICT, format!("{expected}:{actual}"))
    }
    ObjErr::StaleEpoch { expected, actual } => {
      (ERR_STALE_EPOCH, format!("{}:{}", expected.0, actual.0))
    }
    ObjErr::Corrupt { expected, actual } => (ERR_CORRUPT, format!("{expected}:{actual}")),
    ObjErr::ChecksumAlgMismatch { expected, actual } => (
      ERR_CHECKSUM_ALG_MISMATCH,
      format!("{}:{}", expected.tag(), actual.tag()),
    ),
    ObjErr::UnknownChecksumAlg { tag } => (ERR_UNKNOWN_CHECKSUM_ALG, tag.to_string()),
    ObjErr::InvalidRange => (ERR_INVALID_RANGE, String::new()),
    ObjErr::InvalidKey => (ERR_INVALID_KEY, String::new()),
    ObjErr::InvalidArg(msg) => (ERR_INVALID_ARG, msg.as_ref().to_owned()),
    ObjErr::PayloadTooLarge { limit, actual } => {
      (ERR_PAYLOAD_TOO_LARGE, format!("{limit}:{actual}"))
    }
    ObjErr::Protocol(msg) => (ERR_PROTOCOL, msg.as_ref().to_owned()),
    ObjErr::Cancelled => (ERR_CANCELLED, String::new()),
    ObjErr::Io(e) => (ERR_IO, e.to_string()),
    ObjErr::Backend(msg) => (ERR_BACKEND, msg.as_ref().to_owned()),
    other => (ERR_BACKEND, other.to_string()),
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
    ERR_VERSION_CONFLICT => match parse_pair_u64(code, msg) {
      Ok((expected, actual)) => ObjErr::VersionConflict { expected, actual },
      Err(err) => err,
    },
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
    ERR_CHECKSUM_ALG_MISMATCH => match parse_pair_u32(code, msg) {
      Ok((exp, act)) => {
        let Ok(exp_tag) = u8::try_from(exp) else {
          return ObjErr::Protocol(
            format!("out-of-range expected alg tag for code {code}: {msg}").into(),
          );
        };
        let Ok(act_tag) = u8::try_from(act) else {
          return ObjErr::Protocol(
            format!("out-of-range actual alg tag for code {code}: {msg}").into(),
          );
        };
        let (Ok(expected), Ok(actual)) = (
          ChecksumAlg::from_tag(exp_tag),
          ChecksumAlg::from_tag(act_tag),
        ) else {
          return ObjErr::Protocol(format!("invalid alg tag pair for code {code}: {msg}").into());
        };
        ObjErr::ChecksumAlgMismatch { expected, actual }
      }
      Err(err) => err,
    },
    ERR_UNKNOWN_CHECKSUM_ALG => match msg.parse::<u8>() {
      Ok(tag) => ObjErr::UnknownChecksumAlg { tag },
      Err(_) => {
        ObjErr::Protocol(format!("malformed unknown alg tag for code {code}: {msg}").into())
      }
    },
    ERR_INVALID_RANGE => ObjErr::InvalidRange,
    ERR_INVALID_KEY => ObjErr::InvalidKey,
    ERR_INVALID_ARG => ObjErr::InvalidArg(msg.into()),
    ERR_PAYLOAD_TOO_LARGE => match parse_pair_u64(code, msg) {
      Ok((limit, actual)) => {
        let Ok(limit) = usize::try_from(limit) else {
          return ObjErr::Protocol(format!("out-of-range limit for code {code}: {msg}").into());
        };
        let Ok(actual) = usize::try_from(actual) else {
          return ObjErr::Protocol(format!("out-of-range actual for code {code}: {msg}").into());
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
  /// Target local drive slot (`0` for single-drive servers).
  pub drive_id: u16,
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

/// Mounted physical drive identity descriptor returned by `M_DESCRIBE_DRIVES`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct DriveInfoMsg {
  /// Physical drive slot index (`0..n`).
  pub drive_id: u16,
  /// Persistent volume UUID bound to this drive (`[0; 16]` if unspecified).
  pub vol_uuid: [u8; 16],
}

/// Response message for `M_DESCRIBE_DRIVES`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct DescribeDrivesResp {
  /// Wire format version (`OBJ_WIRE_VERSION`).
  pub wire_ver: u16,
  /// Whether the logical pool business target (`POOL_DRIVE_ID`) is ready.
  pub pool_ready: bool,
  /// Physical drives mounted on this server.
  pub drive_li: Vec<DriveInfoMsg>,
}
