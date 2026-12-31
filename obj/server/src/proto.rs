//! `icode` wire protocol messages and structured `ObjErr` status mapping.

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, DeleteMatch, FenceReq as SpiFenceReq, ObjErr,
  ObjKey, ObjMeta, ObjResult, PutCond, PutMatch, StreamClass,
};
use anydb_spi_type::Epoch;

/// Version 6 requires authoritative catalog pages and prefix checks.
pub const OBJ_WIRE_VERSION: u16 = 6;

/// Tag every method, including empty lists and fence calls without a versioned body.
/// Older handlers only accept the untagged service, so either side rejects a mixed pair
/// before dispatch, even when a client skips drive discovery or reconnects.
pub const SVC_OBJ: u32 = ((OBJ_WIRE_VERSION as u32) << u16::BITS) | 0x10;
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
/// First-mount agreement. The address list is canonical and includes the sender.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct FreshGroup {
  /// Data shards per set.
  pub ec_k: u8,
  /// Parity shards per set.
  pub ec_m: u8,
  /// Sorted, deduplicated object service addresses.
  pub members: Vec<String>,
}

/// Volume IDs formatted by this mount, only before publishing a new pool.
pub const M_FRESH_DRIVES: u32 = 13;
/// Bounded physical catalog read, independent of the existing list response format.
pub const M_READ_PAGE: u32 = 14;
/// Authoritative absence check after an optional prefix cursor.
pub const M_PREFIX_EMPTY: u32 = 15;
/// Queries canonical 16-byte cluster/volume identity for `drive_id`.
pub const M_CLUSTER_ID: u32 = 16;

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
pub const ERR_QUORUM_UNAVAILABLE: u16 = 16;
pub const ERR_UNRESOLVED_PREPARE: u16 = 17;
pub const ERR_PEER_DRAINING: u16 = 18;
pub const ERR_RPC_TRANSPORT: u16 = 19;
pub const ERR_RPC_TRANSIENT: u16 = 20;

const QUORUM_MSG_LI: &[&str] = &[
  "wal quorum unreachable",
  "wal quorum read failed",
  "wal committed blob unavailable",
  "wal quorum unreachable for repair",
  "wal quorum repair failed",
  "wal quorum commit failed",
  "wal quorum prepare failed",
  "wal quorum fence failed",
  "wal quorum range read failed",
  "wal quorum list_page failed",
  "wal quorum put_stream failed",
  "wal quorum holder unreachable",
  "catalog batch payload unavailable",
  "catalog page quorum unavailable",
  "catalog quorum unreachable",
  "missing catalog payload",
  "before fence",
  "lost fence reply",
];

const UNRESOLVED_MSG_LI: &[&str] = &[
  "wal unresolved prepare pending timeout",
  "wal unresolved prepare pending error",
  "wal prepared slot clear retry exhausted",
  "catalog prepare not resolved by available pages",
];

const RPC_TRANSIENT_MSG_LI: &[&str] = &["rpc timeout", "rpc overloaded"];

fn intern_err_msg(
  msg: &str,
  known: &'static [&'static str],
  fallback: &'static str,
) -> &'static str {
  match known.iter().copied().find(|&s| s == msg) {
    Some(s) => s,
    None => fallback,
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct WireCond {
  pub(crate) match_tag: u8,
  pub(crate) expected_version: u64,
  pub(crate) has_fence: bool,
  pub(crate) fence_scope: String,
  pub(crate) fence_epoch: u64,
  pub(crate) codec: u8,
  pub(crate) high_entropy_hint: bool,
  pub(crate) stream_class: u8,
}

pub(crate) fn encode_cond_fields(cond: &PutCond) -> WireCond {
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

pub(crate) struct WireCondRef<'a> {
  pub(crate) match_tag: u8,
  pub(crate) expected_version: u64,
  pub(crate) has_fence: bool,
  pub(crate) fence_scope: &'a str,
  pub(crate) fence_epoch: u64,
  pub(crate) codec_tag: u8,
  pub(crate) high_entropy_hint: bool,
  pub(crate) stream_class_tag: u8,
}

pub(crate) fn decode_cond_fields(w: WireCondRef<'_>) -> ObjResult<PutCond> {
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

pub(crate) fn validate_wire_version(ver: u16) -> ObjResult<()> {
  if ver != OBJ_WIRE_VERSION {
    return Err(ObjErr::Protocol(
      format!("unsupported obj wire version {ver}, expected {OBJ_WIRE_VERSION}").into(),
    ));
  }
  Ok(())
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
pub(crate) struct ReadPageMsg {
  pub drive_id: u16,
  pub prefix: Option<String>,
  pub start_after: Option<String>,
  pub limit: u32,
  pub key_li: Vec<String>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct ReadPageResp {
  pub item_li: Vec<ObjDataResp>,
  pub next_cursor: Option<String>,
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

mod error;

pub use error::{decode_obj_err, encode_obj_err};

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
