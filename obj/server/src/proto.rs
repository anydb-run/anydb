//! `icode` wire protocol messages and structured `ObjErr` status mapping.

use std::io::Error as StdIoError;

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, PutMode};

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

pub const ERR_NOT_FOUND: u16 = 1;
pub const ERR_ALREADY_EXISTS: u16 = 2;
pub const ERR_STALE_EPOCH: u16 = 3;
pub const ERR_CORRUPT: u16 = 4;
pub const ERR_INVALID_RANGE: u16 = 5;
pub const ERR_INVALID_KEY: u16 = 6;
pub const ERR_IO: u16 = 7;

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
    let (m, fence_scope, fence_epoch) = match mode {
      PutMode::Overwrite => (0, String::new(), 0),
      PutMode::IfAbsent => (1, String::new(), 0),
      PutMode::Fence { scope, epoch } => (2, scope.as_ref().to_owned(), epoch.0),
    };
    Self {
      key: key.as_str().to_owned(),
      data: data.to_vec(),
      mode: m,
      fence_scope,
      fence_epoch,
    }
  }

  pub fn to_mode(&self) -> PutMode {
    match self.mode {
      1 => PutMode::IfAbsent,
      2 => PutMode::Fence {
        scope: self.fence_scope.as_str().into(),
        epoch: Epoch(self.fence_epoch),
      },
      _ => PutMode::Overwrite,
    }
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

  pub fn into_meta(self) -> Result<ObjMeta, ObjErr> {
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
pub struct FenceReq {
  pub scope: String,
  pub epoch: u64,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub struct FenceResp {
  pub epoch: u64,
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
    ObjErr::Io(e) => (ERR_IO, e.to_string()),
    ObjErr::Backend(msg) => (ERR_IO, msg.as_ref().to_owned()),
  }
}

/// Decodes a `(code, detail)` pair from `RespErr` back into [`ObjErr`].
pub fn decode_obj_err(code: u16, msg: &str) -> ObjErr {
  match code {
    ERR_NOT_FOUND => ObjErr::NotFound,
    ERR_ALREADY_EXISTS => ObjErr::AlreadyExists,
    ERR_STALE_EPOCH => {
      let (exp, act) = msg.split_once(':').unwrap_or(("0", "0"));
      ObjErr::StaleEpoch {
        expected: Epoch(exp.parse::<u64>().unwrap_or(0)),
        actual: Epoch(act.parse::<u64>().unwrap_or(0)),
      }
    }
    ERR_CORRUPT => {
      let (exp, act) = msg.split_once(':').unwrap_or(("0", "0"));
      ObjErr::Corrupt {
        expected: exp.parse::<u32>().unwrap_or(0),
        actual: act.parse::<u32>().unwrap_or(0),
      }
    }
    ERR_INVALID_RANGE => ObjErr::InvalidRange,
    ERR_INVALID_KEY => ObjErr::InvalidKey,
    ERR_IO => ObjErr::Io(Box::new(StdIoError::other(msg.to_owned()))),
    _ => ObjErr::Backend(format!("rpc error {code}: {msg}").into()),
  }
}
