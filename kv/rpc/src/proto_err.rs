//! Wire error codes, structured [`KvRpcErr`], and `hio_rpc` status codec.

use anydb_spi_kv::KvErr;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use thiserror::Error;

/// Status code indicating a shard ownership epoch mismatch with optional `hint_owner`.
pub const ERR_STALE_EPOCH: u16 = 1;
/// Status code indicating the target shard is not hosted locally.
pub const ERR_NOT_HELD: u16 = 2;
/// Status code for generic internal KV RPC failures.
pub const ERR_INTERNAL: u16 = 3;
/// Status code indicating an active transaction lock conflict (`KeyLocked`).
pub const ERR_KEY_LOCKED: u16 = 4;
/// Status code indicating MVCC write-write or commit/abort conflict (`Conflict`).
pub const ERR_CONFLICT: u16 = 5;
/// Status code indicating `IfAbsent` precondition failure (`AlreadyExists`).
pub const ERR_ALREADY_EXISTS: u16 = 6;
/// Status code indicating missing key / `IfPresent` precondition failure (`KeyNotFound`).
pub const ERR_KEY_NOT_FOUND: u16 = 7;
/// Status code indicating `IfVersion` precondition failure (`VersionMismatch`).
pub const ERR_VERSION_MISMATCH: u16 = 8;
/// Status code indicating lock wait or deadline expiry (`Timeout`).
pub const ERR_LOCK_TIMEOUT: u16 = 9;
/// Status code indicating invalid key or range bounds (`InvalidRange`).
pub const ERR_INVALID_RANGE: u16 = 10;
/// Status code indicating key length limit exceeded (`KeyTooLarge`).
pub const ERR_KEY_TOO_LARGE: u16 = 11;
/// Status code indicating shard lease owner mismatch (`NotOwner`).
pub const ERR_NOT_OWNER: u16 = 12;
/// Status code indicating CDC cursor precedes retained WAL window (`CdcCursorExpired`).
pub const ERR_CDC_CURSOR_EXPIRED: u16 = 13;
/// Status code indicating transient shard or consensus unavailability (`Unavailable`).
pub const ERR_UNAVAILABLE: u16 = 14;

/// Structured KV RPC error carrying routing hints on failover.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum KvRpcErr {
  /// Target node rejected the call because shard ownership moved to a newer epoch.
  #[error("stale epoch for {shard}, expected {expected}")]
  StaleEpoch {
    /// Target shard id.
    shard: ShardId,
    /// Authoritative epoch reported by the server.
    expected: Epoch,
    /// Optional replacement owner hint for fast client refresh.
    hint_owner: Option<NodeId>,
  },
  /// Target shard is not hosted on the responding node.
  #[error("shard {0} not held")]
  NotHeld(ShardId),
  /// Target key is locked by an active uncommitted transaction.
  #[error("key locked")]
  KeyLocked,
  /// MVCC or transaction lifecycle conflict (including commit/abort mutual exclusion).
  #[error("transaction conflict")]
  Conflict,
  /// `IfAbsent` write precondition failed because key already exists.
  #[error("key already exists")]
  AlreadyExists,
  /// Target key or transaction record not found.
  #[error("key not found")]
  KeyNotFound,
  /// `IfVersion` write precondition failed.
  #[error("version mismatch")]
  VersionMismatch,
  /// Lock acquisition or deadline expired.
  #[error("lock timeout")]
  Timeout,
  /// Invalid key or range bounds.
  #[error("invalid range")]
  InvalidRange,
  /// Key length exceeded maximum limit.
  #[error("key too large")]
  KeyTooLarge,
  /// Caller fence owner does not match authoritative shard owner.
  #[error("not shard owner: expected {expected}, actual {actual}")]
  NotOwner {
    /// Authoritative owner node.
    expected: NodeId,
    /// Caller-presented owner node.
    actual: NodeId,
  },
  /// Requested CDC cursor precedes the shard's retained WAL window with a gap.
  #[error("cdc cursor ({cursor_ms}, {cursor_log}, {cursor_seq}) expired on {shard}")]
  CdcCursorExpired {
    /// Target shard id.
    shard: ShardId,
    /// Requested cursor commit physical ms.
    cursor_ms: u64,
    /// Requested cursor commit logical counter.
    cursor_log: u32,
    /// Requested cursor intra-commit sequence.
    cursor_seq: u32,
  },
  /// Storage shard or consensus quorum is temporarily unavailable.
  #[error("storage unavailable: {0}")]
  Unavailable(Box<str>),
  /// Transport or backend error message.
  #[error("kv rpc error: {0}")]
  Internal(Box<str>),
}

/// Maps a [`KvErr`] into [`KvRpcErr`].
pub fn map_kv_to_rpc_err(err: KvErr) -> KvRpcErr {
  match err {
    KvErr::StaleEpoch { expected, .. } => KvRpcErr::StaleEpoch {
      shard: ShardId(0),
      expected,
      hint_owner: None,
    },
    KvErr::NotOwner { expected, actual } => KvRpcErr::NotOwner { expected, actual },
    KvErr::LockTimeout => KvRpcErr::Timeout,
    KvErr::InvalidRange => KvRpcErr::InvalidRange,
    KvErr::KeyTooLarge => KvRpcErr::KeyTooLarge,
    KvErr::KeyLocked => KvRpcErr::KeyLocked,
    KvErr::Conflict => KvRpcErr::Conflict,
    KvErr::AlreadyExists => KvRpcErr::AlreadyExists,
    KvErr::KeyNotFound => KvRpcErr::KeyNotFound,
    KvErr::VersionMismatch => KvRpcErr::VersionMismatch,
    KvErr::Unavailable(msg) => KvRpcErr::Unavailable(msg),
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

#[derive(icode::Encode, icode::Decode)]
struct StaleEpochWire {
  shard: u64,
  expected: u64,
  hint_owner: Option<u64>,
}

#[derive(icode::Encode, icode::Decode)]
struct NotHeldWire {
  shard: u64,
}

#[derive(icode::Encode, icode::Decode)]
struct NotOwnerWire {
  expected: u64,
  actual: u64,
}

#[derive(icode::Encode, icode::Decode)]
struct CdcCursorExpiredWire {
  shard: u64,
  cursor_ms: u64,
  cursor_log: u32,
  cursor_seq: u32,
}

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

fn encode_hex(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for &b in bytes {
    out.push(HEX_LOWER[(b >> 4) as usize] as char);
    out.push(HEX_LOWER[(b & 0x0f) as usize] as char);
  }
  out
}

fn hex_nibble(b: u8) -> Option<u8> {
  match b {
    b'0'..=b'9' => Some(b - b'0'),
    b'a'..=b'f' => Some(b - b'a' + 10),
    b'A'..=b'F' => Some(b - b'A' + 10),
    _ => None,
  }
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
  let bytes = s.as_bytes();
  if !bytes.len().is_multiple_of(2) {
    return None;
  }
  let mut out = Vec::with_capacity(bytes.len() / 2);
  let (pairs, _) = bytes.as_chunks::<2>();
  for pair in pairs {
    let hi = hex_nibble(pair[0])?;
    let lo = hex_nibble(pair[1])?;
    out.push((hi << 4) | lo);
  }
  Some(out)
}

fn encode_wire<T: icode::Encode>(v: &T) -> String {
  encode_hex(&icode::encode(v))
}

fn decode_wire<T: for<'a> icode::Decode<'a>>(msg: &str) -> Result<T, KvRpcErr> {
  let Some(raw) = decode_hex(msg) else {
    return Err(KvRpcErr::Internal(Box::from(
      "corrupt kv rpc error payload",
    )));
  };
  icode::decode::<T>(&raw)
    .map_err(|_| KvRpcErr::Internal(Box::from("corrupt kv rpc error payload")))
}

/// Encodes [`KvRpcErr`] into `(status_code, status_message)` for `hio_rpc`.
pub fn encode_err(err: &KvRpcErr) -> (u16, String) {
  match err {
    KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    } => (
      ERR_STALE_EPOCH,
      encode_wire(&StaleEpochWire {
        shard: shard.0,
        expected: expected.0,
        hint_owner: hint_owner.map(|n| n.0),
      }),
    ),
    KvRpcErr::NotHeld(shard) => (ERR_NOT_HELD, encode_wire(&NotHeldWire { shard: shard.0 })),
    KvRpcErr::KeyLocked => (ERR_KEY_LOCKED, String::from("key locked")),
    KvRpcErr::Conflict => (ERR_CONFLICT, String::from("conflict")),
    KvRpcErr::AlreadyExists => (ERR_ALREADY_EXISTS, String::from("already exists")),
    KvRpcErr::KeyNotFound => (ERR_KEY_NOT_FOUND, String::from("key not found")),
    KvRpcErr::VersionMismatch => (ERR_VERSION_MISMATCH, String::from("version mismatch")),
    KvRpcErr::Timeout => (ERR_LOCK_TIMEOUT, String::from("lock timeout")),
    KvRpcErr::InvalidRange => (ERR_INVALID_RANGE, String::from("invalid range")),
    KvRpcErr::KeyTooLarge => (ERR_KEY_TOO_LARGE, String::from("key too large")),
    KvRpcErr::NotOwner { expected, actual } => (
      ERR_NOT_OWNER,
      encode_wire(&NotOwnerWire {
        expected: expected.0,
        actual: actual.0,
      }),
    ),
    KvRpcErr::CdcCursorExpired {
      shard,
      cursor_ms,
      cursor_log,
      cursor_seq,
    } => (
      ERR_CDC_CURSOR_EXPIRED,
      encode_wire(&CdcCursorExpiredWire {
        shard: shard.0,
        cursor_ms: *cursor_ms,
        cursor_log: *cursor_log,
        cursor_seq: *cursor_seq,
      }),
    ),
    KvRpcErr::Unavailable(msg) => (ERR_UNAVAILABLE, msg.as_ref().to_owned()),
    KvRpcErr::Internal(msg) => (ERR_INTERNAL, msg.as_ref().to_owned()),
  }
}

/// Decodes `(status_code, status_message)` back into [`KvRpcErr`].
pub fn decode_err(code: u16, msg: &str) -> KvRpcErr {
  match code {
    ERR_STALE_EPOCH => match decode_wire::<StaleEpochWire>(msg) {
      Ok(w) => KvRpcErr::StaleEpoch {
        shard: ShardId(w.shard),
        expected: Epoch(w.expected),
        hint_owner: w.hint_owner.map(NodeId),
      },
      Err(err) => err,
    },
    ERR_NOT_HELD => match decode_wire::<NotHeldWire>(msg) {
      Ok(w) => KvRpcErr::NotHeld(ShardId(w.shard)),
      Err(err) => err,
    },
    ERR_KEY_LOCKED => KvRpcErr::KeyLocked,
    ERR_CONFLICT => KvRpcErr::Conflict,
    ERR_ALREADY_EXISTS => KvRpcErr::AlreadyExists,
    ERR_KEY_NOT_FOUND => KvRpcErr::KeyNotFound,
    ERR_VERSION_MISMATCH => KvRpcErr::VersionMismatch,
    ERR_LOCK_TIMEOUT => KvRpcErr::Timeout,
    ERR_INVALID_RANGE => KvRpcErr::InvalidRange,
    ERR_KEY_TOO_LARGE => KvRpcErr::KeyTooLarge,
    ERR_NOT_OWNER => match decode_wire::<NotOwnerWire>(msg) {
      Ok(w) => KvRpcErr::NotOwner {
        expected: NodeId(w.expected),
        actual: NodeId(w.actual),
      },
      Err(err) => err,
    },
    ERR_CDC_CURSOR_EXPIRED => match decode_wire::<CdcCursorExpiredWire>(msg) {
      Ok(w) => KvRpcErr::CdcCursorExpired {
        shard: ShardId(w.shard),
        cursor_ms: w.cursor_ms,
        cursor_log: w.cursor_log,
        cursor_seq: w.cursor_seq,
      },
      Err(err) => err,
    },
    ERR_UNAVAILABLE => KvRpcErr::Unavailable(Box::from(msg)),
    _ => KvRpcErr::Internal(Box::from(msg)),
  }
}
