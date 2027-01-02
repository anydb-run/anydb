//! `ObjErr` wire status mapping split from protocol message definitions.

use std::io::Error as StdIoError;

use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjResult};
use anydb_spi_type::Epoch;

use super::{
  ERR_ALREADY_EXISTS, ERR_BACKEND, ERR_CANCELLED, ERR_CHECKSUM_ALG_MISMATCH, ERR_CORRUPT,
  ERR_INVALID_ARG, ERR_INVALID_KEY, ERR_INVALID_RANGE, ERR_IO, ERR_NOT_FOUND,
  ERR_PAYLOAD_TOO_LARGE, ERR_PEER_DRAINING, ERR_PROTOCOL, ERR_QUORUM_UNAVAILABLE,
  ERR_RPC_TRANSIENT, ERR_RPC_TRANSPORT, ERR_STALE_EPOCH, ERR_UNKNOWN_CHECKSUM_ALG,
  ERR_UNRESOLVED_PREPARE, ERR_VERSION_CONFLICT, QUORUM_MSG_LI, RPC_TRANSIENT_MSG_LI,
  UNRESOLVED_MSG_LI, intern_err_msg,
};

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

fn encode_hex_bytes(src: &[u8]) -> String {
  let mut out = String::with_capacity(src.len() * 2);
  for &b in src {
    out.push(char::from(HEX_DIGITS[usize::from(b >> 4)]));
    out.push(char::from(HEX_DIGITS[usize::from(b & 0x0f)]));
  }
  out
}

fn decode_hex_nibble(b: u8) -> Option<u8> {
  match b {
    b'0'..=b'9' => Some(b - b'0'),
    b'a'..=b'f' => Some(b - b'a' + 10),
    b'A'..=b'F' => Some(b - b'A' + 10),
    _ => None,
  }
}

fn decode_hex_exact<const N: usize>(code: u16, msg: &str) -> ObjResult<[u8; N]> {
  let raw = msg.as_bytes();
  if raw.len() != N * 2 {
    return Err(ObjErr::Protocol(
      format!("malformed fixed-width error payload for code {code}: {msg}").into(),
    ));
  }
  let mut out = [0_u8; N];
  let (pairs, _) = raw.as_chunks::<2>();
  for (dst, pair) in out.iter_mut().zip(pairs) {
    let (Some(hi), Some(lo)) = (decode_hex_nibble(pair[0]), decode_hex_nibble(pair[1])) else {
      return Err(ObjErr::Protocol(
        format!("non-hex error payload for code {code}: {msg}").into(),
      ));
    };
    *dst = (hi << 4) | lo;
  }
  Ok(out)
}

fn encode_pair_u64(a: u64, b: u64) -> String {
  let mut buf = [0_u8; 16];
  buf[..8].copy_from_slice(&a.to_le_bytes());
  buf[8..].copy_from_slice(&b.to_le_bytes());
  encode_hex_bytes(&buf)
}

fn decode_pair_u64(code: u16, msg: &str) -> ObjResult<(u64, u64)> {
  let buf = decode_hex_exact::<16>(code, msg)?;
  let first = u64::from_le_bytes([
    buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
  ]);
  let second = u64::from_le_bytes([
    buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
  ]);
  Ok((first, second))
}

fn encode_pair_u32(a: u32, b: u32) -> String {
  let mut buf = [0_u8; 8];
  buf[..4].copy_from_slice(&a.to_le_bytes());
  buf[4..].copy_from_slice(&b.to_le_bytes());
  encode_hex_bytes(&buf)
}

fn decode_pair_u32(code: u16, msg: &str) -> ObjResult<(u32, u32)> {
  let buf = decode_hex_exact::<8>(code, msg)?;
  let first = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
  let second = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
  Ok((first, second))
}

fn encode_pair_u8(a: u8, b: u8) -> String {
  encode_hex_bytes(&[a, b])
}

fn decode_pair_u8(code: u16, msg: &str) -> ObjResult<(u8, u8)> {
  let buf = decode_hex_exact::<2>(code, msg)?;
  Ok((buf[0], buf[1]))
}

pub fn encode_obj_err(err: &ObjErr) -> (u16, String) {
  match err {
    ObjErr::NotFound => (ERR_NOT_FOUND, String::new()),
    ObjErr::AlreadyExists => (ERR_ALREADY_EXISTS, String::new()),
    ObjErr::VersionConflict { expected, actual } => {
      (ERR_VERSION_CONFLICT, encode_pair_u64(*expected, *actual))
    }
    ObjErr::StaleEpoch { expected, actual } => {
      (ERR_STALE_EPOCH, encode_pair_u64(expected.0, actual.0))
    }
    ObjErr::Corrupt { expected, actual } => (ERR_CORRUPT, encode_pair_u32(*expected, *actual)),
    ObjErr::ChecksumAlgMismatch { expected, actual } => (
      ERR_CHECKSUM_ALG_MISMATCH,
      encode_pair_u8(expected.tag(), actual.tag()),
    ),
    ObjErr::UnknownChecksumAlg { tag } => (ERR_UNKNOWN_CHECKSUM_ALG, encode_hex_bytes(&[*tag])),
    ObjErr::InvalidRange => (ERR_INVALID_RANGE, String::new()),
    ObjErr::InvalidKey => (ERR_INVALID_KEY, String::new()),
    ObjErr::InvalidArg(msg) => (ERR_INVALID_ARG, msg.as_ref().to_owned()),
    ObjErr::PayloadTooLarge { limit, actual } => (
      ERR_PAYLOAD_TOO_LARGE,
      encode_pair_u64(*limit as u64, *actual as u64),
    ),
    ObjErr::Protocol(msg) => (ERR_PROTOCOL, msg.as_ref().to_owned()),
    ObjErr::Cancelled => (ERR_CANCELLED, String::new()),
    ObjErr::Io(e) => (ERR_IO, e.to_string()),
    ObjErr::QuorumUnavailable(msg) => (ERR_QUORUM_UNAVAILABLE, (*msg).to_owned()),
    ObjErr::UnresolvedPrepare(msg) => (ERR_UNRESOLVED_PREPARE, (*msg).to_owned()),
    ObjErr::PeerDraining => (ERR_PEER_DRAINING, String::new()),
    ObjErr::RpcTransport(msg) => (ERR_RPC_TRANSPORT, msg.as_ref().to_owned()),
    ObjErr::RpcTransient(msg) => (ERR_RPC_TRANSIENT, (*msg).to_owned()),
    ObjErr::Backend(msg) => (ERR_BACKEND, msg.as_ref().to_owned()),
    other => (ERR_BACKEND, other.to_string()),
  }
}

/// Decodes a `(code, detail)` pair from `RespErr` back into [`ObjErr`].
///
/// Rejects unknown status codes and malformed fixed-width payloads as [`ObjErr::Protocol`]
/// instead of substituting zero.
pub fn decode_obj_err(code: u16, msg: &str) -> ObjErr {
  match code {
    ERR_NOT_FOUND => ObjErr::NotFound,
    ERR_ALREADY_EXISTS => ObjErr::AlreadyExists,
    ERR_VERSION_CONFLICT => match decode_pair_u64(code, msg) {
      Ok((expected, actual)) => ObjErr::VersionConflict { expected, actual },
      Err(err) => err,
    },
    ERR_STALE_EPOCH => match decode_pair_u64(code, msg) {
      Ok((exp, act)) => ObjErr::StaleEpoch {
        expected: Epoch(exp),
        actual: Epoch(act),
      },
      Err(err) => err,
    },
    ERR_CORRUPT => match decode_pair_u32(code, msg) {
      Ok((exp, act)) => ObjErr::Corrupt {
        expected: exp,
        actual: act,
      },
      Err(err) => err,
    },
    ERR_CHECKSUM_ALG_MISMATCH => match decode_pair_u8(code, msg) {
      Ok((exp_tag, act_tag)) => {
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
    ERR_UNKNOWN_CHECKSUM_ALG => match decode_hex_exact::<1>(code, msg) {
      Ok([tag]) => ObjErr::UnknownChecksumAlg { tag },
      Err(err) => err,
    },
    ERR_INVALID_RANGE => ObjErr::InvalidRange,
    ERR_INVALID_KEY => ObjErr::InvalidKey,
    ERR_INVALID_ARG => ObjErr::InvalidArg(msg.into()),
    ERR_PAYLOAD_TOO_LARGE => match decode_pair_u64(code, msg) {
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
    ERR_QUORUM_UNAVAILABLE => {
      ObjErr::QuorumUnavailable(intern_err_msg(msg, QUORUM_MSG_LI, "wal quorum unavailable"))
    }
    ERR_UNRESOLVED_PREPARE => ObjErr::UnresolvedPrepare(intern_err_msg(
      msg,
      UNRESOLVED_MSG_LI,
      "wal unresolved prepare",
    )),
    ERR_PEER_DRAINING => ObjErr::PeerDraining,
    ERR_RPC_TRANSPORT => ObjErr::RpcTransport(msg.into()),
    ERR_RPC_TRANSIENT => ObjErr::RpcTransient(intern_err_msg(
      msg,
      RPC_TRANSIENT_MSG_LI,
      "rpc transient error",
    )),
    ERR_BACKEND => ObjErr::Backend(msg.into()),
    _ => ObjErr::Protocol(format!("unknown obj error code {code}: {msg}").into()),
  }
}
