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
    ObjErr::QuorumUnavailable(msg) => (ERR_QUORUM_UNAVAILABLE, (*msg).to_owned()),
    ObjErr::UnresolvedPrepare(msg) => (ERR_UNRESOLVED_PREPARE, (*msg).to_owned()),
    ObjErr::PeerDraining => (ERR_PEER_DRAINING, String::new()),
    ObjErr::RpcTransport(msg) => (ERR_RPC_TRANSPORT, msg.as_ref().to_owned()),
    ObjErr::RpcTransient(msg) => (ERR_RPC_TRANSIENT, (*msg).to_owned()),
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
