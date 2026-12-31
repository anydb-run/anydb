//! Fixed magic/version binary frame helpers shared by worker artifacts and hosts.

use icode::{Decode, Encode};
use thiserror::Error;

/// Error returned when decoding a magic-prefixed `icode` frame.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MagicFrameErr {
  /// The frame does not start with the expected 4-byte magic/version header.
  #[error("invalid magic or version header")]
  BadHeader,
  /// The frame body failed `icode` decoding.
  #[error("decode failed: {0}")]
  Decode(#[source] icode::Error),
}

/// Prefixes an `icode`-encoded body with a fixed 4-byte magic/version header.
#[must_use]
pub fn encode_magic_frame<T: Encode + ?Sized>(magic_ver: [u8; 4], value: &T) -> Vec<u8> {
  let body = icode::encode(value);
  let mut buf = Vec::with_capacity(magic_ver.len().saturating_add(body.len()));
  buf.extend_from_slice(&magic_ver);
  buf.extend_from_slice(&body);
  buf
}

/// Strips `magic_ver` and decodes the remaining `icode` body.
pub fn decode_magic_frame<'a, T: Decode<'a>>(
  magic_ver: [u8; 4],
  raw: &'a [u8],
) -> Result<T, MagicFrameErr> {
  let Some(body) = raw.strip_prefix(&magic_ver) else {
    return Err(MagicFrameErr::BadHeader);
  };
  icode::decode(body).map_err(MagicFrameErr::Decode)
}
