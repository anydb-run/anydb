//! Single-value `DUMP`/`RESTORE` payload codec.
//!
//! The payload is the type byte and body of one RDB record followed by the
//! little-endian two-byte RDB version and the CRC-64 of every preceding byte.
//! Encoding and decoding reuse the snapshot writer and reader, so a dumped
//! value is exactly the object a snapshot would carry.

use core::result::Result as CoreResult;

use crate::{
  error::Result,
  rdb::{
    body::read_body,
    crc64::Crc64,
    decode::{Decoded, RdbLimit},
    model::SnapshotValue,
    write::{RdbVersion, RdbWriter},
  },
};

/// Width of the two-byte RDB version trailer of one `DUMP` payload.
pub const DUMP_VERSION_LEN: usize = 2;
/// Width of the CRC-64 trailer of one `DUMP` payload.
pub const DUMP_CHECKSUM_LEN: usize = 8;
/// RDB version stamped into every `DUMP` payload of this engine.
pub const DUMP_VERSION: u16 = 81;

/// Failure of one `DUMP` payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DumpError {
  /// The version is newer than this engine or the CRC-64 does not match.
  Check,
  /// The object body is truncated or structurally invalid.
  Format,
}

/// Encodes one object value as a `DUMP` payload.
///
/// # Errors
///
/// Forwards the value validation of [`RdbWriter::value`].
pub fn encode_dump_value(value: &SnapshotValue) -> Result<Vec<u8>> {
  let mut writer = RdbWriter::new_value(RdbVersion::V81);
  writer.value(value)?;
  let mut payload = writer.take_chunk();
  payload.extend_from_slice(&DUMP_VERSION.to_le_bytes());
  let mut checksum = Crc64::new();
  checksum.update(&payload);
  payload.extend_from_slice(&checksum.digest().to_le_bytes());
  Ok(payload)
}

/// Decodes one `DUMP` payload into its object value.
///
/// The payload is validated against its two-byte RDB version and CRC-64 before
/// the object body is decoded, so a corrupted or foreign payload never reaches
/// the store.
///
/// # Errors
///
/// Returns [`DumpError::Check`] for a newer version or a checksum mismatch and
/// [`DumpError::Format`] for a body this decoder cannot represent.
pub fn decode_dump_value(payload: &[u8]) -> CoreResult<SnapshotValue, DumpError> {
  let trailer_len = DUMP_VERSION_LEN + DUMP_CHECKSUM_LEN;
  if payload.len() <= trailer_len {
    return Err(DumpError::Format);
  }
  let body_len = payload.len() - trailer_len;
  let (body, trailer) = payload.split_at(body_len);
  let (version_raw, crc_raw) = trailer.split_at(DUMP_VERSION_LEN);
  let version = u16::from_le_bytes(version_raw.try_into().map_err(|_| DumpError::Format)?);
  if version > DUMP_VERSION {
    return Err(DumpError::Check);
  }
  let stored = u64::from_le_bytes(crc_raw.try_into().map_err(|_| DumpError::Format)?);
  let mut crc = Crc64::new();
  crc.update(&payload[..body_len + DUMP_VERSION_LEN]);
  if crc.digest() != stored {
    return Err(DumpError::Check);
  }
  let (&value_type, raw) = body.split_first().ok_or(DumpError::Format)?;
  match read_body(raw, 0, value_type, RdbVersion::V81, &RdbLimit::default()) {
    Ok(Decoded::Done(value, used)) if used == raw.len() => Ok(value),
    Ok(Decoded::Done(..) | Decoded::Incomplete) | Err(_) => Err(DumpError::Format),
  }
}
