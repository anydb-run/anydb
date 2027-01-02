//! Top-level RDB item decoders split from [`super::decode`].

use anydb_valkey_proto::{Error as ProtoError, RespDecoder};
use zerocopy::{FromBytes, byteorder::little_endian::I32 as LeI32Wire};

use crate::{
  error::Error,
  inbound::command_arg_li,
  rdb::{
    body::read_body,
    decode::{CLUSTER_SLOTS, Decoded, RdbAux, RdbItem, RdbLimit, RdbResize, slice_at},
    str_codec::{Attempt, DecodeBudget, plain_len, read_string},
    write::{RDB_MODULE_OPCODE_UINT, RdbVersion, read_le_u64},
  },
};

/// Validates the framing header of `RDB_OPCODE_MODULE_AUX`.
pub(super) fn module_aux_header(raw: &[u8]) -> Attempt<()> {
  let Decoded::Done((_, after_id), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((when_opcode, after_op), _) = plain_len(raw, after_id)? else {
    return Ok(Decoded::Incomplete);
  };
  if when_opcode != u64::from(RDB_MODULE_OPCODE_UINT) {
    return Err(Error::Corrupt);
  }
  let Decoded::Done((_, after_when), _) = plain_len(raw, after_op)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done((), after_when))
}

/// Decodes one AUX pair.
pub(super) fn aux_item(raw: &[u8], limit: &RdbLimit) -> Attempt<RdbItem> {
  let mut budget = DecodeBudget::new(limit.decompressed_bytes);
  let Decoded::Done(key, key_next) = read_string(raw, 0, limit, &mut budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done(value, value_next) = read_string(raw, key_next, limit, &mut budget)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    RdbItem::Aux(RdbAux { key, value }),
    value_next,
  ))
}

/// Decodes one `RESIZEDB` hint.
pub(super) fn resize_item(raw: &[u8]) -> Attempt<RdbItem> {
  let Decoded::Done((db_size, db_next), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((expires_size, expires_next), _) = plain_len(raw, db_next)? else {
    return Ok(Decoded::Incomplete);
  };
  if expires_size > db_size {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done(
    RdbItem::ResizeDb(RdbResize {
      db_size,
      expires_size,
    }),
    expires_next,
  ))
}

/// Consumes the slot id, key count and expiring count of a `SLOT_INFO` record.
pub(super) fn slot_info_len(raw: &[u8]) -> Attempt<(u64, usize)> {
  let Decoded::Done((slot_id, first), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  if slot_id >= CLUSTER_SLOTS {
    return Err(Error::Corrupt);
  }
  let Decoded::Done((slot_size, second), _) = plain_len(raw, first)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((expires_slot_size, third), _) = plain_len(raw, second)? else {
    return Ok(Decoded::Incomplete);
  };
  if expires_slot_size > slot_size {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done((slot_id, third), third))
}

/// Parses one complete RESP command embedded by the `UPDATE` opcode.
pub(super) fn parse_resp_command(raw: &[u8], limit: &RdbLimit) -> Attempt<Vec<Vec<u8>>> {
  let mut decoder = RespDecoder::new(raw);
  let frame = match decoder.next_frame() {
    Ok(Some(frame)) => frame,
    Ok(None) | Err(ProtoError::Incomplete) => return Ok(Decoded::Incomplete),
    Err(_) => return Err(Error::Corrupt),
  };
  let used = decoder.position();
  if used == 0 || used > limit.buffer_bytes {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done(command_arg_li(&frame)?, used))
}

/// Decodes one millisecond or legacy second expiry.
pub(super) fn expire_item(raw: &[u8], millisecond: bool) -> Attempt<RdbItem> {
  if millisecond {
    let Some((value, used)) = read_le_u64(raw) else {
      return Ok(Decoded::Incomplete);
    };
    if value > i64::MAX as u64 {
      return Err(Error::Corrupt);
    }
    Ok(Decoded::Done(RdbItem::ExpireAtMs(value), used))
  } else {
    let Some(bytes) = slice_at(raw, 0, 4) else {
      return Ok(Decoded::Incomplete);
    };
    let (sec, _) = LeI32Wire::ref_from_prefix(bytes).map_err(|_| Error::Corrupt)?;
    let sec_i64 = i64::from(sec.get());
    if sec_i64 < 0 {
      return Err(Error::Corrupt);
    }
    let value = (sec_i64 as u64).checked_mul(1000).ok_or(Error::Corrupt)?;
    Ok(Decoded::Done(RdbItem::ExpireAtSec(value), 4))
  }
}

/// Decodes one key record of the given RDB type.
pub(super) fn entry_item(
  raw: &[u8],
  value_type: u8,
  version: RdbVersion,
  limit: &RdbLimit,
) -> Attempt<RdbItem> {
  let mut budget = DecodeBudget::new(limit.decompressed_bytes);
  let Decoded::Done(key, key_next) = read_string(raw, 0, limit, &mut budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done(value, body_next) =
    read_body(raw, key_next, value_type, version, limit, &mut budget)?
  else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(RdbItem::Entry { key, value }, body_next))
}
