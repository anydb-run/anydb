//! Compact RDB container decoders: intset and listpack bodies.
//!
//! Valkey and Redis store small containers in these compact binary forms. The
//! decoder expands them into the same logical element bytes the plain encodings
//! yield, so the rest of the replication pipeline never sees two container
//! representations.

use core::mem::size_of;

use itoa::Buffer;
use zerocopy::{
  FromBytes, Immutable, KnownLayout, Unaligned,
  byteorder::little_endian::{U16 as LeU16, U32 as LeU32},
};

use crate::error::{Error, Result};

/// Terminator of one listpack.
const LISTPACK_END: u8 = 0xFF;
/// Listpack 6-bit string marker.
const LP_6BIT_STR: u8 = 0x80;
/// Listpack 13-bit integer marker.
const LP_13BIT_INT: u8 = 0xC0;
/// Listpack 12-bit string marker.
const LP_12BIT_STR: u8 = 0xE0;
/// Listpack 32-bit string marker.
const LP_32BIT_STR: u8 = 0xF0;
/// Listpack 16-bit integer marker.
const LP_16BIT_INT: u8 = 0xF1;
/// Listpack 24-bit integer marker.
const LP_24BIT_INT: u8 = 0xF2;
/// Listpack 32-bit integer marker.
const LP_32BIT_INT: u8 = 0xF3;
/// Listpack 64-bit integer marker.
const LP_64BIT_INT: u8 = 0xF4;

/// One decoded entry: value bytes, encoding header width and data width.
type EntryParts = (Vec<u8>, usize, usize);

/// Fixed little-endian listpack header: total bytes and element count.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, KnownLayout, Unaligned)]
struct ListpackHead {
  total: LeU32,
  cnt: LeU16,
}

/// Fixed little-endian intset header: integer width and element count.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, KnownLayout, Unaligned)]
struct IntsetHead {
  encoding: LeU32,
  len: LeU32,
}

/// Decodes one intset body into decimal element strings.
pub(super) fn decode_intset(raw: &[u8], limit: u64) -> Result<Vec<Vec<u8>>> {
  let (head, body) = IntsetHead::ref_from_prefix(raw).map_err(|_| Error::Corrupt)?;
  let encoding = head.encoding.get();
  let cnt = usize::try_from(head.len.get()).map_err(|_| Error::Corrupt)?;
  if !matches!(encoding, 2 | 4 | 8) {
    return Err(Error::Corrupt);
  }
  if u64::try_from(cnt).map_err(|_| Error::Corrupt)? > limit {
    return Err(Error::Corrupt);
  }
  let width = encoding as usize;
  // A count that does not fill the body exactly marks a corrupt header.
  if body.len() != cnt * width {
    return Err(Error::Corrupt);
  }
  let mut item_li = Vec::with_capacity(cnt);
  for chunk in body.chunks_exact(width) {
    let value = match encoding {
      2 => i64::from(i16::from_le_bytes(
        chunk.try_into().map_err(|_| Error::Corrupt)?,
      )),
      4 => i64::from(i32::from_le_bytes(
        chunk.try_into().map_err(|_| Error::Corrupt)?,
      )),
      _ => i64::from_le_bytes(chunk.try_into().map_err(|_| Error::Corrupt)?),
    };
    let mut text = Buffer::new();
    item_li.push(text.format(value).as_bytes().to_vec());
  }
  Ok(item_li)
}

/// Decodes one listpack body into its element byte strings.
pub(super) fn decode_listpack(raw: &[u8], limit: u64) -> Result<Vec<Vec<u8>>> {
  let (head, _) = ListpackHead::ref_from_prefix(raw).map_err(|_| Error::Corrupt)?;
  let total = usize::try_from(head.total.get()).map_err(|_| Error::Corrupt)?;
  let cnt = usize::from(head.cnt.get());
  if total != raw.len() || u64::try_from(cnt).map_err(|_| Error::Corrupt)? > limit {
    return Err(Error::Corrupt);
  }
  let mut item_li = Vec::with_capacity(cnt);
  let mut pos = size_of::<ListpackHead>();
  for _ in 0..cnt {
    let (value, next) = read_entry(raw, pos)?;
    item_li.push(value);
    pos = next;
  }
  if raw.get(pos) != Some(&LISTPACK_END) {
    return Err(Error::Corrupt);
  }
  Ok(item_li)
}

/// Decodes one listpack entry and returns it with the next entry position.
fn read_entry(raw: &[u8], at: usize) -> Result<(Vec<u8>, usize)> {
  let first = *raw.get(at).ok_or(Error::Corrupt)?;
  let (value, head_len, data_len) = if first & 0x80 == 0 {
    (decimal(i64::from(first)), 1, 0)
  } else if first & 0xC0 == LP_6BIT_STR {
    let len = usize::from(first & 0x3F);
    (copy_str(raw, at + 1, len)?, 1, len)
  } else if first & 0xE0 == LP_13BIT_INT {
    let low = *raw.get(at + 1).ok_or(Error::Corrupt)?;
    let raw_value = (i64::from(first & 0x1F) << 8) | i64::from(low);
    let signed = if raw_value & 0x1000 != 0 {
      raw_value - 0x2000
    } else {
      raw_value
    };
    (decimal(signed), 2, 0)
  } else if first & 0xF0 == LP_12BIT_STR {
    let low = usize::from(*raw.get(at + 1).ok_or(Error::Corrupt)?);
    let len = (usize::from(first & 0x0F) << 8) | low;
    (copy_str(raw, at + 2, len)?, 2, len)
  } else {
    read_wide_entry(raw, at, first)?
  };
  let entry_len = head_len + data_len;
  let next = at + entry_len + backlen_width(entry_len);
  if next > raw.len() {
    return Err(Error::Corrupt);
  }
  Ok((value, next))
}

/// Decodes one entry with a wide integer or 32-bit string marker.
fn read_wide_entry(raw: &[u8], at: usize, first: u8) -> Result<EntryParts> {
  match first {
    LP_32BIT_STR => {
      let len = usize::try_from(u32::from_le_bytes(read_array(raw, at + 1)?))
        .map_err(|_| Error::Corrupt)?;
      Ok((copy_str(raw, at + 5, len)?, 5, len))
    }
    LP_16BIT_INT => Ok((
      decimal(i64::from(i16::from_le_bytes(read_array(raw, at + 1)?))),
      3,
      0,
    )),
    LP_24BIT_INT => {
      let bytes: [u8; 3] = read_array(raw, at + 1)?;
      let value = i32::from_le_bytes([bytes[0], bytes[1], bytes[2], 0]) << 8 >> 8;
      Ok((decimal(i64::from(value)), 4, 0))
    }
    LP_32BIT_INT => Ok((
      decimal(i64::from(i32::from_le_bytes(read_array(raw, at + 1)?))),
      5,
      0,
    )),
    LP_64BIT_INT => Ok((decimal(i64::from_le_bytes(read_array(raw, at + 1)?)), 9, 0)),
    _ => Err(Error::Corrupt),
  }
}

/// Borrows and copies one string payload of a listpack entry.
fn copy_str(raw: &[u8], at: usize, len: usize) -> Result<Vec<u8>> {
  let end = at.checked_add(len).ok_or(Error::Corrupt)?;
  Ok(raw.get(at..end).ok_or(Error::Corrupt)?.to_vec())
}

/// Reads one fixed little-endian byte array.
fn read_array<const N: usize>(raw: &[u8], at: usize) -> Result<[u8; N]> {
  let end = at.checked_add(N).ok_or(Error::Corrupt)?;
  raw
    .get(at..end)
    .ok_or(Error::Corrupt)?
    .try_into()
    .map_err(|_| Error::Corrupt)
}

/// Width of the reverse-traversal length that follows one entry.
fn backlen_width(entry_len: usize) -> usize {
  let len = u64::try_from(entry_len).unwrap_or(u64::MAX);
  if len <= 127 {
    1
  } else if len < 16_383 {
    2
  } else if len < 2_097_151 {
    3
  } else if len < 268_435_455 {
    4
  } else {
    5
  }
}

/// Renders one listpack integer as decimal bytes.
fn decimal(value: i64) -> Vec<u8> {
  let mut text = Buffer::new();
  text.format(value).as_bytes().to_vec()
}
