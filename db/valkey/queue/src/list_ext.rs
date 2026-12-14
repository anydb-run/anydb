//! Extension header shared by chunked and AutoID lists.
//!
//! The header freezes the chunk width at creation time, so a later runtime
//! configuration change never reinterprets existing chunk boundaries. AutoID
//! lists keep the cursor at zero and use only the width.

use anydb_valkey_store::ValkeyMeta;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I64, U16},
};

use crate::{
  cfg::DEFAULT_CHUNK_ITEM_MAX,
  error::{Error, Result},
};

/// Current on-disk format version of one list extension header.
pub(crate) const LIST_EXT_FORMAT_VER: u8 = 1;

/// Fixed big-endian extension header of one chunked or AutoID list.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ListExtHeader {
  head: I64,
  tail: I64,
  chunk_width: U16,
  format_ver: u8,
  reserved: u8,
}

/// Decodes the extension header of one chunked or AutoID list.
fn decode(meta: &ValkeyMeta) -> Result<(i64, i64, i64)> {
  let (header, rest) =
    ListExtHeader::ref_from_prefix(meta.ext_header.as_slice()).map_err(|_| Error::CorruptList)?;
  if !rest.is_empty() {
    return Err(Error::CorruptList);
  }
  if header.format_ver != LIST_EXT_FORMAT_VER {
    return Err(Error::CorruptList);
  }
  let width = usize::from(header.chunk_width.get());
  if width == 0 || width > DEFAULT_CHUNK_ITEM_MAX {
    return Err(Error::CorruptList);
  }
  let head = header.head.get();
  let tail = header.tail.get();
  if head > tail {
    return Err(Error::CorruptList);
  }
  Ok((
    head,
    tail,
    i64::try_from(width).map_err(|_| Error::CorruptList)?,
  ))
}

/// Position head and tail of one chunked list.
pub(crate) fn head_tail(meta: &ValkeyMeta) -> Result<(i64, i64)> {
  decode(meta).map(|(head, tail, _)| (head, tail))
}

/// Persisted chunk width of one chunked or AutoID list.
pub(crate) fn chunk_width(meta: &ValkeyMeta) -> Result<i64> {
  decode(meta).map(|(_, _, width)| width)
}

/// Stores the head, tail and chunk width of one chunked list.
pub(crate) fn set_head_tail(meta: &mut ValkeyMeta, head: i64, tail: i64, width: i64) -> Result<()> {
  encode(meta, head, tail, width)
}

/// Stores only the chunk width of one AutoID list.
pub(crate) fn set_autoid_width(meta: &mut ValkeyMeta, width: i64) -> Result<()> {
  encode(meta, 0, 0, width)
}

fn encode(meta: &mut ValkeyMeta, head: i64, tail: i64, width: i64) -> Result<()> {
  let width = u16::try_from(width).map_err(|_| Error::CorruptList)?;
  if width == 0 || usize::from(width) > DEFAULT_CHUNK_ITEM_MAX {
    return Err(Error::CorruptList);
  }
  let header = ListExtHeader {
    head: I64::new(head),
    tail: I64::new(tail),
    chunk_width: U16::new(width),
    format_ver: LIST_EXT_FORMAT_VER,
    reserved: 0,
  };
  meta.ext_header = header.as_bytes().to_vec();
  Ok(())
}
