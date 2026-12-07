//! Fory-framed list chunks shared by list and stream containers.
//!
//! A chunk carries an element count followed by length-prefixed byte payloads.
//! Keeping the body independent of `anydb_fory` struct metadata lets a chunk
//! survive an unrelated wire-schema upgrade. A list chunk additionally carries
//! the offset of its first element inside the fixed-width chunk window, so a
//! head or tail chunk may stay partially filled without losing its position.

use anydb_fory::{Frame, FrameBody};

use crate::error::{Error, Result};

const LEN_BYTE_CNT: usize = 4;
const OFF_BYTE_CNT: usize = 1;

/// One decoded list chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListChunk {
  /// Offset of the first element inside the chunk window.
  pub start_off: u8,
  /// Elements in logical order.
  pub item_li: Vec<Vec<u8>>,
}

/// Encodes a list chunk into an adaptive Fory frame.
pub(crate) fn encode_list_chunk(chunk: &ListChunk) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(1 + LEN_BYTE_CNT + chunk.item_li.len() * LEN_BYTE_CNT);
  body.push(chunk.start_off);
  encode_items_body(&chunk.item_li, &mut body)?;
  Ok(Frame::pack_adaptive(&body)?)
}

/// Decodes a list chunk produced by [`encode_list_chunk`].
pub(crate) fn decode_list_chunk(raw: &[u8]) -> Result<ListChunk> {
  let body = Frame::unpack(raw)?;
  let raw = FrameBody::as_ref(&body);
  let (off_raw, items_raw) = raw
    .split_at_checked(OFF_BYTE_CNT)
    .ok_or(Error::CorruptChunk)?;
  let start_off = *off_raw.first().ok_or(Error::CorruptChunk)?;
  Ok(ListChunk {
    start_off,
    item_li: decode_items_body(items_raw)?,
  })
}

/// Encodes a list chunk into an adaptive Fory frame.
pub fn encode_chunk(item_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(LEN_BYTE_CNT + item_li.len() * LEN_BYTE_CNT);
  encode_items_body(item_li, &mut body)?;
  Ok(Frame::pack_adaptive(&body)?)
}

/// Decodes a chunk produced by [`encode_chunk`].
pub fn decode_chunk(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  let body = Frame::unpack(raw)?;
  decode_items_body(FrameBody::as_ref(&body))
}

/// Encodes the inline item sequence carried inside `ValkeyMeta::ext_header`.
pub(crate) fn encode_inline_items(item_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(LEN_BYTE_CNT + item_li.len() * LEN_BYTE_CNT);
  encode_items_body(item_li, &mut body)?;
  Ok(body)
}

/// Decodes an inline item sequence produced by [`encode_inline_items`].
pub(crate) fn decode_inline_items(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  decode_items_body(raw)
}

fn encode_items_body(item_li: &[Vec<u8>], out: &mut Vec<u8>) -> Result<()> {
  let cnt = u32::try_from(item_li.len()).map_err(|_| Error::ChunkLimit)?;
  out.extend_from_slice(&cnt.to_be_bytes());
  for item in item_li {
    let len = u32::try_from(item.len()).map_err(|_| Error::ChunkLimit)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(item);
  }
  Ok(())
}

fn decode_items_body(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  let mut reader = ChunkReader { raw, pos: 0 };
  let cnt = reader.read_u32()? as usize;
  // Every element costs at least its four-byte length header, so a declared
  // count larger than the remaining bytes is corrupt and never pre-allocates.
  if cnt > raw.len() / LEN_BYTE_CNT {
    return Err(Error::CorruptChunk);
  }
  let mut item_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let len = reader.read_u32()? as usize;
    item_li.push(reader.read_bytes(len)?.to_vec());
  }
  if reader.pos != raw.len() {
    return Err(Error::CorruptChunk);
  }
  Ok(item_li)
}

struct ChunkReader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> ChunkReader<'a> {
  fn read_u32(&mut self) -> Result<u32> {
    let end = self
      .pos
      .checked_add(LEN_BYTE_CNT)
      .ok_or(Error::CorruptChunk)?;
    let raw = self.raw.get(self.pos..end).ok_or(Error::CorruptChunk)?;
    let arr: [u8; LEN_BYTE_CNT] = raw.try_into().map_err(|_| Error::CorruptChunk)?;
    self.pos = end;
    Ok(u32::from_be_bytes(arr))
  }

  fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::CorruptChunk)?;
    let raw = self.raw.get(self.pos..end).ok_or(Error::CorruptChunk)?;
    self.pos = end;
    Ok(raw)
  }
}
