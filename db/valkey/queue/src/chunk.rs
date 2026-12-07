//! Fory-framed list chunks shared by list and stream containers.
//!
//! A chunk carries an element count followed by length-prefixed byte payloads.
//! Keeping the body independent of `anydb_fory` struct metadata lets a chunk
//! survive an unrelated wire-schema upgrade.

use anydb_fory::{Frame, FrameBody};

use crate::error::{Error, Result};

const LEN_BYTE_CNT: usize = 4;

/// Encodes a list chunk into an adaptive Fory frame.
pub fn encode_chunk(item_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let body_len = item_li
    .iter()
    .try_fold(LEN_BYTE_CNT, |acc, item| {
      acc.checked_add(LEN_BYTE_CNT)?.checked_add(item.len())
    })
    .ok_or(Error::ChunkLimit)?;
  let mut body = Vec::with_capacity(body_len);
  body.extend_from_slice(
    &u32::try_from(item_li.len())
      .map_err(|_| Error::ChunkLimit)?
      .to_be_bytes(),
  );
  for item in item_li {
    let len = u32::try_from(item.len()).map_err(|_| Error::ChunkLimit)?;
    body.extend_from_slice(&len.to_be_bytes());
    body.extend_from_slice(item);
  }
  Ok(Frame::pack_adaptive(&body)?)
}

/// Decodes a chunk produced by [`encode_chunk`].
pub fn decode_chunk(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  let body = Frame::unpack(raw)?;
  let raw = FrameBody::as_ref(&body);
  let mut reader = ChunkReader { raw, pos: 0 };
  let cnt = reader.read_u32()? as usize;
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
