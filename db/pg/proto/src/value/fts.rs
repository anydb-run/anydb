//! Text and PostgreSQL wire-binary codecs for `tsvector` and `tsquery`.

use core::{cmp::Reverse, fmt::Write as _};

use anydb_spi_type::{TsQueryRef, TsVectorRef};
use fts_kernel::{TsQuery, TsVector};

use super::VecWriter;
use crate::{
  buf::Reader,
  error::{ProtoError, Result},
};

const MAX_VARINT_LEN: usize = 10;
const NIBBLE_MAX: u8 = 14;
const NIBBLE_ESCAPE: u8 = 15;
const NIBBLE_MASK: u8 = 0x0f;
pub(super) const POSITION_MAX: u16 = 16_383;
const WEIGHT_DEFAULT_BYTE: u8 = b'D';

pub(super) struct VarCursor<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> VarCursor<'a> {
  pub(super) const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  pub(super) fn remaining(&self) -> usize {
    self.raw.len().saturating_sub(self.pos)
  }

  pub(super) fn u8(&mut self, what: &'static str) -> Result<u8> {
    let byte = *self.raw.get(self.pos).ok_or(ProtoError::BadValue(what))?;
    self.pos += 1;
    Ok(byte)
  }

  pub(super) fn take(&mut self, len: usize, what: &'static str) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(ProtoError::BadValue(what))?;
    let slice = self
      .raw
      .get(self.pos..end)
      .ok_or(ProtoError::BadValue(what))?;
    self.pos = end;
    Ok(slice)
  }

  pub(super) fn var_u64(&mut self, what: &'static str) -> Result<u64> {
    let mut value = 0_u64;
    let mut shift = 0_u32;
    for _ in 0..MAX_VARINT_LEN {
      let byte = self.u8(what)?;
      if (shift != 0 && byte == 0) || (shift == 63 && byte > 1) {
        return Err(ProtoError::BadValue(what));
      }
      value |= u64::from(byte & 0x7f) << shift;
      if byte & 0x80 == 0 {
        return Ok(value);
      }
      shift += 7;
    }
    Err(ProtoError::BadValue(what))
  }

  pub(super) fn var_usize(&mut self, what: &'static str) -> Result<usize> {
    usize::try_from(self.var_u64(what)?).map_err(|_| ProtoError::BadValue(what))
  }

  fn nibble_len(&mut self, nibble: u8, what: &'static str) -> Result<usize> {
    if nibble != NIBBLE_ESCAPE {
      return Ok(usize::from(nibble));
    }
    self
      .var_usize(what)?
      .checked_add(usize::from(NIBBLE_ESCAPE))
      .ok_or(ProtoError::BadValue(what))
  }
}

pub(super) fn push_var_u64(out: &mut Vec<u8>, mut value: u64) {
  while value > 0x7f {
    out.push(((value as u8) & 0x7f) | 0x80);
    value >>= 7;
  }
  out.push(value as u8);
}

#[inline]
const fn len_nibble(len: usize) -> u8 {
  if len <= NIBBLE_MAX as usize {
    len as u8
  } else {
    NIBBLE_ESCAPE
  }
}

/// Renders one compact `tsvector` in PostgreSQL text form.
pub(crate) fn write_tsvector_text(out: &mut Vec<u8>, tsvec: TsVectorRef<'_>) -> Result<()> {
  let vec = TsVector::decode(tsvec.as_bytes()).map_err(|_| ProtoError::BadValue("tsvector"))?;
  write!(VecWriter(out), "{vec}").map_err(|_| ProtoError::BadValue("tsvector"))
}

/// Parses PostgreSQL `tsvector` text into compact `fts_kernel` wire bytes.
pub(crate) fn parse_tsvector_text(text: &str, out: &mut Vec<u8>) -> Result<()> {
  let vec = TsVector::parse(text).map_err(|_| ProtoError::BadValue("tsvector"))?;
  let encoded = vec.encode().map_err(|_| ProtoError::BadValue("tsvector"))?;
  out.clear();
  out.extend_from_slice(&encoded);
  Ok(())
}

/// Renders one compact `tsquery` in PostgreSQL text form.
pub(crate) fn write_tsquery_text(out: &mut Vec<u8>, tsq: TsQueryRef<'_>) -> Result<()> {
  let query = TsQuery::decode(tsq.as_bytes()).map_err(|_| ProtoError::BadValue("tsquery"))?;
  write!(VecWriter(out), "{query}").map_err(|_| ProtoError::BadValue("tsquery"))
}

/// Parses PostgreSQL `tsquery` text into compact `fts_kernel` wire bytes.
pub(crate) fn parse_tsquery_text(text: &str, out: &mut Vec<u8>) -> Result<()> {
  let query = TsQuery::parse(text).map_err(|_| ProtoError::BadValue("tsquery"))?;
  let encoded = query.encode();
  out.clear();
  out.extend_from_slice(&encoded);
  Ok(())
}

/// Writes one `tsvector` in PostgreSQL `tsvectorsend` binary wire format.
pub(crate) fn write_tsvector_binary(out: &mut Vec<u8>, tsvec: TsVectorRef<'_>) -> Result<()> {
  let mut cur = VarCursor::new(tsvec.as_bytes());
  let lexeme_cnt = cur.var_usize("tsvector")?;
  let nentries = i32::try_from(lexeme_cnt).map_err(|_| ProtoError::BadValue("tsvector"))?;
  out.extend_from_slice(&nentries.to_be_bytes());
  let mut text_buf: Vec<u8> = Vec::new();
  for _ in 0..lexeme_cnt {
    let hdr = cur.u8("tsvector")?;
    let shared = cur.nibble_len(hdr >> 4, "tsvector")?;
    let suffix_len = cur.nibble_len(hdr & NIBBLE_MASK, "tsvector")?;
    if shared > text_buf.len() {
      return Err(ProtoError::BadValue("tsvector"));
    }
    let suffix = cur.take(suffix_len, "tsvector")?;
    text_buf.truncate(shared);
    text_buf.extend_from_slice(suffix);
    if text_buf.is_empty() || text_buf.contains(&0) {
      return Err(ProtoError::BadValue("tsvector"));
    }
    out.extend_from_slice(&text_buf);
    out.push(0);
    let pos_cnt = cur.var_usize("tsvector")?;
    if pos_cnt == 0 {
      let _weight = cur.u8("tsvector")?;
      out.extend_from_slice(&0_u16.to_be_bytes());
      continue;
    }
    let npos = u16::try_from(pos_cnt).map_err(|_| ProtoError::BadValue("tsvector"))?;
    out.extend_from_slice(&npos.to_be_bytes());
    let mut prev_pos = 0_u16;
    for _ in 0..pos_cnt {
      let encoded = cur.var_u64("tsvector")?;
      let delta = u16::try_from(encoded >> 2).map_err(|_| ProtoError::BadValue("tsvector"))?;
      prev_pos = prev_pos
        .checked_add(delta)
        .ok_or(ProtoError::BadValue("tsvector"))?;
      if prev_pos == 0 || prev_pos > POSITION_MAX {
        return Err(ProtoError::BadValue("tsvector"));
      }
      let tag = (encoded & 0b11) as u16;
      let wep = (tag << 14) | (prev_pos & POSITION_MAX);
      out.extend_from_slice(&wep.to_be_bytes());
    }
  }
  if cur.remaining() != 0 {
    return Err(ProtoError::BadValue("tsvector"));
  }
  Ok(())
}

/// Decodes PostgreSQL `tsvectorrecv` binary bytes into compact `fts_kernel` wire bytes.
pub(crate) fn decode_tsvector_binary(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
  type TsPos = (u16, u8);
  type TsEntry<'a> = (&'a str, Vec<TsPos>);

  let mut r = Reader::new(raw);
  let nentries = r.i32()?;
  let cnt = usize::try_from(nentries)
    .map_err(|_| ProtoError::BadNumber("tsvector", i64::from(nentries)))?;
  if cnt > r.remaining() / 4 {
    return Err(ProtoError::BadValue("tsvector"));
  }
  let mut entries: Vec<TsEntry<'_>> = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let lexeme = r.cstr()?;
    if lexeme.is_empty() {
      return Err(ProtoError::BadValue("tsvector"));
    }
    let npos = usize::from(r.u16()?);
    if npos > usize::from(POSITION_MAX) || npos.saturating_mul(2) > r.remaining() {
      return Err(ProtoError::BadValue("tsvector"));
    }
    let mut pos_li = Vec::with_capacity(npos);
    for _ in 0..npos {
      let wep = r.u16()?;
      let pos = wep & POSITION_MAX;
      let tag = ((wep >> 14) & 0b11) as u8;
      if pos == 0 {
        return Err(ProtoError::BadValue("tsvector"));
      }
      pos_li.push((pos, tag));
    }
    entries.push((lexeme, pos_li));
  }
  r.finish()?;

  entries.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
  let mut merged: Vec<TsEntry<'_>> = Vec::with_capacity(entries.len());
  for (lexeme, mut pos_li) in entries {
    if let Some((last_lex, last_pos)) = merged.last_mut()
      && *last_lex == lexeme
    {
      last_pos.append(&mut pos_li);
    } else {
      merged.push((lexeme, pos_li));
    }
  }
  for (_, pos_li) in &mut merged {
    pos_li.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(Reverse(a.1).cmp(&Reverse(b.1))));
    pos_li.dedup_by_key(|item| item.0);
  }

  out.clear();
  push_var_u64(out, merged.len() as u64);
  let mut prev: &[u8] = &[];
  for (lexeme, pos_li) in merged {
    let bytes = lexeme.as_bytes();
    let shared = prev.iter().zip(bytes).take_while(|(l, r)| l == r).count();
    let suffix = &bytes[shared..];
    let shared_nib = len_nibble(shared);
    let suffix_nib = len_nibble(suffix.len());
    out.push((shared_nib << 4) | suffix_nib);
    if shared_nib == NIBBLE_ESCAPE {
      push_var_u64(out, (shared - usize::from(NIBBLE_ESCAPE)) as u64);
    }
    if suffix_nib == NIBBLE_ESCAPE {
      push_var_u64(out, (suffix.len() - usize::from(NIBBLE_ESCAPE)) as u64);
    }
    out.extend_from_slice(suffix);
    push_var_u64(out, pos_li.len() as u64);
    if pos_li.is_empty() {
      out.push(WEIGHT_DEFAULT_BYTE);
    } else {
      let mut prev_pos = 0_u16;
      for (pos, tag) in pos_li {
        let delta = u64::from(pos - prev_pos);
        push_var_u64(out, (delta << 2) | u64::from(tag));
        prev_pos = pos;
      }
    }
    prev = bytes;
  }
  Ok(())
}
