//! Persisted `FT.CURSOR` payloads for search and aggregate replies.
//!
//! A cursor row holds the not-yet-returned rows of one page stream, so any
//! stateless node can serve the next `FT.CURSOR READ` after the producer has
//! committed the row.

use std::collections::BTreeMap;

use crate::{
  aggregate::AggRow,
  codec::{Reader, put_bytes, put_str, put_u32, put_u64},
  error::{Error, Result},
  record::{decode_field_value, encode_field_value},
  search::SearchHit,
  value::AggValue,
};

/// Cursor payload holding search hits.
pub const CURSOR_SEARCH: u8 = 0;
/// Cursor payload holding aggregate rows.
pub const CURSOR_AGG: u8 = 1;

/// Encodes one search result stream.
#[must_use]
pub fn encode_search(hit_li: &[SearchHit]) -> Vec<u8> {
  let mut out = vec![CURSOR_SEARCH];
  put_u32(&mut out, u32::try_from(hit_li.len()).unwrap_or(u32::MAX));
  for hit in hit_li {
    put_u64(&mut out, hit.doc_id);
    put_bytes(&mut out, &hit.key);
    out.extend_from_slice(&hit.score.to_bits().to_be_bytes());
    put_u32(
      &mut out,
      u32::try_from(hit.field_li.len()).unwrap_or(u32::MAX),
    );
    for (name, value) in &hit.field_li {
      put_str(&mut out, name);
      encode_field_value(value, &mut out);
    }
  }
  out
}

/// Decodes one search result stream.
pub fn decode_search(raw: &[u8]) -> Result<Vec<SearchHit>> {
  let mut reader = Reader::new(raw);
  if reader.u8()? != CURSOR_SEARCH {
    return Err(Error::Corrupt(Box::from("cursor kind")));
  }
  let cnt = reader.u32()?;
  let mut out = Vec::with_capacity(cnt as usize);
  for _ in 0..cnt {
    let doc_id = reader.u64()?;
    let key = reader.key()?;
    let score = f64::from_bits(reader.u64()?);
    let field_cnt = reader.u32()?;
    let mut field_li = Vec::with_capacity(field_cnt as usize);
    for _ in 0..field_cnt {
      let name = reader.str()?;
      let value = decode_field_value(&mut reader)?;
      field_li.push((name, value));
    }
    out.push(SearchHit {
      doc_id,
      key,
      score,
      field_li,
    });
  }
  Ok(out)
}

/// Encodes one aggregate result stream.
#[must_use]
pub fn encode_agg(row_li: &[AggRow]) -> Vec<u8> {
  let mut out = vec![CURSOR_AGG];
  put_u32(&mut out, u32::try_from(row_li.len()).unwrap_or(u32::MAX));
  for row in row_li {
    put_u32(
      &mut out,
      u32::try_from(row.value_map.len()).unwrap_or(u32::MAX),
    );
    for (name, value) in &row.value_map {
      put_str(&mut out, name);
      encode_agg_value(value, &mut out);
    }
  }
  out
}

/// Decodes one aggregate result stream.
pub fn decode_agg(raw: &[u8]) -> Result<Vec<AggRow>> {
  let mut reader = Reader::new(raw);
  if reader.u8()? != CURSOR_AGG {
    return Err(Error::Corrupt(Box::from("cursor kind")));
  }
  let cnt = reader.u32()?;
  let mut out = Vec::with_capacity(cnt as usize);
  for _ in 0..cnt {
    let field_cnt = reader.u32()?;
    let mut value_map: BTreeMap<Box<str>, AggValue> = BTreeMap::new();
    for _ in 0..field_cnt {
      let name = reader.str()?;
      value_map.insert(name, decode_agg_value(&mut reader)?);
    }
    out.push(AggRow { value_map });
  }
  Ok(out)
}

fn encode_agg_value(value: &AggValue, out: &mut Vec<u8>) {
  match value {
    AggValue::Null => out.push(0),
    AggValue::Number(number) => {
      out.push(1);
      out.extend_from_slice(&number.to_bits().to_be_bytes());
    }
    AggValue::Text(text) => {
      out.push(2);
      put_str(out, text);
    }
  }
}

fn decode_agg_value(reader: &mut Reader<'_>) -> Result<AggValue> {
  Ok(match reader.u8()? {
    0 => AggValue::Null,
    1 => AggValue::Number(f64::from_bits(reader.u64()?)),
    2 => AggValue::Text(reader.str()?),
    _ => return Err(Error::Corrupt(Box::from("aggregate cursor value"))),
  })
}

/// Splits one decoded search stream into the returned page and its remainder.
#[must_use]
pub fn split_search(mut hit_li: Vec<SearchHit>, count: usize) -> (Vec<SearchHit>, Option<Vec<u8>>) {
  if hit_li.len() <= count {
    return (hit_li, None);
  }
  let remainder = hit_li.split_off(count);
  (hit_li, Some(encode_search(&remainder)))
}

/// Splits one decoded aggregate stream into the returned page and its remainder.
#[must_use]
pub fn split_agg(mut row_li: Vec<AggRow>, count: usize) -> (Vec<AggRow>, Option<Vec<u8>>) {
  if row_li.len() <= count {
    return (row_li, None);
  }
  let remainder = row_li.split_off(count);
  (row_li, Some(encode_agg(&remainder)))
}
