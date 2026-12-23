//! Binary row, FTS tokenizer, and partition comparison codecs for the
//! `anydb_spi_rel` KV bridge.

use core::{cmp::Ordering, mem::take};

use anydb_spi_rel::{
  RelResult, decode_spi_row as spi_decode_row, encode_spi_row as spi_encode_row,
};
use anydb_spi_type::{ColId, Datum, OwnedDatum};
use ihash::hash64;

use super::key::encode_spi_key_col;

/// Encodes `(ColId, OwnedDatum)` pairs into a canonical `SROW` payload.
pub fn encode_spi_row(col_li: &[(ColId, OwnedDatum)]) -> Vec<u8> {
  spi_encode_row(col_li).unwrap_or_default()
}

/// Decodes a canonical `SROW` row payload, returning `RelErr::TypeMismatch` on failure.
pub fn decode_spi_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  spi_decode_row(raw)
}

/// Extracts ordered key values for `key_col_li` from a decoded row.
pub(crate) fn extract_key_li(row: &[(ColId, OwnedDatum)], key_col_li: &[ColId]) -> Vec<OwnedDatum> {
  let mut out = Vec::with_capacity(key_col_li.len());
  for cid in key_col_li {
    let found = row
      .iter()
      .find(|(id, _)| id == cid)
      .map(|(_, v)| v.clone())
      .unwrap_or(OwnedDatum::Null);
    out.push(found);
  }
  out
}

/// Whether any datum in `col_li` is SQL `NULL`.
#[inline]
pub(crate) fn has_null_owned(col_li: &[OwnedDatum]) -> bool {
  col_li.iter().any(|d| matches!(d, OwnedDatum::Null))
}

/// Whether any borrowed datum in `col_li` is SQL `NULL`.
#[inline]
pub(crate) fn has_null_datum(col_li: &[Datum<'_>]) -> bool {
  col_li.iter().any(|d| d.is_null())
}

/// Lowercase alphanumeric tokenizer used by `KvRelTxn` and `RelFts`.
pub(crate) fn tokenize_text(text: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut cur = String::new();
  for ch in text.chars() {
    if ch.is_alphanumeric() {
      for low in ch.to_lowercase() {
        cur.push(low);
      }
    } else if !cur.is_empty() {
      out.push(take(&mut cur));
    }
  }
  if !cur.is_empty() {
    out.push(cur);
  }
  out.sort();
  out.dedup();
  out
}

/// Computes a deterministic hash bucket remainder for partition routing.
pub(crate) fn hash_partition_bucket(key_li: &[Datum<'_>], modulus: u32) -> u32 {
  if modulus == 0 {
    return 0;
  }
  let mut buf = Vec::new();
  encode_spi_key_col(key_li, &mut buf);
  (hash64(&buf) % u64::from(modulus)) as u32
}

/// Compares two owned datums for range partition pruning and routing.
pub(crate) fn cmp_owned_datum(a: &OwnedDatum, b: &OwnedDatum) -> Option<Ordering> {
  match (a, b) {
    (OwnedDatum::Null, OwnedDatum::Null) => Some(Ordering::Equal),
    (OwnedDatum::Bool(x), OwnedDatum::Bool(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int1(x), OwnedDatum::Int1(y)) => Some(x.cmp(y)),
    (OwnedDatum::Uint1(x), OwnedDatum::Uint1(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int2(x), OwnedDatum::Int2(y)) => Some(x.cmp(y)),
    (OwnedDatum::Uint2(x), OwnedDatum::Uint2(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int4(x), OwnedDatum::Int4(y)) => Some(x.cmp(y)),
    (OwnedDatum::Uint4(x), OwnedDatum::Uint4(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int8(x), OwnedDatum::Int8(y)) => Some(x.cmp(y)),
    (OwnedDatum::Uint8(x), OwnedDatum::Uint8(y)) => Some(x.cmp(y)),
    (OwnedDatum::Int4(x), OwnedDatum::Int8(y)) => Some(i64::from(*x).cmp(y)),
    (OwnedDatum::Int8(x), OwnedDatum::Int4(y)) => Some(x.cmp(&i64::from(*y))),
    (OwnedDatum::Text(x), OwnedDatum::Text(y)) => Some(x.cmp(y)),
    (OwnedDatum::Bytea(x), OwnedDatum::Bytea(y)) => Some(x.cmp(y)),
    (OwnedDatum::Timestamp(x), OwnedDatum::Timestamp(y)) => Some(x.cmp(y)),
    (OwnedDatum::Date(x), OwnedDatum::Date(y)) => Some(x.cmp(y)),
    _ => None,
  }
}
