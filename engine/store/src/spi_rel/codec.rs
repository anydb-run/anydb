//! Binary row, FTS tokenizer, and partition comparison codecs for the
//! `anydb_spi_rel` KV bridge.

pub(crate) use anydb_spi_rel::{
  cmp_owned_datum, extract_key_li, has_null_datum, has_null_owned, tokenize_text,
};
use anydb_spi_rel::{
  RelResult, decode_spi_row as spi_decode_row, encode_spi_row as spi_encode_row,
  hash_partition_bucket as spi_hash_partition_bucket,
};
use anydb_spi_type::{ColId, Datum, OwnedDatum};
use ihash::hash64;

use super::key::encode_spi_key_col;

/// Encodes `(ColId, OwnedDatum)` pairs into a canonical `SROW` payload.
pub fn encode_spi_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  spi_encode_row(col_li)
}

/// Decodes a canonical `SROW` row payload, returning `RelErr::TypeMismatch` on failure.
pub fn decode_spi_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  spi_decode_row(raw)
}

/// Computes a deterministic hash bucket remainder for partition routing.
pub(crate) fn hash_partition_bucket(key_li: &[Datum<'_>], modulus: u32) -> u32 {
  spi_hash_partition_bucket(key_li, modulus, encode_spi_key_col, hash64)
}
