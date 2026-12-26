//! Delegated row, order-preserving index key, and FTS codecs backed by `anydb_spi_rel`.

pub use anydb_spi_rel::try_encode_spi_key_col as try_encode_key_col;
use anydb_spi_rel::{RelResult, decode_spi_row, encode_spi_row};
pub(crate) use anydb_spi_rel::{
  extract_key_li, has_null_datum, has_null_owned, tokenize_text,
  try_encode_spi_owned_key_col as try_encode_owned_key_col,
};
use anydb_spi_type::{ColId, OwnedDatum};

/// Encodes a list of `(ColId, OwnedDatum)` pairs into a compact self-contained row buffer.
pub fn encode_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  encode_spi_row(col_li)
}

/// Decodes a compact row buffer, propagating malformed row errors.
pub fn decode_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  decode_spi_row(raw)
}
