//! Binary row and FTS tokenizer codecs for the `anydb_spi_rel` KV bridge.

use anydb_spi_rel::{
  RelResult, decode_spi_row as spi_decode_row, encode_spi_row as spi_encode_row,
};
pub(crate) use anydb_spi_rel::{has_null_datum, tokenize_text};
use anydb_spi_type::{ColId, OwnedDatum};

/// Encodes `(ColId, OwnedDatum)` pairs into a compact self-contained row payload.
pub fn encode_spi_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  spi_encode_row(col_li)
}

/// Decodes a compact row payload, returning `RelErr::TypeMismatch` on failure.
pub fn decode_spi_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  spi_decode_row(raw)
}
