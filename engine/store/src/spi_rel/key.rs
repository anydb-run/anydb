//! Re-exports of authoritative R03 physical key layout and `ordkey` encoders from `anydb_spi_rel`.

pub use anydb_spi_rel::{
  DecodedKey, decode_kv_key, rel_colocated_domain_range, rel_table_range, try_encode_spi_key_col,
};
pub(crate) use anydb_spi_rel::{
  fts_key, index_range_bounds, non_unique_index_key, non_unique_key_prefix, prefix_upper, row_key,
  row_prefix, unique_index_key,
};
