//! Re-exports of authoritative R03 physical key layout helpers from `anydb_spi_rel`.

pub use anydb_spi_rel::shard_prefix_of;
pub(crate) use anydb_spi_rel::{
  DecodedKey, decode_kv_key, fts_key, index_range_bounds, non_unique_index_key,
  non_unique_key_prefix, prefix_upper, row_key, row_prefix, unique_index_key,
};
