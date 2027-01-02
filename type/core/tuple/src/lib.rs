//! AnyDB tuple codecs: compact O(1) row format, comparable datum, `VectorFloat32`
//! and unified physical keys.
//!
//! Keys produced here are relative to one logical keyspace: the storage layer
//! injects or strips the `x{keyspace}` prefix.

mod decimal;
mod decimal_key;
mod error;
mod key_codec;
mod key_datum;
mod row_int;
mod row_v2;
mod vector;

pub use decimal::{
  DECIMAL_INFINITY, DECIMAL_NAN, DECIMAL_NEG_INFINITY, decode_decimal, decode_numeric,
  encode_decimal, encode_decimal_value,
};
pub use decimal_key::{encode_numeric_key_into, encode_small_numeric_key_into};
pub use error::Error;
pub use key_codec::{
  CLUSTERED_NON_UNIQUE_INDEX_VALUE, CLUSTERED_VALUE_HEAD, CLUSTERED_VALUE_HEAD_LEN,
  COLOCATED_PREFIX, FTS_TAG, ID_LEN, INDEX_TAG, INT_HANDLE_LEN, KeyBuf, MIN_COMMON_HANDLE_LEN,
  NON_UNIQUE_INDEX_VALUE, PREFIX_LEN, ROW_TAG, SSI_TAG, TABLE_PREFIX, TupleBuf,
  decode_common_handle_index_value, encode_common_handle_index_value, encode_index_key,
  push_fts_prefix, push_index_prefix, push_record_prefix, record_prefix_arr, sql_range_end,
  table_boundary, table_end,
};
pub use key_datum::{
  BYTEA_TAG, INT_TAG, KeyDatum, UINT_TAG, decode_bool_i64, decode_key, decode_value,
  encode_inet_key_into, encode_key, encode_key_li, encode_value, histogram_value, key_datum_len,
  value_datum_len,
};
pub use row_int::{
  decode_date_wire, decode_v2_i64, decode_v2_u64, encode_date_wire, encode_v2_i64, encode_v2_u64,
};
pub use row_v2::{
  ColSlotLayout, ROW_VERSION, RowCell, RowFieldLen, RowKeyAad, RowSchema, RowV2,
  dense_row_meta_len, encode_dense_row_layout, encode_dense_row_layout_xmin,
  encode_dense_row_layout_xmin_reserved, encode_row_layout, encode_row_layout_reserved,
  encode_row_layout_xmin, encode_row_layout_xmin_reserved, row_header_len,
};
pub use vector::{VectorFloat32, VectorFloat32Ref, VectorFloat32Val};
