//! TiKV wire codecs: row format v2, comparable datum, `VectorFloat32` and
//! relative logical keys.
//!
//! Keys produced here are relative to one API v2 keyspace: `kv/tikv` is the
//! only layer that injects or strips the `x{keyspace}` prefix.

mod datum_codec;
mod decimal;
mod error;
mod key_codec;
mod row_v2;
mod tikv_wire;
mod time;
mod varint;
mod vector;

pub use datum_codec::{
  BYTEA_TAG, INT_TAG, KeyDatum, MAX_TAG, UINT_TAG, decode, decode_bool_i64, decode_comparable_f64,
  decode_key, decode_value, encode_key, encode_key_li, encode_value, encode_value_f64,
  key_datum_len, value_datum_len,
};
pub use decimal::{
  DECIMAL_INFINITY, DECIMAL_NAN, DECIMAL_NEG_INFINITY, decode_chunk_decimal, decode_decimal,
  decode_numeric, encode_decimal, encode_decimal_value, encode_numeric_key_into,
};
pub use error::Error;
pub use key_codec::{
  CLUSTERED_NON_UNIQUE_INDEX_VALUE, CLUSTERED_VALUE_HEAD, CLUSTERED_VALUE_HEAD_LEN, ID_LEN,
  INDEX_PREFIX_SEP, INT_HANDLE_LEN, KeyBuf, MIN_COMMON_HANDLE_LEN, NON_UNIQUE_INDEX_VALUE,
  PREFIX_LEN, RECORD_PREFIX_SEP, SCOPE_UPPER_TAG,
  SIGN_MARK, TABLE_PREFIX, TupleBuf, decode_common_handle_index_value, decode_i64, decode_memcmp,
  decode_scope_datum, encode_common_handle_index_value, encode_i64, encode_index_key,
  encode_memcmp, encode_scope_datum, push_index_prefix, push_record_prefix, scope_index_range,
  scope_prefix_range, scope_range, sql_range_end, table_end,
};
pub use row_v2::{
  RowCell, RowColumn, RowFieldLen, RowV2, encode_row_layout, encode_row_layout_xmin,
  encode_row_with_xmin,
};
pub use tikv_wire::{
  MAX_TIKV_NUMERIC_PREC, MAX_TIKV_NUMERIC_SCALE, encode_tikv_column_default,
  is_tikv_table_scan_wire,
};
pub use time::{
  MyTime, NANO_PER_MICRO, decode_date_wire, decode_v2_i64, decode_v2_u64, encode_date_wire,
  encode_v2_i64, encode_v2_u64,
};
pub use varint::{decode_var_i64, decode_var_u64, encode_var_i64, encode_var_u64};
pub use vector::{VectorFloat32, VectorFloat32Ref};
