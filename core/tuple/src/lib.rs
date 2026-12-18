//! TiKV wire codecs: row format v2, comparable datum, `VectorFloat32` and
//! relative logical keys.
//!
//! Keys produced here are relative to one API v2 keyspace: `kv/tikv` is the
//! only layer that injects or strips the `x{keyspace}` prefix.

mod datum_codec;
mod decimal;
mod error;
mod global_index;
mod key_codec;
mod row_v2;
mod time;
mod varint;
mod vector;

pub use datum_codec::{
  BYTEA_TAG, INT_TAG, KeyDatum, MAX_TAG, UINT_TAG, datum_len, decode, decode_comparable_f64,
  encode_key, encode_key_li, encode_value, encode_value_f64,
};
pub use decimal::{
  DECIMAL_INFINITY, DECIMAL_NAN, DECIMAL_NEG_INFINITY, decode_chunk_decimal, decode_decimal,
  decode_numeric, encode_decimal, encode_decimal_value, encode_numeric_key_into,
};
pub use error::Error;
pub use global_index::{
  GLOBAL_INDEX_VALUE_FRAME_LEN, GLOBAL_INDEX_VALUE_VERSION, GlobalIndexValue,
  GlobalIndexValueError, GlobalIndexValueResult, PARTITION_ID_FLAG, decode_global_index_value,
  encode_global_index_value, encode_partition_id, is_global_index_value, rebind_global_index_value,
};
pub use key_codec::{
  ID_LEN, INDEX_PREFIX_SEP, INT_HANDLE_LEN, KeyBuf, NON_UNIQUE_INDEX_VALUE, PREFIX_LEN,
  RECORD_PREFIX_SEP, SIGN_MARK, TABLE_PREFIX, TupleBuf, decode_i64, decode_memcmp,
  encode_common_handle_index_value, encode_i64, encode_index_key, encode_memcmp,
  encode_scope_datum, push_index_prefix, push_record_prefix, scope_index_range, scope_range,
  sql_range_end, table_end,
};
pub use row_v2::{
  ChecksumSink, RowCell, RowChecksumSpec, RowColumn, RowFieldLen, RowV2, encode_row,
  encode_row_into, encode_row_layout, encode_row_with_checksum_stream,
};
pub use time::{
  MyTime, NANO_PER_MICRO, decode_duration, decode_my_time, decode_v2_i64, decode_v2_u64,
  encode_duration, encode_my_time, encode_v2_i64, encode_v2_u64,
};
pub use varint::{decode_var_i64, decode_var_u64, encode_var_i64, encode_var_u64};
pub use vector::{VectorFloat32, VectorFloat32Ref};
