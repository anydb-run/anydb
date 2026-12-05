//! TiKV wire codecs: row format v2, comparable datum, `VectorFloat32` and
//! relative logical keys.
//!
//! Keys produced here are relative to one API v2 keyspace: `kv/tikv` is the
//! only layer that injects or strips the `x{keyspace}` prefix.

mod datum_codec;
mod error;
mod key_codec;
mod row_v2;
mod vector;

pub use datum_codec::{
  BYTES_TAG, COMPACT_BYTES_TAG, DECIMAL_TAG, DURATION_TAG, DatumSplit, FLOAT_TAG, INT_TAG,
  JSON_TAG, KeyDatum, MAX_TAG, NIL_TAG, UINT_TAG, VAR_INT_TAG, VAR_UINT_TAG, VECTOR_FLOAT32_TAG,
  decode, decode_comparable_f64, decode_var_i64, decode_var_u64, encode_comparable_f64, encode_key,
  encode_key_li, encode_value, encode_value_f64, encode_value_li, encode_var_i64, encode_var_u64,
  split_datum,
};
pub use error::{Error, Result};
pub use key_codec::{
  ID_LEN, INDEX_COMMON_HANDLE_FLAG, INDEX_PREFIX_SEP, INDEX_VERSION, INDEX_VERSION_FLAG,
  INT_HANDLE_LEN, KeyBuf, NON_UNIQUE_INDEX_VALUE, PREFIX_LEN, RECORD_PREFIX_SEP, SIGN_MARK,
  TABLE_PREFIX, TupleBuf, decode_i64, decode_memcmp, encode_common_handle_index_value,
  encode_common_handle_row_key, encode_i64, encode_index_key, encode_index_seek_key,
  encode_int_handle_row_key, encode_memcmp, encode_scope_datum, encoded_memcmp_len,
  scope_index_range, scope_range,
};
pub use row_v2::{
  ChecksumSink, FLAG_BIG, FLAG_CHECKSUM, ROW_VERSION, RowCell, RowChecksum, RowChecksumSpec,
  RowColumn, RowV2, encode_row, encode_row_into, encode_row_with_checksum,
  encode_row_with_checksum_stream, encode_row_with_checksum_stream_into,
};
pub use vector::{VectorFloat32, VectorFloat32Ref};
