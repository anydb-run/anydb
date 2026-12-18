//! TiKV wire compatibility and PostgreSQL ordering.

mod datum_codec;
mod datum_len;
mod decimal;
mod decimal_binary;
mod error;
mod key_codec;
mod layout;
mod r8k5a_scope_codec;
mod r8k9_row_structure;
mod r8p2_vector_key;
mod row_v2;
mod time;
mod varint;
mod vector;

use anydb_tuple::Error;

type TestResult<T = ()> = Result<T, Error>;
