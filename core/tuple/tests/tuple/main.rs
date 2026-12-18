//! TiKV wire compatibility and PostgreSQL ordering.

mod datum_codec;
mod datum_len;
mod decimal;
mod decimal_binary;
mod error;
mod global_index;
mod key_codec;
mod layout;
mod r8k9_row_structure;
mod row_v2;
mod time;
mod varint;
mod vector;

use anydb_tuple::Error;

type TestResult<T = ()> = Result<T, Error>;
