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
mod r15k4_tikv_wire;
mod row_v2;
mod time;
mod varint;
mod vector;

use anydb_tuple::{Error, RowColumn, RowFieldLen, encode_row_layout};

type TestResult<T = ()> = Result<T, Error>;

/// Encodes a plain row through the public layout API for value-slice tests.
pub fn encode_plain(col_li: &[RowColumn<'_>]) -> Result<Vec<u8>, Error> {
  let mut sorted_li = col_li.to_vec();
  sorted_li.sort_by_key(|column| column.id);
  let mut payload = Vec::new();
  let mut field_li = Vec::with_capacity(sorted_li.len());
  for column in sorted_li {
    let len = column.value.map(|value| {
      payload.extend_from_slice(value);
      value.len()
    });
    field_li.push(RowFieldLen::new(column.id, len));
  }
  encode_row_layout(&field_li, &mut payload)?;
  Ok(payload)
}
