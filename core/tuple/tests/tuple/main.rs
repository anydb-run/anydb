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

use anydb_base::KeyspaceId;
use anydb_tuple::{Error, RowFieldLen, RowKeyAad, encode_row_layout, encode_row_layout_xmin};

type TestResult<T = ()> = Result<T, Error>;

/// Test column input routed exclusively through the single production layout encoder.
pub type TestCol<'a> = (i64, Option<&'a [u8]>);

/// Canonical test AAD for unit tests that validate row frames.
pub fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(KeyspaceId::default(), b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01")
}

/// Builds sorted field lengths and concatenated payload bytes for layout encoding.
fn prepare_layout(col_li: &[TestCol<'_>]) -> (Vec<RowFieldLen>, Vec<u8>) {
  let mut sorted_li = col_li.to_vec();
  sorted_li.sort_by_key(|(id, _)| *id);
  let mut payload = Vec::new();
  let mut field_li = Vec::with_capacity(sorted_li.len());
  for (id, value) in sorted_li {
    let len = value.map(|bytes| {
      payload.extend_from_slice(bytes);
      bytes.len()
    });
    field_li.push(RowFieldLen::new(id, len));
  }
  (field_li, payload)
}

/// Encodes a plain row through the public layout API for value-slice tests.
pub fn encode_plain(col_li: &[TestCol<'_>]) -> Result<Vec<u8>, Error> {
  let (field_li, mut payload) = prepare_layout(col_li);
  encode_row_layout(&field_li, &mut payload)?;
  Ok(payload)
}

/// Encodes a persistent authenticated row through the single production layout API.
pub fn encode_checked(col_li: &[TestCol<'_>], xmin: u32, aad: RowKeyAad<'_>) -> Result<Vec<u8>, Error> {
  let (field_li, mut payload) = prepare_layout(col_li);
  encode_row_layout_xmin(&field_li, &mut payload, xmin, aad)?;
  Ok(payload)
}
