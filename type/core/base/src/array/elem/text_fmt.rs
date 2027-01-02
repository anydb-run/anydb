//! Fixed-width element text formatting and vector comparison helpers.

use core::cmp::Ordering;

use anydb_spi_type::SqlType;

use super::cmp_float_pg;
use crate::array::text::{write_f32_text, write_float_text};

/// Writes a fixed-width element directly from its encoded bytes.
///
/// Returns `false` for a type that needs the generic owned formatter.
pub(in crate::array) fn write_fixed_elem_text(ty: SqlType, raw: &[u8], out: &mut Vec<u8>) -> bool {
  macro_rules! push_int {
    ($value:expr) => {{
      let mut buffer = itoa::Buffer::new();
      out.extend_from_slice(buffer.format($value).as_bytes());
    }};
  }
  macro_rules! read_le {
    ($size:literal, $conv:path) => {
      raw
        .get(..$size)
        .and_then(|slice| slice.try_into().ok())
        .map($conv)
    };
  }
  match ty {
    SqlType::Bool => match raw {
      [0] => out.push(b'f'),
      [1] => out.push(b't'),
      _ => return false,
    },
    SqlType::Int1 => match read_le!(1, i8::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint1 => match read_le!(1, u8::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int2 | SqlType::Year => match read_le!(2, i16::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint2 => match read_le!(2, u16::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int4 => match read_le!(4, i32::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint4
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Regnamespace
    | SqlType::Regrole => match read_le!(4, u32::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int8 => match read_le!(8, i64::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint8 | SqlType::PgLsn | SqlType::Set64 => match read_le!(8, u64::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int128 => match read_le!(16, i128::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint128 => match read_le!(16, u128::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Float4 | SqlType::BinaryFloat => match read_le!(4, f32::from_le_bytes) {
      Some(value) => write_f32_text(value, out),
      None => return false,
    },
    SqlType::Float8 | SqlType::BinaryDouble => match read_le!(8, f64::from_le_bytes) {
      Some(value) => write_float_text(value, out),
      None => return false,
    },
    _ => return false,
  }
  true
}

/// pgvector element-wise ordering followed by the vector length.
///
/// Malformed buffers whose byte length is not a multiple of 4 sort strictly
/// before valid vectors so element comparison keeps a strict total order.
pub(super) fn cmp_vector(left: &[u8], right: &[u8]) -> Ordering {
  match (left.len().is_multiple_of(4), right.len().is_multiple_of(4)) {
    (true, true) => {
      let l_li = left.as_chunks::<4>().0;
      let r_li = right.as_chunks::<4>().0;
      let common = l_li.len().min(r_li.len());
      for idx in 0..common {
        let ordering = cmp_float_pg(
          f64::from(f32::from_le_bytes(l_li[idx])),
          f64::from(f32::from_le_bytes(r_li[idx])),
        );
        if ordering != Ordering::Equal {
          return ordering;
        }
      }
      l_li.len().cmp(&r_li.len())
    }
    (false, true) => Ordering::Less,
    (true, false) => Ordering::Greater,
    (false, false) => left.cmp(right),
  }
}
