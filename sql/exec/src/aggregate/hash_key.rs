//! Group-key encoding and salted spill partitions.

use anydb_base::{Datum, OwnedDatum, splitmix64};
use smallvec::SmallVec;

use super::AGG_PART_CNT;
use crate::{
  eq_key::{append_eq_key_col_li, encode_eq_key_col_li},
  error::{Error, Result},
  operator::encode_row_key_into_small,
};

/// Domain byte separating fallback equality-encoded keys from single-column fast tags (`0..=2`).
const GROUP_KEY_FALLBACK_TAG: u8 = 3;

/// Writes the fallback length-prefixed equality key isolated under [`GROUP_KEY_FALLBACK_TAG`].
fn finish_fallback_group_key(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
) -> Result<()> {
  out.clear();
  out.push(GROUP_KEY_FALLBACK_TAG);
  append_eq_key_col_li(col_li, key_col_li, out)
}

/// Encodes the group-table key straight from borrowed column lanes.
///
/// A single integer or text key is written directly into the shared key buffer,
/// so the common hash-aggregate shape allocates nothing per row; every other
/// shape keeps the length-prefixed canonical encoding.
pub(super) fn encode_group_key_into_small(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
  _raw: &mut SmallVec<[u8; 64]>,
) -> Result<()> {
  if let [col] = key_col_li {
    let value = col_li.get(*col).copied().ok_or(Error::RowWidth)?;
    out.clear();
    if encode_single_key(value, out) {
      return Ok(());
    }
  }
  finish_fallback_group_key(col_li, key_col_li, out)
}

/// Encodes an owned group-key slice into the exact domain of [`encode_group_key_into_small`].
pub(super) fn encode_group_values_into_small(
  value_li: &[OwnedDatum],
  dense: &mut SmallVec<[usize; 8]>,
  out: &mut SmallVec<[u8; 32]>,
) -> Result<()> {
  if let [one] = value_li {
    out.clear();
    if encode_single_key(one.as_datum(), out) {
      return Ok(());
    }
  }
  dense.clear();
  dense.extend(0..value_li.len());
  let col_li: SmallVec<[Datum<'_>; 8]> = value_li.iter().map(OwnedDatum::as_datum).collect();
  finish_fallback_group_key(&col_li, dense, out)
}

/// Encodes the spill-partition key, which must match the row-key form.
pub(super) fn encode_col_key_into_small(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
  _raw: &mut SmallVec<[u8; 64]>,
) -> Result<()> {
  encode_eq_key_col_li(col_li, key_col_li, out)
}

/// Writes one single-column group key, returning `false` for unsupported types.
pub(super) fn encode_single_key(value: Datum<'_>, out: &mut SmallVec<[u8; 32]>) -> bool {
  match value {
    Datum::Null => out.push(0),
    Datum::Int1(item) => integer_key(i64::from(item), out),
    Datum::Int2(item) => integer_key(i64::from(item), out),
    Datum::Int4(item) => integer_key(i64::from(item), out),
    Datum::Int8(item) => integer_key(item, out),
    Datum::Uint1(item) => integer_key(i64::from(item), out),
    Datum::Uint2(item) => integer_key(i64::from(item), out),
    Datum::Uint4(item) => integer_key(i64::from(item), out),
    Datum::Uint8(item) => match i64::try_from(item) {
      Ok(item) => integer_key(item, out),
      Err(_) => return false,
    },
    Datum::Text(text) => {
      out.push(2);
      out.extend_from_slice(text.as_bytes());
    }
    _ => return false,
  }
  true
}

/// Writes a tagged little-endian integer key.
pub(super) fn integer_key(value: i64, out: &mut SmallVec<[u8; 32]>) {
  out.push(1);
  out.extend_from_slice(&value.to_le_bytes());
}

/// Copies the grouped key values out of their lanes.
pub(super) fn group_value_of_col_li(
  col_li: &[Datum<'_>],
  set: &[usize],
) -> Result<Vec<OwnedDatum>> {
  let mut out = Vec::with_capacity(set.len());
  for col in set {
    out.push(
      col_li
        .get(*col)
        .copied()
        .map(Datum::into_owned)
        .ok_or(Error::Invalid("group column index is out of range"))?,
    );
  }
  Ok(out)
}

/// Salted hash partition used by recursive sub-partition spill.
///
/// Re-mixes the base hash with `salt` via `splitmix64` so keys colliding in
/// the low partition bits actually spread across sub-partitions at each depth.
pub(super) fn group_part_salted(
  value: &[OwnedDatum],
  dense: &[usize],
  salt: u64,
  out: &mut SmallVec<[u8; 32]>,
) -> Result<u16> {
  out.clear();
  encode_row_key_into_small(value, dense, out)?;
  let h = ihash::hash64(out.as_slice());
  let mixed = if salt == 0 {
    h
  } else {
    splitmix64(h.wrapping_add(salt))
  };
  Ok((mixed % u64::from(AGG_PART_CNT)) as u16)
}

/// Salted partition of one full input row under its grouping set.
pub(super) fn group_part_set_salted(
  row: &[OwnedDatum],
  set: &[usize],
  salt: u64,
  out: &mut SmallVec<[u8; 32]>,
) -> Result<u16> {
  out.clear();
  encode_row_key_into_small(row, set, out)?;
  let h = ihash::hash64(out.as_slice());
  let mixed = if salt == 0 {
    h
  } else {
    splitmix64(h.wrapping_add(salt))
  };
  Ok((mixed % u64::from(AGG_PART_CNT)) as u16)
}
