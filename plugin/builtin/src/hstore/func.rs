//! Constructor, conversion and set-returning SQL functions exposed by `hstore`.

use core::slice::from_ref;
use std::borrow::Cow;

use anydb_plugin_core::{
  SQLSTATE_ARRAY_SUBSCRIPT_ERROR, SQLSTATE_DATA_EXCEPTION, SQLSTATE_NULL_VALUE_NOT_ALLOWED,
  SqlArray, SqlArrayBuilder, SqlArrayRef, args, plugin_err, text, text_array,
};
use anydb_spi_plugin::{PluginErr, PluginResult, PluginSetBuf};
use anydb_spi_type::{Datum, OwnedArray, OwnedDatum, SqlType};

use crate::hstore::codec::{
  HstoreView, elem_str, format_pair_li, owned_value, sort_unique, sorted_pair_li,
};

/// Parses canonical input text (`hstore_in`); the output form is the storage form.
pub(crate) fn fn_hstore_in(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  let pair_li = sorted_pair_li(text(raw)?)?;
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

/// Emits the stored canonical text (`hstore_out`).
pub(crate) fn fn_hstore_out(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Text(text(raw)?.to_owned().into()))
}

/// Builds the single-pair `hstore(text, text)` / `tconvert(text, text)`; a null
/// key yields SQL `NULL` and a null value maps the key to `NULL`.
pub(crate) fn fn_hstore_kv(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [key, value] = args::<2>(arg_li)?;
  if key.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let key = text(key)?;
  let value = if value.is_null() {
    None
  } else {
    Some(Cow::Borrowed(text(value)?))
  };
  let pair = (Cow::Borrowed(key), value);
  Ok(OwnedDatum::Text(format_pair_li(from_ref(&pair)).into()))
}

/// Builds `hstore(text[], text[])`; a null value array maps every key to `NULL`
/// (upstream `hstore_from_arrays`).
pub(crate) fn fn_hstore_pair_arrays(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [keys, values] = args::<2>(arg_li)?;
  if keys.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let keys = text_array(keys)?;
  ensure_1d(keys)?;
  let values = match values {
    Datum::Null => None,
    other => {
      let values = text_array(other)?;
      ensure_1d(values)?;
      if (keys.ndim() > 0 || values.ndim() > 0)
        && (keys.ndim() != values.ndim()
          || keys.dim_li() != values.dim_li()
          || keys.lbound_li() != values.lbound_li())
      {
        return Err(array_subscript_err("arrays must have same bounds"));
      }
      Some(values)
    }
  };
  let mut pair_li = Vec::with_capacity(keys.len());
  for idx in 0..keys.len() {
    if keys.is_null(idx) {
      return Err(null_key_err());
    }
    let value = match values {
      None => None,
      Some(arr) if arr.is_null(idx) => None,
      Some(arr) => Some(Cow::Borrowed(elem_str(arr, idx)?)),
    };
    pair_li.push((Cow::Borrowed(elem_str(keys, idx)?), value));
  }
  sort_unique(&mut pair_li);
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

/// Builds `hstore(text[])` from an even flat list or a two-column matrix
/// (upstream `hstore_from_array`).
pub(crate) fn fn_hstore_arr(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [array] = args::<1>(arg_li)?;
  let array = text_array(array)?;
  match array.ndim() {
    0 => return Ok(OwnedDatum::Text(String::new().into())),
    1 if !array.len().is_multiple_of(2) => {
      return Err(array_subscript_err(
        "array must have even number of elements",
      ));
    }
    2 if array.dim_len(1) != Some(2) => {
      return Err(array_subscript_err("array must have two columns"));
    }
    1 | 2 => {}
    _ => return Err(array_subscript_err("wrong number of array subscripts")),
  }
  let count = array.len() / 2;
  let mut pair_li = Vec::with_capacity(count);
  for idx in 0..count {
    if array.is_null(idx * 2) {
      return Err(null_key_err());
    }
    let value = if array.is_null(idx * 2 + 1) {
      None
    } else {
      Some(Cow::Borrowed(elem_str(array, idx * 2 + 1)?))
    };
    pair_li.push((Cow::Borrowed(elem_str(array, idx * 2)?), value));
  }
  sort_unique(&mut pair_li);
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

/// Collects the sorted key list (`akeys`).
pub(crate) fn fn_akeys(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  let raw = text(raw)?;
  let mut view = HstoreView::new(raw);
  let mut count = 0;
  let mut blob_hint = 0;
  while let Some((key, _)) = view.next_pair()? {
    count += 1;
    blob_hint += key.len();
  }
  if count == 0 {
    return Ok(OwnedDatum::Array(SqlArray::try_empty(SqlType::Text)?));
  }
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Text, count, false, blob_hint)?;
  let mut view = HstoreView::new(raw);
  while let Some((key, _)) = view.next_pair()? {
    builder.push_varlen_bytes(key.as_bytes())?;
  }
  Ok(OwnedDatum::Array(builder.finish()?))
}

/// Collects the value list preserving `NULL` entries (`avals`).
pub(crate) fn fn_avals(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  let raw = text(raw)?;
  let mut view = HstoreView::new(raw);
  let mut count = 0;
  let mut has_null = false;
  let mut blob_hint = 0;
  while let Some((_, value)) = view.next_pair()? {
    count += 1;
    has_null |= value.is_none();
    blob_hint += value.as_ref().map_or(0, |val| val.len());
  }
  if count == 0 {
    return Ok(OwnedDatum::Array(SqlArray::try_empty(SqlType::Text)?));
  }
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Text, count, has_null, blob_hint)?;
  let mut view = HstoreView::new(raw);
  while let Some((_, value)) = view.next_pair()? {
    push_cell(&mut builder, value.as_deref())?;
  }
  Ok(OwnedDatum::Array(builder.finish()?))
}

/// Flattens pairs into `text[]` alternating key and value (`hstore_to_array`).
pub(crate) fn fn_hstore_to_array(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Array(pair_array(text(raw)?, 1)?))
}

/// Flattens pairs into an `N x 2` text matrix (`hstore_to_matrix`).
pub(crate) fn fn_hstore_to_matrix(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Array(pair_array(text(raw)?, 2)?))
}

/// Streams sorted keys (`skeys`).
pub(crate) fn fn_skeys(arg_li: &[Datum<'_>], out: &mut PluginSetBuf) -> PluginResult<()> {
  let [raw] = args::<1>(arg_li)?;
  let raw = text(raw)?;
  let mut view = HstoreView::new(raw);
  let mut count = 0;
  while view.next_pair()?.is_some() {
    count += 1;
  }
  out.reserve_rows(count, 1);
  let mut view = HstoreView::new(raw);
  while let Some((key, _)) = view.next_pair()? {
    out.push_row_1(OwnedDatum::Text(key.into_owned().into()))?;
  }
  Ok(())
}

/// Streams values preserving SQL `NULL` rows (`svals`).
pub(crate) fn fn_svals(arg_li: &[Datum<'_>], out: &mut PluginSetBuf) -> PluginResult<()> {
  let [raw] = args::<1>(arg_li)?;
  let raw = text(raw)?;
  let mut view = HstoreView::new(raw);
  let mut count = 0;
  while view.next_pair()?.is_some() {
    count += 1;
  }
  out.reserve_rows(count, 1);
  let mut view = HstoreView::new(raw);
  while let Some((_, value)) = view.next_pair()? {
    out.push_row_1(owned_value(value))?;
  }
  Ok(())
}

/// Streams `(key, value)` rows (`each`).
pub(crate) fn fn_each(arg_li: &[Datum<'_>], out: &mut PluginSetBuf) -> PluginResult<()> {
  let [raw] = args::<1>(arg_li)?;
  let raw = text(raw)?;
  let mut view = HstoreView::new(raw);
  let mut count = 0;
  while view.next_pair()?.is_some() {
    count += 1;
  }
  out.reserve_rows(count, 2);
  let mut view = HstoreView::new(raw);
  while let Some((key, value)) = view.next_pair()? {
    out.push_row_2(
      OwnedDatum::Text(key.into_owned().into()),
      owned_value(value),
    )?;
  }
  Ok(())
}

/// Packs pairs into a 1-D alternating array or a 2-D `N x 2` matrix.
fn pair_array(raw: &str, ndim: usize) -> PluginResult<OwnedArray> {
  let mut view = HstoreView::new(raw);
  let mut count = 0;
  let mut has_null = false;
  let mut blob_hint = 0;
  while let Some((key, value)) = view.next_pair()? {
    count += 1;
    has_null |= value.is_none();
    blob_hint += key.len() + value.as_ref().map_or(0, |val| val.len());
  }
  if count == 0 {
    return SqlArray::try_empty(SqlType::Text);
  }
  let mut builder = if ndim == 1 {
    SqlArrayBuilder::with_capacity(SqlType::Text, count * 2, has_null, blob_hint)?
  } else {
    let dim0 = i32::try_from(count)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "array dimension exceeds i32::MAX"))?;
    SqlArrayBuilder::with_dim_li(SqlType::Text, &[dim0, 2], &[1, 1], has_null, blob_hint)?
  };
  let mut view = HstoreView::new(raw);
  while let Some((key, value)) = view.next_pair()? {
    builder.push_varlen_bytes(key.as_bytes())?;
    push_cell(&mut builder, value.as_deref())?;
  }
  builder.finish()
}

/// Pushes one `Option<text>` cell into an array builder.
fn push_cell(builder: &mut SqlArrayBuilder, value: Option<&str>) -> PluginResult<()> {
  match value {
    Some(val) => builder.push_varlen_bytes(val.as_bytes()),
    None => builder.push_null(),
  }
}

/// Rejects multi-dimensional key/value arrays.
fn ensure_1d(array: SqlArrayRef<'_>) -> PluginResult<()> {
  if array.ndim() > 1 {
    return Err(array_subscript_err("wrong number of array subscripts"));
  }
  Ok(())
}

#[inline]
fn array_subscript_err(msg: &'static str) -> PluginErr {
  plugin_err(SQLSTATE_ARRAY_SUBSCRIPT_ERROR, msg)
}

fn null_key_err() -> PluginErr {
  plugin_err(
    SQLSTATE_NULL_VALUE_NOT_ALLOWED,
    "null value not allowed for hstore key",
  )
}
