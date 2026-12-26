//! Scalar and set-returning SQL functions exposed by `hstore`.

use std::borrow::Cow;

use anydb_plugin_core::{
  arity_err,
  array::{SqlArray, SqlArrayBuilder, SqlArrayRef},
  datum_str, plugin_err,
  sqlstate::{SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH},
};
use anydb_spi_plugin::{PluginHost, PluginResult, PluginSetBuf};
use anydb_spi_type::{Datum, OwnedArray, OwnedDatum, SqlType};

use crate::hstore::{
  SQLSTATE_ARRAY_SUBSCRIPT_ERROR, SQLSTATE_NULL_VALUE_NOT_ALLOWED,
  codec::{
    Pair, array_text_at, ensure_text_array, format_pair_li, owned_value, sort_unique,
    sorted_pair_li,
  },
};

pub(crate) fn fn_hstore_in<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_in", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

pub(crate) fn fn_hstore_out<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_out", arg_li.len()));
  };
  Ok(OwnedDatum::Text(datum_str(raw)?.to_owned().into()))
}

pub(crate) fn fn_hstore_kv<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [key, value] = arg_li else {
    return Err(arity_err("hstore", arg_li.len()));
  };
  if key.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let value = if value.is_null() {
    None
  } else {
    Some(Cow::Borrowed(datum_str(value)?))
  };
  let pair = (Cow::Borrowed(datum_str(key)?), value);
  Ok(OwnedDatum::Text(format_pair_li(&[pair]).into()))
}

pub(crate) fn fn_hstore_arr<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [array] = arg_li else {
    return Err(arity_err("hstore", arg_li.len()));
  };
  let Datum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "hstore(text[]) expects a text array",
    ));
  };
  let Some(array) = SqlArrayRef::from_ref(*array) else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "hstore(text[]) expects a text array",
    ));
  };
  ensure_text_array(array)?;
  let count = array.len();
  match array.ndim() {
    0 => return Ok(OwnedDatum::Text(String::new().into())),
    1 if !count.is_multiple_of(2) => {
      return Err(plugin_err(
        SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
        "array must have even number of elements",
      ));
    }
    2 if array.dim_len(1) != Some(2) => {
      return Err(plugin_err(
        SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
        "array must have two columns",
      ));
    }
    1 | 2 => {}
    _ => {
      return Err(plugin_err(
        SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
        "wrong number of array subscripts",
      ));
    }
  }
  let mut pair_li = Vec::with_capacity(count / 2);
  let mut idx = 0;
  while idx < count {
    let Some(key) = array_text_at(array, idx)? else {
      return Err(plugin_err(
        SQLSTATE_NULL_VALUE_NOT_ALLOWED,
        "null value not allowed for hstore key",
      ));
    };
    pair_li.push((
      Cow::Borrowed(key),
      array_text_at(array, idx + 1)?.map(Cow::Borrowed),
    ));
    idx += 2;
  }
  sort_unique(&mut pair_li);
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

pub(crate) fn fn_akeys<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("akeys", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let key_li: Vec<&str> = pair_li.iter().map(|(key, _)| key.as_ref()).collect();
  SqlArray::from_text_slice(&key_li)
    .map(OwnedDatum::Array)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array length"))
}

pub(crate) fn fn_avals<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("avals", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let has_null = pair_li.iter().any(|(_, value)| value.is_none());
  let blob_hint: usize = pair_li
    .iter()
    .filter_map(|(_, value)| value.as_ref())
    .map(|value| value.len())
    .sum();
  let mut builder =
    SqlArrayBuilder::with_capacity(SqlType::Text, pair_li.len(), has_null, blob_hint)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array length"))?;
  for (_, value) in &pair_li {
    match value {
      Some(val) => builder
        .push_varlen_bytes(val.as_bytes())
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
      None => builder
        .push_null()
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
    }
  }
  let array = builder
    .finish()
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array"))?;
  Ok(OwnedDatum::Array(array))
}

pub(crate) fn fn_skeys<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
  out: &mut PluginSetBuf,
) -> PluginResult<()> {
  let [raw] = arg_li else {
    return Err(arity_err("skeys", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  out.clear();
  out.reserve_rows(pair_li.len(), 1);
  for (key, _) in pair_li {
    out.push_row_1(OwnedDatum::Text(key.into_owned().into()))?;
  }
  Ok(())
}

pub(crate) fn fn_svals<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
  out: &mut PluginSetBuf,
) -> PluginResult<()> {
  let [raw] = arg_li else {
    return Err(arity_err("svals", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  out.clear();
  out.reserve_rows(pair_li.len(), 1);
  for (_, value) in pair_li {
    out.push_row_1(owned_value(value))?;
  }
  Ok(())
}

pub(crate) fn fn_each<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
  out: &mut PluginSetBuf,
) -> PluginResult<()> {
  let [raw] = arg_li else {
    return Err(arity_err("each", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  out.clear();
  out.reserve_rows(pair_li.len(), 2);
  for (key, value) in pair_li {
    out.push_row_2(
      OwnedDatum::Text(key.into_owned().into()),
      owned_value(value),
    )?;
  }
  Ok(())
}

pub(crate) fn fn_hstore_to_array<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_to_array", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  Ok(OwnedDatum::Array(hstore_to_array_internal(&pair_li, 1)?))
}

pub(crate) fn fn_hstore_to_matrix<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_to_matrix", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  Ok(OwnedDatum::Array(hstore_to_array_internal(&pair_li, 2)?))
}

fn hstore_to_array_internal(pair_li: &[Pair<'_>], ndim: usize) -> PluginResult<OwnedArray> {
  let count = pair_li.len();
  if count == 0 {
    return Ok(SqlArray::empty(SqlType::Text));
  }
  let has_null = pair_li.iter().any(|(_, value)| value.is_none());
  let blob_hint: usize = pair_li
    .iter()
    .map(|(key, value)| key.len() + value.as_ref().map_or(0, |val| val.len()))
    .sum();
  let mut builder = if ndim == 1 {
    SqlArrayBuilder::with_capacity(SqlType::Text, count * 2, has_null, blob_hint)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to build hstore array"))?
  } else {
    let dim_li = [i32::try_from(count).unwrap_or(i32::MAX), 2];
    SqlArrayBuilder::with_dim_li(SqlType::Text, &dim_li, &[1, 1], has_null, blob_hint)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to build hstore array"))?
  };
  for (key, value) in pair_li {
    builder
      .push_varlen_bytes(key.as_bytes())
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?;
    match value {
      Some(val) => builder
        .push_varlen_bytes(val.as_bytes())
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
      None => builder
        .push_null()
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
    }
  }
  builder
    .finish()
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to build hstore array"))
}
