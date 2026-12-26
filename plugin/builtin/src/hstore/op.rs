//! SQL operator-backed handlers: lookups, slices, containment and concat.

use core::cmp::Ordering;

use anydb_plugin_core::{
  arity_err,
  array::{SqlArray, SqlArrayBuilder, SqlArrayRef},
  datum_str, plugin_err,
  sqlstate::{SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH},
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use ihash::{HashSet, HashSetExt};

use crate::hstore::codec::{
  HstoreParser, Pair, array_text_at, ensure_text_array, format_pair_li, key_cmp, owned_value,
  sorted_pair_li,
};

pub(crate) fn fn_exist<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_err("exist", arg_li.len()));
  };
  let key_arg = datum_str(key_arg)?;
  let mut parser = HstoreParser::new(datum_str(raw)?);
  while let Some((key, _)) = parser.next_pair()? {
    if key.as_ref() == key_arg {
      return Ok(OwnedDatum::Bool(true));
    }
  }
  Ok(OwnedDatum::Bool(false))
}

pub(crate) fn fn_defined<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_err("defined", arg_li.len()));
  };
  let key_arg = datum_str(key_arg)?;
  let mut parser = HstoreParser::new(datum_str(raw)?);
  while let Some((key, value)) = parser.next_pair()? {
    if key.as_ref() == key_arg {
      return Ok(OwnedDatum::Bool(value.is_some()));
    }
  }
  Ok(OwnedDatum::Bool(false))
}

pub(crate) fn fn_delete<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_err("delete", arg_li.len()));
  };
  let key_arg = datum_str(key_arg)?;
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let kept: Vec<Pair<'_>> = pair_li
    .into_iter()
    .filter(|(key, _)| key.as_ref() != key_arg)
    .collect();
  Ok(OwnedDatum::Text(format_pair_li(&kept).into()))
}

pub(crate) fn fn_slice<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_err("slice", arg_li.len()));
  };
  let Datum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "slice expects a text[] key list",
    ));
  };
  let Some(array) = SqlArrayRef::from_ref(*array) else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "slice expects a text[] key list",
    ));
  };
  ensure_text_array(array)?;
  let mut key_set: HashSet<&str> = HashSet::with_capacity(array.len());
  for idx in 0..array.len() {
    if let Some(key) = array_text_at(array, idx)? {
      key_set.insert(key);
    }
  }
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let selected: Vec<Pair<'_>> = pair_li
    .into_iter()
    .filter(|(key, _)| key_set.contains(key.as_ref()))
    .collect();
  Ok(OwnedDatum::Text(format_pair_li(&selected).into()))
}

pub(crate) fn fn_slice_array<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_err("slice_array", arg_li.len()));
  };
  let Datum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "slice_array expects a text[] key list",
    ));
  };
  let Some(array) = SqlArrayRef::from_ref(*array) else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "slice_array expects a text[] key list",
    ));
  };
  ensure_text_array(array)?;
  let ndim = array.ndim();
  if ndim == 0 {
    return Ok(OwnedDatum::Array(SqlArray::empty(SqlType::Text)));
  }
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let mut dim_li = Vec::with_capacity(ndim);
  let mut lbound_li = Vec::with_capacity(ndim);
  for dim in 0..ndim {
    dim_li.push(array.dim_len(dim).unwrap_or(0));
    lbound_li.push(array.lbound(dim).unwrap_or(1));
  }
  let count = array.len();
  let mut value_li: Vec<Option<&str>> = Vec::with_capacity(count);
  for idx in 0..count {
    let value = match array_text_at(array, idx)? {
      Some(key) => pair_li
        .binary_search_by(|(pair_key, _)| key_cmp(pair_key, key))
        .ok()
        .and_then(|pos| pair_li[pos].1.as_deref()),
      None => None,
    };
    value_li.push(value);
  }
  let has_null = value_li.iter().any(Option::is_none);
  let blob_hint: usize = value_li.iter().flatten().map(|val| val.len()).sum();
  let mut builder =
    SqlArrayBuilder::with_dim_li(SqlType::Text, &dim_li, &lbound_li, has_null, blob_hint).map_err(
      |_| {
        plugin_err(
          SQLSTATE_DATA_EXCEPTION,
          "failed to build hstore slice array",
        )
      },
    )?;
  for value in value_li {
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

pub(crate) fn fn_fetchval<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_err("fetchval", arg_li.len()));
  };
  let key_arg = datum_str(key_arg)?;
  let mut parser = HstoreParser::new(datum_str(raw)?);
  while let Some((key, value)) = parser.next_pair()? {
    if key.as_ref() == key_arg {
      return Ok(owned_value(value));
    }
  }
  Ok(OwnedDatum::Null)
}

pub(crate) fn fn_exists_any<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_err("exists_any", arg_li.len()));
  };
  let Datum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "exists_any expects a text[] key list",
    ));
  };
  let Some(array) = SqlArrayRef::from_ref(*array) else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "exists_any expects a text[] key list",
    ));
  };
  ensure_text_array(array)?;
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let mut key_set: HashSet<&str> = HashSet::with_capacity(pair_li.len());
  for (key, _) in &pair_li {
    key_set.insert(key.as_ref());
  }
  for idx in 0..array.len() {
    if let Some(key) = array_text_at(array, idx)?
      && key_set.contains(key)
    {
      return Ok(OwnedDatum::Bool(true));
    }
  }
  Ok(OwnedDatum::Bool(false))
}

pub(crate) fn fn_exists_all<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_err("exists_all", arg_li.len()));
  };
  let Datum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "exists_all expects a text[] key list",
    ));
  };
  let Some(array) = SqlArrayRef::from_ref(*array) else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "exists_all expects a text[] key list",
    ));
  };
  ensure_text_array(array)?;
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let mut key_set: HashSet<&str> = HashSet::with_capacity(pair_li.len());
  for (key, _) in &pair_li {
    key_set.insert(key.as_ref());
  }
  for idx in 0..array.len() {
    if let Some(key) = array_text_at(array, idx)?
      && !key_set.contains(key)
    {
      return Ok(OwnedDatum::Bool(false));
    }
  }
  Ok(OwnedDatum::Bool(true))
}

pub(crate) fn fn_hs_contains<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("hs_contains", arg_li.len()));
  };
  let left = sorted_pair_li(datum_str(left)?)?;
  let right = sorted_pair_li(datum_str(right)?)?;
  Ok(OwnedDatum::Bool(is_subset(&right, &left)))
}

pub(crate) fn fn_hs_contained<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("hs_contained", arg_li.len()));
  };
  let left = sorted_pair_li(datum_str(left)?)?;
  let right = sorted_pair_li(datum_str(right)?)?;
  Ok(OwnedDatum::Bool(is_subset(&left, &right)))
}

fn is_subset(subset: &[Pair<'_>], superset: &[Pair<'_>]) -> bool {
  let mut sub_idx = 0;
  let mut super_idx = 0;
  while sub_idx < subset.len() {
    if super_idx >= superset.len() {
      return false;
    }
    match key_cmp(&subset[sub_idx].0, &superset[super_idx].0) {
      Ordering::Less => return false,
      Ordering::Greater => super_idx += 1,
      Ordering::Equal => {
        if subset[sub_idx].1 != superset[super_idx].1 {
          return false;
        }
        sub_idx += 1;
        super_idx += 1;
      }
    }
  }
  true
}

pub(crate) fn fn_hs_concat<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("hs_concat", arg_li.len()));
  };
  let left = sorted_pair_li(datum_str(left)?)?;
  let right = sorted_pair_li(datum_str(right)?)?;
  let mut out = Vec::with_capacity(left.len() + right.len());
  let mut left_idx = 0;
  let mut right_idx = 0;
  while left_idx < left.len() && right_idx < right.len() {
    match key_cmp(&left[left_idx].0, &right[right_idx].0) {
      Ordering::Less => {
        out.push(left[left_idx].clone());
        left_idx += 1;
      }
      Ordering::Greater => {
        out.push(right[right_idx].clone());
        right_idx += 1;
      }
      Ordering::Equal => {
        out.push(right[right_idx].clone());
        left_idx += 1;
        right_idx += 1;
      }
    }
  }
  out.extend_from_slice(&left[left_idx..]);
  out.extend_from_slice(&right[right_idx..]);
  Ok(OwnedDatum::Text(format_pair_li(&out).into()))
}
