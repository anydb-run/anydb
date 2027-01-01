//! Operator-backed handlers: lookups, deletion, slices, containment, concat
//! and the btree ordering family.

use core::cmp::Ordering;
use std::borrow::Cow;

use anydb_plugin_core::{SqlArray, SqlArrayBuilder, args, cmp_ord, text, text_array};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use crate::hstore::codec::{
  HstoreView, Pair, elem_str, format_pair_li, hstore_cmp, key_cmp, owned_value, parse_pair_li,
  sorted_key_li,
};

/// Key lookup (`fetchval`) over canonical ordered text.
pub(crate) fn fn_fetchval(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key] = args::<2>(arg_li)?;
  let key = text(key)?;
  let mut view = HstoreView::new(text(raw)?);
  Ok(owned_value(view.get(key)?.flatten()))
}

/// Key membership (`exist` / `isexists`).
pub(crate) fn fn_exist(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key] = args::<2>(arg_li)?;
  let key = text(key)?;
  let mut view = HstoreView::new(text(raw)?);
  Ok(OwnedDatum::Bool(view.get(key)?.is_some()))
}

/// Non-null value lookup (`defined` / `isdefined`).
pub(crate) fn fn_defined(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key] = args::<2>(arg_li)?;
  let key = text(key)?;
  let mut view = HstoreView::new(text(raw)?);
  Ok(OwnedDatum::Bool(view.get(key)?.flatten().is_some()))
}

/// Removes the pair with the given key (`delete(hstore, text)`).
pub(crate) fn fn_delete(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key] = args::<2>(arg_li)?;
  let key = text(key)?;
  let mut pair_li = parse_pair_li(text(raw)?)?;
  if let Ok(idx) = pair_li.binary_search_by(|(found, _)| key_cmp(found, key)) {
    pair_li.remove(idx);
  }
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

/// Removes pairs whose key occurs in the key list (`delete(hstore, text[])`).
pub(crate) fn fn_delete_array(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key_list] = args::<2>(arg_li)?;
  let key_li = sorted_key_li(text_array(key_list)?)?;
  let mut pair_li = parse_pair_li(text(raw)?)?;
  let mut key_idx = 0;
  pair_li.retain(|(key, _)| {
    while key_idx < key_li.len() && key_cmp(key_li[key_idx], key) == Ordering::Less {
      key_idx += 1;
    }
    key_idx >= key_li.len() || key_li[key_idx] != key.as_ref()
  });
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

/// Removes pairs whose `(key, value)` occurs in the right operand
/// (`delete(hstore, hstore)`).
pub(crate) fn fn_delete_hstore(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, removed] = args::<2>(arg_li)?;
  let mut pair_li = parse_pair_li(text(raw)?)?;
  let removed = parse_pair_li(text(removed)?)?;
  let mut rm_idx = 0;
  pair_li.retain(|(key, value)| {
    while rm_idx < removed.len() && key_cmp(&removed[rm_idx].0, key) == Ordering::Less {
      rm_idx += 1;
    }
    rm_idx >= removed.len() || removed[rm_idx].0 != *key || removed[rm_idx].1 != *value
  });
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

/// Keeps only listed keys (`slice(hstore, text[])`).
pub(crate) fn fn_slice(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key_list] = args::<2>(arg_li)?;
  let key_li = sorted_key_li(text_array(key_list)?)?;
  let pair_li = parse_pair_li(text(raw)?)?;
  let mut key_idx = 0;
  let selected: Vec<Pair<'_>> = pair_li
    .into_iter()
    .filter(|(key, _)| {
      while key_idx < key_li.len() && key_cmp(key_li[key_idx], key) == Ordering::Less {
        key_idx += 1;
      }
      let hit = key_idx < key_li.len() && key_li[key_idx] == key.as_ref();
      if hit {
        key_idx += 1;
      }
      hit
    })
    .collect();
  Ok(OwnedDatum::Text(format_pair_li(&selected).into()))
}

/// Looks up listed keys preserving array shape and bounds
/// (`slice_array(hstore, text[])`); missing keys and `NULL` values yield `NULL`.
pub(crate) fn fn_slice_array(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key_list] = args::<2>(arg_li)?;
  let raw = text(raw)?;
  let array = text_array(key_list)?;
  if array.is_empty() {
    return Ok(OwnedDatum::Array(SqlArray::try_empty(SqlType::Text)?));
  }
  let dim_li = array.dim_li();
  let lbound_li = array.lbound_li();
  let mut value_li: Vec<Option<Cow<'_, str>>> = Vec::with_capacity(array.len());
  let mut blob_hint = 0;
  let mut has_null = false;
  for idx in 0..array.len() {
    let value = if array.is_null(idx) {
      None
    } else {
      let key = elem_str(array, idx)?;
      let mut view = HstoreView::new(raw);
      view.get(key)?.flatten()
    };
    has_null |= value.is_none();
    blob_hint += value.as_ref().map_or(0, |val| val.len());
    value_li.push(value);
  }
  let mut builder =
    SqlArrayBuilder::with_dim_li(SqlType::Text, &dim_li, &lbound_li, has_null, blob_hint)?;
  for value in &value_li {
    match value.as_deref() {
      Some(val) => builder.push_varlen_bytes(val.as_bytes())?,
      None => builder.push_null()?,
    }
  }
  Ok(OwnedDatum::Array(builder.finish()?))
}

/// Whether any listed key exists (`exists_any`).
pub(crate) fn fn_exists_any(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key_list] = args::<2>(arg_li)?;
  let key_li = sorted_key_li(text_array(key_list)?)?;
  let mut view = HstoreView::new(text(raw)?);
  let mut key_idx = 0;
  while key_idx < key_li.len() {
    let Some((found, _)) = view.next_pair()? else {
      return Ok(OwnedDatum::Bool(false));
    };
    while key_idx < key_li.len() && key_cmp(key_li[key_idx], &found) == Ordering::Less {
      key_idx += 1;
    }
    if key_idx >= key_li.len() {
      return Ok(OwnedDatum::Bool(false));
    }
    if key_li[key_idx] == found.as_ref() {
      return Ok(OwnedDatum::Bool(true));
    }
  }
  Ok(OwnedDatum::Bool(false))
}

/// Whether every listed key exists (`exists_all`).
pub(crate) fn fn_exists_all(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, key_list] = args::<2>(arg_li)?;
  let key_li = sorted_key_li(text_array(key_list)?)?;
  let mut view = HstoreView::new(text(raw)?);
  let mut key_idx = 0;
  while key_idx < key_li.len() {
    let Some((found, _)) = view.next_pair()? else {
      return Ok(OwnedDatum::Bool(false));
    };
    match key_cmp(key_li[key_idx], &found) {
      Ordering::Less => return Ok(OwnedDatum::Bool(false)),
      Ordering::Equal => key_idx += 1,
      Ordering::Greater => {}
    }
  }
  Ok(OwnedDatum::Bool(true))
}

/// Template containment `hstore @> hstore`; every template `(key, value)` pair
/// must occur in the left operand.
pub(crate) fn fn_hs_contains(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, template] = args::<2>(arg_li)?;
  Ok(OwnedDatum::Bool(is_superset(text(raw)?, text(template)?)?))
}

/// Reverse containment `hstore <@ hstore`.
pub(crate) fn fn_hs_contained(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw, superset] = args::<2>(arg_li)?;
  Ok(OwnedDatum::Bool(is_superset(text(superset)?, text(raw)?)?))
}

/// Merges two pair lists, the right operand winning duplicate keys
/// (`hs_concat`).
pub(crate) fn fn_hs_concat(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  let left = parse_pair_li(text(left)?)?;
  let right = parse_pair_li(text(right)?)?;
  let mut out = Vec::with_capacity(left.len() + right.len());
  let mut left_idx = 0;
  let mut right_idx = 0;
  while left_idx < left.len() || right_idx < right.len() {
    match (left.get(left_idx), right.get(right_idx)) {
      (_, None) => {
        out.push(left[left_idx].clone());
        left_idx += 1;
      }
      (None, _) => {
        out.push(right[right_idx].clone());
        right_idx += 1;
      }
      (Some((left_key, _)), Some((right_key, _))) => match key_cmp(right_key, left_key) {
        Ordering::Less => {
          out.push(right[right_idx].clone());
          right_idx += 1;
        }
        Ordering::Greater => {
          out.push(left[left_idx].clone());
          left_idx += 1;
        }
        // The right operand wins a duplicate key.
        Ordering::Equal => {
          out.push(right[right_idx].clone());
          right_idx += 1;
          left_idx += 1;
        }
      },
    }
  }
  Ok(OwnedDatum::Text(format_pair_li(&out).into()))
}

/// Btree compare returning `-1` / `0` / `1` (`hstore_cmp`).
pub(crate) fn fn_hstore_cmp(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  let ord = hstore_cmp(text(left)?, text(right)?)?;
  Ok(OwnedDatum::Int4(cmp_ord(ord)))
}

pub(crate) fn fn_hstore_eq(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  cmp_bool(arg_li, Ordering::is_eq)
}

pub(crate) fn fn_hstore_ne(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  cmp_bool(arg_li, Ordering::is_ne)
}

pub(crate) fn fn_hstore_lt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  cmp_bool(arg_li, Ordering::is_lt)
}

pub(crate) fn fn_hstore_le(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  cmp_bool(arg_li, Ordering::is_le)
}

pub(crate) fn fn_hstore_gt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  cmp_bool(arg_li, Ordering::is_gt)
}

pub(crate) fn fn_hstore_ge(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  cmp_bool(arg_li, Ordering::is_ge)
}

fn cmp_bool(arg_li: &[Datum<'_>], keep: impl Fn(Ordering) -> bool) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  let ord = hstore_cmp(text(left)?, text(right)?)?;
  Ok(OwnedDatum::Bool(keep(ord)))
}

/// Whether every `(key, value)` of `template` occurs in `superset`.
fn is_superset(superset: &str, template: &str) -> PluginResult<bool> {
  let mut sup_view = HstoreView::new(superset);
  let mut tpl_view = HstoreView::new(template);
  let mut sup_pair = sup_view.next_pair()?;
  let mut tpl_pair = tpl_view.next_pair()?;
  loop {
    let mut step_sup = false;
    let mut step_tpl = false;
    let done = match (sup_pair.as_ref(), tpl_pair.as_ref()) {
      (_, None) => Some(true),
      (None, _) => Some(false),
      (Some((sup_key, sup_val)), Some((tpl_key, tpl_val))) => match key_cmp(sup_key, tpl_key) {
        Ordering::Less => {
          step_sup = true;
          None
        }
        Ordering::Greater => Some(false),
        Ordering::Equal if sup_val == tpl_val => {
          step_sup = true;
          step_tpl = true;
          None
        }
        Ordering::Equal => Some(false),
      },
    };
    if let Some(result) = done {
      return Ok(result);
    }
    if step_sup {
      sup_pair = sup_view.next_pair()?;
    }
    if step_tpl {
      tpl_pair = tpl_view.next_pair()?;
    }
  }
}
