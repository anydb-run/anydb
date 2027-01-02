//! `hstore` to `json`/`jsonb` conversion functions aligned with `hstore_io.c`.

use anydb_plugin_core::{args, is_json_number, jsonb_build_object, text, write_datum_json};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, OwnedDatum};

use crate::hstore::codec::{HstoreView, parse_pair_li};

/// Renders pairs as PostgreSQL `json` text; the renderer puts `": "` after
/// every key and `", "` between pairs (upstream `hstore_to_json`).
pub(crate) fn fn_hstore_to_json(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  let raw = text(raw)?;
  let mut out = String::with_capacity(json_capacity(raw)?);
  out.push('{');
  let mut view = HstoreView::new(raw);
  let mut idx = 0;
  while let Some((key, value)) = view.next_pair()? {
    if idx > 0 {
      out.push_str(", ");
    }
    write_datum_json(Datum::Text(key.as_ref()), &mut out)?;
    out.push_str(": ");
    match value.as_deref() {
      Some(val) => write_datum_json(Datum::Text(val), &mut out)?,
      None => out.push_str("null"),
    }
    idx += 1;
  }
  out.push('}');
  Ok(OwnedDatum::Text(out.into()))
}

/// Renders pairs as `json`, guessing booleans and JSON numbers
/// (`hstore_to_json_loose`); number spellings stay verbatim.
pub(crate) fn fn_hstore_to_json_loose(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  let raw = text(raw)?;
  let mut out = String::with_capacity(json_capacity(raw)?);
  out.push('{');
  let mut view = HstoreView::new(raw);
  let mut idx = 0;
  while let Some((key, value)) = view.next_pair()? {
    if idx > 0 {
      out.push_str(", ");
    }
    write_datum_json(Datum::Text(key.as_ref()), &mut out)?;
    out.push_str(": ");
    push_loose_json_value(&mut out, value.as_deref())?;
    idx += 1;
  }
  out.push('}');
  Ok(OwnedDatum::Text(out.into()))
}

/// Builds the `jsonb` object directly from pairs (`hstore_to_jsonb`).
pub(crate) fn fn_hstore_to_jsonb(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  let pair_li = parse_pair_li(text(raw)?)?;
  let entry_li: Vec<(&str, Datum<'_>)> = pair_li
    .iter()
    .map(|(key, value)| {
      (
        key.as_ref(),
        value.as_deref().map_or(Datum::Null, Datum::Text),
      )
    })
    .collect();
  Ok(OwnedDatum::Jsonb(jsonb_build_object(&entry_li)?))
}

/// Builds the `jsonb` object with boolean/number guessing
/// (`hstore_to_jsonb_loose`); numbers normalize like upstream `numeric_in`.
pub(crate) fn fn_hstore_to_jsonb_loose(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [raw] = args::<1>(arg_li)?;
  let pair_li = parse_pair_li(text(raw)?)?;
  let entry_li: Vec<(&str, Datum<'_>)> = pair_li
    .iter()
    .map(|(key, value)| (key.as_ref(), loose_datum(value.as_deref())))
    .collect();
  Ok(OwnedDatum::Jsonb(jsonb_build_object(&entry_li)?))
}

/// Sized estimate: `"` quotes, `": "` / `", "` separators and slack per pair.
fn json_capacity(raw: &str) -> PluginResult<usize> {
  let mut view = HstoreView::new(raw);
  let mut capacity = 0;
  while let Some((key, value)) = view.next_pair()? {
    capacity += 10
      + key.len().saturating_mul(2)
      + value.as_ref().map_or(4, |val| val.len().saturating_mul(2));
  }
  Ok(capacity)
}

/// Writes one loose `json` value; number spellings are emitted verbatim.
fn push_loose_json_value(out: &mut String, value: Option<&str>) -> PluginResult<()> {
  match value {
    None => out.push_str("null"),
    Some("t") => out.push_str("true"),
    Some("f") => out.push_str("false"),
    Some(val) if is_json_number(val.as_bytes()) => out.push_str(val),
    Some(val) => write_datum_json(Datum::Text(val), out)?,
  }
  Ok(())
}

/// Guesses booleans and numbers like upstream `hstore_to_jsonb_loose`.
fn loose_datum<'a>(value: Option<&'a str>) -> Datum<'a> {
  match value {
    None => Datum::Null,
    Some("t") => Datum::Bool(true),
    Some("f") => Datum::Bool(false),
    Some(val) if is_json_number(val.as_bytes()) => number_datum(val),
    Some(val) => Datum::Text(val),
  }
}

/// Widest exact integer first, then finite float; huge numerics fall back to
/// text because the engine exposes no numeric encoder to plugins.
fn number_datum(raw: &str) -> Datum<'_> {
  if let Ok(value) = raw.parse::<i64>() {
    return Datum::Int8(value);
  }
  match raw.parse::<f64>() {
    Ok(value) if value.is_finite() => Datum::Float8(value),
    _ => Datum::Text(raw),
  }
}
