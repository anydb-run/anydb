//! `hstore` to `json`/`jsonb` conversion functions.

use anydb_plugin_core::{
  arity_err, datum_str,
  jsonb::{jsonb_build_object, jsonb_from_json_str, write_datum_json},
  plugin_err,
  sqlstate::SQLSTATE_DATA_EXCEPTION,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};

use crate::hstore::codec::{Pair, sorted_pair_li};

pub(crate) fn fn_hstore_to_json<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_to_json", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  Ok(OwnedDatum::Text(hstore_json_text(&pair_li)?.into()))
}

pub(crate) fn fn_hstore_to_json_loose<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_to_json_loose", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  Ok(OwnedDatum::Text(hstore_json_loose_text(&pair_li)?.into()))
}

pub(crate) fn fn_hstore_to_jsonb<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_to_jsonb", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let entry_li: Vec<(&str, Datum<'_>)> = pair_li
    .iter()
    .map(|(key, value)| {
      let datum = value.as_deref().map_or(Datum::Null, Datum::Text);
      (key.as_ref(), datum)
    })
    .collect();
  let doc = jsonb_build_object(&entry_li)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to encode hstore as jsonb"))?;
  Ok(OwnedDatum::Jsonb(doc))
}

pub(crate) fn fn_hstore_to_jsonb_loose<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_err("hstore_to_jsonb_loose", arg_li.len()));
  };
  let pair_li = sorted_pair_li(datum_str(raw)?)?;
  let json = hstore_json_loose_text(&pair_li)?;
  let doc = jsonb_from_json_str(&json)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to encode hstore as jsonb"))?;
  Ok(OwnedDatum::Jsonb(doc))
}

fn push_json_text(out: &mut String, text: &str) -> PluginResult<()> {
  write_datum_json(Datum::Text(text), out);
  Ok(())
}

fn hstore_json_text(pair_li: &[Pair<'_>]) -> PluginResult<String> {
  let mut out = String::with_capacity(pair_li.len().saturating_mul(16).saturating_add(2));
  out.push('{');
  for (idx, (key, value)) in pair_li.iter().enumerate() {
    if idx > 0 {
      out.push(',');
    }
    push_json_text(&mut out, key)?;
    out.push(':');
    match value {
      Some(val) => push_json_text(&mut out, val)?,
      None => out.push_str("null"),
    }
  }
  out.push('}');
  Ok(out)
}

fn is_valid_json_number(raw: &[u8]) -> bool {
  let len = raw.len();
  let mut idx = 0;
  if raw.first() == Some(&b'-') {
    idx = 1;
  }
  if idx >= len {
    return false;
  }
  match raw[idx] {
    b'0' => idx += 1,
    b'1'..=b'9' => {
      idx += 1;
      while idx < len && raw[idx].is_ascii_digit() {
        idx += 1;
      }
    }
    _ => return false,
  }
  if raw.get(idx) == Some(&b'.') {
    idx += 1;
    if idx >= len || !raw[idx].is_ascii_digit() {
      return false;
    }
    while idx < len && raw[idx].is_ascii_digit() {
      idx += 1;
    }
  }
  if matches!(raw.get(idx), Some(b'e' | b'E')) {
    idx += 1;
    if matches!(raw.get(idx), Some(b'+' | b'-')) {
      idx += 1;
    }
    if idx >= len || !raw[idx].is_ascii_digit() {
      return false;
    }
    while idx < len && raw[idx].is_ascii_digit() {
      idx += 1;
    }
  }
  idx == len
}

fn push_json_loose_value(out: &mut String, value: Option<&str>) -> PluginResult<()> {
  match value {
    None => out.push_str("null"),
    Some("t") => out.push_str("true"),
    Some("f") => out.push_str("false"),
    Some(val) if is_valid_json_number(val.as_bytes()) => out.push_str(val),
    Some(val) => push_json_text(out, val)?,
  }
  Ok(())
}

fn hstore_json_loose_text(pair_li: &[Pair<'_>]) -> PluginResult<String> {
  let mut out = String::with_capacity(pair_li.len().saturating_mul(16).saturating_add(2));
  out.push('{');
  for (idx, (key, value)) in pair_li.iter().enumerate() {
    if idx > 0 {
      out.push(',');
    }
    push_json_text(&mut out, key)?;
    out.push(':');
    push_json_loose_value(&mut out, value.as_deref())?;
  }
  out.push('}');
  Ok(out)
}
