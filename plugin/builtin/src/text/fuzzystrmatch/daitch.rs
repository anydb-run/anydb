//! PostgreSQL 1.2 `daitch_mokotoff` adapter over [`phonetic_code::daitch_mokotoff`].

use core::str::from_utf8;

use anydb_plugin_core::{
  arity_err, array::SqlArray, datum_str, plugin_err, sqlstate::SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::daitch_mokotoff;

pub fn fn_daitch_mokotoff<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err("daitch_mokotoff", arg_li.len()));
  };
  let byte_li = daitch_mokotoff(datum_str(input)?);
  if byte_li.is_empty() {
    return Ok(OwnedDatum::Null);
  }
  let mut text_li = Vec::with_capacity(byte_li.len());
  for code in &byte_li {
    let text = from_utf8(code).map_err(|_| {
      plugin_err(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "invalid UTF-8 in daitch_mokotoff code",
      )
    })?;
    text_li.push(text);
  }
  SqlArray::from_text_slice(&text_li)
    .map(OwnedDatum::Array)
    .map_err(|_| {
      plugin_err(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "daitch_mokotoff code array exceeds the array layout",
      )
    })
}
