//! PostgreSQL 1.2 `daitch_mokotoff` adapter over [`phonetic_code::daitch_mokotoff`].

use core::str::from_utf8;

use anydb_plugin_core::{SQLSTATE_INTERNAL_ERROR, SqlArray, args, plugin_err, text};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::daitch_mokotoff;

pub fn fn_daitch_mokotoff(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [input] = args::<1>(arg_li)?;
  let byte_li = daitch_mokotoff(text(input)?);
  if byte_li.is_empty() {
    // No encodable characters in input, matching the upstream NULL result.
    return Ok(OwnedDatum::Null);
  }
  let text_li: Vec<&str> = byte_li
    .iter()
    .map(|code| {
      from_utf8(code)
        .map_err(|_| plugin_err(SQLSTATE_INTERNAL_ERROR, "daitch_mokotoff code is not ASCII"))
    })
    .collect::<PluginResult<Vec<&str>>>()?;
  SqlArray::from_text_slice(&text_li).map(OwnedDatum::Array)
}
