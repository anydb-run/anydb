//! PostgreSQL-compatible Soundex and `difference` adapter over `phonetic_code`.

use core::str::from_utf8;

use anydb_plugin_core::{SQLSTATE_INTERNAL_ERROR, args, plugin_err, text};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::{soundex, soundex_difference};

/// Renders the four-byte code like `cstring_to_text`: bytes before the first
/// NUL, so an input without letters yields the empty string.
fn soundex_datum(code: [u8; 4]) -> PluginResult<OwnedDatum> {
  let end = code
    .iter()
    .position(|byte| *byte == 0)
    .unwrap_or(code.len());
  let text = from_utf8(&code[..end])
    .map_err(|_| plugin_err(SQLSTATE_INTERNAL_ERROR, "soundex code is not ASCII"))?;
  Ok(OwnedDatum::Text(text.into()))
}

pub fn fn_soundex(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [input] = args::<1>(arg_li)?;
  soundex_datum(soundex(text(input)?))
}

pub fn fn_difference(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  Ok(OwnedDatum::Int4(i32::from(soundex_difference(
    text(left)?,
    text(right)?,
  ))))
}
