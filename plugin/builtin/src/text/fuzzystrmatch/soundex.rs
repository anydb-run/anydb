//! PostgreSQL-compatible Soundex and `difference` adapter over `phonetic_code`.

use core::str::from_utf8;

use anydb_plugin_core::{
  arity_err, datum_str, plugin_err, sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::{soundex, soundex_difference};

fn soundex_text(code: [u8; 4]) -> PluginResult<OwnedDatum> {
  let text = from_utf8(&code)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid soundex code"))?;
  Ok(OwnedDatum::Text(text.into()))
}

pub fn fn_soundex<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err("soundex", arg_li.len()));
  };
  soundex_text(soundex(datum_str(input)?))
}

pub fn fn_difference<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("difference", arg_li.len()));
  };
  let common = soundex_difference(datum_str(left)?, datum_str(right)?);
  Ok(OwnedDatum::Int4(i32::from(common)))
}
