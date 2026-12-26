//! PostgreSQL-compatible Double Metaphone adapter over [`phonetic_code::double_metaphone`].

use anydb_plugin_core::{arity_err, datum_str};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::double_metaphone;

fn handler(arg_li: &[Datum<'_>], alt: bool, name: &str) -> PluginResult<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  let (primary, secondary) = double_metaphone(datum_str(input)?);
  let code = if alt {
    match secondary {
      Some(sec) => sec,
      None => primary,
    }
  } else {
    primary
  };
  Ok(OwnedDatum::Text(code.into()))
}

pub fn fn_dmetaphone<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  handler(arg_li, false, "dmetaphone")
}

pub fn fn_dmetaphone_alt<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  handler(arg_li, true, "dmetaphone_alt")
}
