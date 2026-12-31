//! PostgreSQL-compatible Double Metaphone adapter over [`phonetic_code::double_metaphone`].
//!
//! `dmetaphone_alt` falls back to the primary code when no distinct alternate
//! exists, matching the upstream `codes[1]` result.

use anydb_plugin_core::{args, text};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::double_metaphone;

pub fn fn_dmetaphone(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [input] = args::<1>(arg_li)?;
  let (primary, _) = double_metaphone(text(input)?);
  Ok(OwnedDatum::Text(primary.into()))
}

pub fn fn_dmetaphone_alt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [input] = args::<1>(arg_li)?;
  let (primary, secondary) = double_metaphone(text(input)?);
  let code = secondary.unwrap_or(primary);
  Ok(OwnedDatum::Text(code.into()))
}
