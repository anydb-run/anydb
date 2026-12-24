//! Extension-specific raw argument conversion left in this crate.

use anydb_plugin_core::{plugin_err, sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::Datum;

/// Borrows `text` or `bytea` payload bytes.
pub fn datum_raw<'a>(datum: &Datum<'a>) -> PluginResult<&'a [u8]> {
  match datum {
    Datum::Text(text) => Ok(text.as_bytes()),
    Datum::Bytea(raw) => Ok(*raw),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text or bytea argument",
    )),
  }
}
