//! Extension-specific raw argument conversion left in this crate.

use anydb_plugin_core::{Result, plugin_err, sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_spi_type::OwnedDatum;

/// Borrows `text` or `bytea` payload bytes.
pub fn datum_raw(datum: &OwnedDatum) -> Result<&[u8]> {
  match datum {
    OwnedDatum::Text(text) => Ok(text.as_bytes()),
    OwnedDatum::Bytea(raw) => Ok(raw.as_ref()),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text or bytea argument",
    )),
  }
}
