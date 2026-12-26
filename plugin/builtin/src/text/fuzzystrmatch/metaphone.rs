//! PostgreSQL-compatible single Metaphone adapter over [`phonetic_code::metaphone`].

use anydb_plugin_core::{
  arity_err, datum_i32, datum_str, plugin_err, sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::{PhoneticErr, metaphone};

/// `SQLSTATE_ZERO_LENGTH_CHARACTER_STRING`.
const SQLSTATE_2200F: &str = "2200F";

pub fn fn_metaphone<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [input, max_len] = arg_li else {
    return Err(arity_err("metaphone", arg_li.len()));
  };
  let input = datum_str(input)?;
  if input.is_empty() {
    return Ok(OwnedDatum::Text("".into()));
  }
  let max_len = datum_i32(max_len)?;
  if max_len <= 0 {
    return Err(plugin_err(
      SQLSTATE_2200F,
      PhoneticErr::ZeroOutputLen.to_string(),
    ));
  }
  let max_len_usize = usize::try_from(max_len).map_err(|_| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      PhoneticErr::OutputTooLong.to_string(),
    )
  })?;
  let code = metaphone(input, max_len_usize).map_err(|err| {
    let sqlstate = match err {
      PhoneticErr::ZeroOutputLen => SQLSTATE_2200F,
      PhoneticErr::InputTooLong | PhoneticErr::OutputTooLong => SQLSTATE_INVALID_PARAMETER_VALUE,
    };
    plugin_err(sqlstate, err.to_string())
  })?;
  Ok(OwnedDatum::Text(code.into()))
}
