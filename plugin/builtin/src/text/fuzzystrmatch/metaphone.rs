//! PostgreSQL-compatible single Metaphone adapter over [`phonetic_code::metaphone`].
//!
//! The limit checks follow `contrib/fuzzystrmatch/fuzzystrmatch.c` exactly:
//! empty input returns an empty string first, then the input byte limit, then
//! the output limit, and only finally the zero-length rule.

use anydb_plugin_core::{SQLSTATE_INVALID_PARAMETER_VALUE, args, i32 as arg_i32, plugin_err, text};
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use phonetic_code::{PhoneticErr, metaphone};

/// PostgreSQL's hard limits for Metaphone input and output, in bytes.
const MAX_METAPHONE_STRLEN: i32 = 255;

/// `SQLSTATE_ZERO_LENGTH_CHARACTER_STRING`.
const SQLSTATE_2200F: &str = "2200F";

/// Maps a [`PhoneticErr`] to its PostgreSQL diagnostic.
fn phonetic_err(err: PhoneticErr) -> PluginErr {
  let sqlstate = match err {
    PhoneticErr::ZeroOutputLen => SQLSTATE_2200F,
    PhoneticErr::InputTooLong | PhoneticErr::OutputTooLong => SQLSTATE_INVALID_PARAMETER_VALUE,
  };
  plugin_err(sqlstate, err.to_string())
}

pub fn fn_metaphone(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [input, max_len] = args::<2>(arg_li)?;
  let input = text(input)?;
  // Return an empty string if we receive one, before any limit check.
  if input.is_empty() {
    return Ok(OwnedDatum::Text("".into()));
  }
  // Upstream applies the input limit before the output limit, while
  // `phonetic_code` validates the output limit first, so check input here.
  if input.len() > MAX_METAPHONE_STRLEN as usize {
    return Err(phonetic_err(PhoneticErr::InputTooLong));
  }
  let max_len = arg_i32(max_len)?;
  let max_len = usize::try_from(max_len).map_err(|_| phonetic_err(PhoneticErr::ZeroOutputLen))?;
  let code = metaphone(input, max_len).map_err(phonetic_err)?;
  Ok(OwnedDatum::Text(code.into()))
}
