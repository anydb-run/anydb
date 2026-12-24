//! PostgreSQL-compatible Soundex and `difference`.

use core::str::from_utf8;

use anydb_plugin_core::{
  arity_err,
  datum_str,
  plugin_err,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};

/// Soundex digit table indexed by `A`-`Z`.
const SOUNDEX_TABLE: &[u8; 26] = b"01230120022455012623010202";

fn soundex_code(byte: u8) -> u8 {
  let upper = byte.to_ascii_uppercase();
  if upper.is_ascii_alphabetic() {
    SOUNDEX_TABLE[(upper - b'A') as usize]
  } else {
    upper
  }
}

/// Computes the four-byte Soundex code; an input without ASCII letters yields
/// four NUL bytes, matching PostgreSQL.
fn soundex_encode(input: &str) -> [u8; 4] {
  let raw = input.as_bytes();
  let mut idx = 0;
  while idx < raw.len() && !raw[idx].is_ascii_alphabetic() {
    idx += 1;
  }
  if idx == raw.len() {
    return [0_u8; 4];
  }
  let mut out = [0_u8; 4];
  out[0] = raw[idx].to_ascii_uppercase();
  let mut prev = raw[idx];
  let mut count = 1;
  idx += 1;
  while idx < raw.len() && count < out.len() {
    let current = raw[idx];
    if current.is_ascii_alphabetic() {
      let code = soundex_code(current);
      if code != soundex_code(prev) && code != b'0' {
        out[count] = code;
        count += 1;
      }
    }
    prev = current;
    idx += 1;
  }
  while count < out.len() {
    out[count] = b'0';
    count += 1;
  }
  out
}

fn soundex_text(code: [u8; 4]) -> PluginResult<OwnedDatum> {
  let text = from_utf8(&code)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid soundex code"))?;
  Ok(OwnedDatum::Text(text.into()))
}

pub fn fn_soundex(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err("soundex", arg_li.len()));
  };
  soundex_text(soundex_encode(datum_str(input)?))
}

pub fn fn_difference(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("difference", arg_li.len()));
  };
  let left = soundex_encode(datum_str(left)?);
  let right = soundex_encode(datum_str(right)?);
  let common = left
    .iter()
    .zip(right.iter())
    .filter(|(a, b)| a == b)
    .count();
  Ok(OwnedDatum::Int4(common as i32))
}
