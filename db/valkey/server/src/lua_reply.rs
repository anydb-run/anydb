//! Reply encoders and argument codecs shared by the Lua command dispatch.

use core::{fmt::Write, result::Result as CoreResult};

use anydb_valkey_lua::{
  Error as LuaError, FunctionInfo, LuaValue, Result as LuaResult, ScriptReply, clean_line,
  error_table,
};
use anydb_valkey_proto::{RespVersion, SelectDb, parse_select_db};
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

use crate::{command_store::parse_i64, reply::arity_err_body};

/// Builds the arity error reply of one Lua command.
pub(crate) fn arity_err_reply(name: &[u8]) -> ScriptReply {
  ScriptReply::Error(arity_err_body(name))
}
/// Builds the syntax error reply of one Lua command.
pub(crate) fn syntax_err_reply() -> ScriptReply {
  ScriptReply::error(b"ERR syntax error")
}
pub(crate) type SplitKeyArg<'a> = (&'a [Vec<u8>], &'a [Vec<u8>]);
pub(crate) type LibGroup<'a> = (&'a [u8], Vec<&'a FunctionInfo>);
pub(crate) fn split_key_arg_li<'a>(
  raw_num_key: &[u8],
  rest: &'a [Vec<u8>],
) -> Option<SplitKeyArg<'a>> {
  let numkey = parse_i64(raw_num_key)?;
  if numkey < 0 {
    return None;
  }
  let numkey = usize::try_from(numkey).ok()?;
  if numkey > rest.len() {
    return None;
  }
  Some((&rest[..numkey], &rest[numkey..]))
}
pub(crate) fn arg_bytes_li(arg_li: &[LuaValue]) -> LuaResult<Vec<Vec<u8>>> {
  let mut out = Vec::with_capacity(arg_li.len());
  let mut int_buf = ItoaBuffer::new();
  let mut float_buf = ZmijBuffer::new();
  for val in arg_li {
    let bytes = match val {
      LuaValue::Str(raw) => raw.to_vec(),
      LuaValue::Number(num) => {
        if *num == 0.0 {
          b"0".to_vec()
        } else if num.fract() == 0.0 && *num >= (i64::MIN as f64) && *num < -(i64::MIN as f64) {
          // `2^63` is exactly representable as `f64` but overflows `i64`;
          // requiring the strict upper bound avoids a silent saturation to
          // `i64::MAX` and keeps such values in their decimal form.
          int_buf.format(*num as i64).as_bytes().to_vec()
        } else {
          float_buf.format(*num).as_bytes().to_vec()
        }
      }
      LuaValue::Bool(flag) => {
        if *flag {
          b"1".to_vec()
        } else {
          b"0".to_vec()
        }
      }
      LuaValue::Nil | LuaValue::Null | LuaValue::Table(_) => {
        return Err(LuaError::Runtime(
          "Lua redis() command arguments must be strings or integers",
        ));
      }
    };
    out.push(bytes);
  }
  Ok(out)
}
/// Parses the database argument of a Lua `redis.call('SELECT', db)`.
///
/// A well-formed negative or overflowing integer is a range error, while text
/// that is not an integer at all is an integer error. The caller reports a
/// denied database as `NOPERM`.
pub(crate) fn parse_lua_select(raw: &[u8]) -> CoreResult<u64, &'static [u8]> {
  const INTEGER: &[u8] = b"ERR value is not an integer or out of range";
  const RANGE: &[u8] = b"ERR DB index is out of range";
  match parse_select_db(raw) {
    Ok(SelectDb::Index(db_raw)) => Ok(db_raw),
    Ok(SelectDb::OutOfRange) => Err(RANGE),
    Err(_) => Err(INTEGER),
  }
}

pub(crate) fn lua_cmd_err(is_pcall: bool, msg: &[u8]) -> LuaResult<LuaValue> {
  if is_pcall {
    Ok(error_table(msg))
  } else {
    // A raised value keeps the exact bytes of the error message; converting
    // through a `String` would replace invalid UTF-8 with U+FFFD.
    Err(LuaError::RaisedValue(LuaValue::bytes(msg)))
  }
}
pub(crate) fn lua_err_reply(err: &LuaError) -> ScriptReply {
  let body = match err {
    LuaError::Raised(msg) => error_body(msg.as_bytes()),
    LuaError::RaisedValue(value) => match value.as_bytes() {
      Some(raw) => error_body(raw),
      None => format!("ERR {value:?}").into_bytes(),
    },
    LuaError::NoScript => b"NOSCRIPT No matching script. Please use EVAL.".to_vec(),
    LuaError::Runtime("function not found") => b"ERR Function not found".to_vec(),
    other => format!("ERR {other}").into_bytes(),
  };
  ScriptReply::Error(clean_line(&body))
}

/// Prefixes one raw error message with `ERR` unless it already carries a code.
fn error_body(raw: &[u8]) -> Vec<u8> {
  if raw.starts_with(b"NOPERM ") || raw.starts_with(b"ERR ") || raw.starts_with(b"WRONGTYPE ") {
    return raw.to_vec();
  }
  let mut out = Vec::with_capacity(4 + raw.len());
  out.extend_from_slice(b"ERR ");
  out.extend_from_slice(raw);
  out
}
pub(crate) fn format_function_list(info_li: &[FunctionInfo], version: RespVersion) -> ScriptReply {
  let mut lib_li: Vec<LibGroup<'_>> = Vec::new();
  for info in info_li {
    if let Some((_, fn_li)) = lib_li
      .iter_mut()
      .find(|(lib_name, _)| *lib_name == info.library.as_slice())
    {
      fn_li.push(info);
    } else {
      lib_li.push((info.library.as_slice(), vec![info]));
    }
  }
  let mut out = Vec::with_capacity(lib_li.len());
  for (lib_name, fn_li) in lib_li {
    let fn_frame_li: Vec<ScriptReply> = fn_li
      .into_iter()
      .map(|info| {
        let flag_li: Vec<ScriptReply> = info
          .flag_li
          .iter()
          .map(|flag| ScriptReply::Bulk(flag.clone()))
          .collect();
        let pair_li = vec![
          (
            ScriptReply::Bulk(b"name".to_vec()),
            ScriptReply::Bulk(info.name.clone()),
          ),
          (
            ScriptReply::Bulk(b"description".to_vec()),
            if version == RespVersion::Resp3 {
              ScriptReply::Null
            } else {
              ScriptReply::NullBulk
            },
          ),
          (
            ScriptReply::Bulk(b"flags".to_vec()),
            ScriptReply::Array(flag_li),
          ),
        ];
        kv_container(pair_li, version)
      })
      .collect();
    let pair_li = vec![
      (
        ScriptReply::Bulk(b"library_name".to_vec()),
        ScriptReply::Bulk(lib_name.to_vec()),
      ),
      (
        ScriptReply::Bulk(b"engine".to_vec()),
        ScriptReply::Bulk(b"LUA".to_vec()),
      ),
      (
        ScriptReply::Bulk(b"functions".to_vec()),
        ScriptReply::Array(fn_frame_li),
      ),
    ];
    out.push(kv_container(pair_li, version));
  }
  ScriptReply::Array(out)
}
pub(crate) fn kv_container(
  pair_li: Vec<(ScriptReply, ScriptReply)>,
  version: RespVersion,
) -> ScriptReply {
  if version == RespVersion::Resp3 {
    ScriptReply::Map(pair_li)
  } else {
    let mut flat = Vec::with_capacity(pair_li.len() * 2);
    for (k, v) in pair_li {
      flat.push(k);
      flat.push(v);
    }
    ScriptReply::Array(flat)
  }
}
pub(crate) fn hex_sha1(digest: &[u8; 20]) -> Vec<u8> {
  let mut out = String::with_capacity(40);
  for byte in digest {
    let _ = write!(out, "{byte:02x}");
  }
  out.into_bytes()
}
