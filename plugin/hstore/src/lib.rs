//! Built-in PostgreSQL `hstore` key-value extension for `anydb`.

use core::{fmt::Write as _, str::from_utf8};
use std::collections::BTreeMap;

use anydb_base::{
  JsonbDoc, OwnedDatum, PgArray, SQLSTATE_DATA_EXCEPTION, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_TEXT_REPRESENTATION, SqlType,
};
use anydb_plugin_spi::{
  PgPlugin, PluginCallCtx, PluginFuncDef, PluginManifest, PluginOpDef, PluginTypeDef, Result,
  plugin_err,
};

/// PostgreSQL `hstore` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct HstorePlugin;

impl PgPlugin for HstorePlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("hstore"),
      default_version: String::from("1.8"),
      comment: String::from("data type for storing sets of (key, value) pairs"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: Some("hstore"),
    }
  }

  fn type_li(&self) -> Vec<PluginTypeDef> {
    vec![PluginTypeDef {
      name: String::from("hstore"),
      base_ty: SqlType::Text,
      case_insensitive: false,
      input_func: Some(String::from("hstore_in")),
      output_func: Some(String::from("hstore_out")),
    }]
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn(
        "hstore",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_hstore_kv,
      ),
      PluginFuncDef::scalar_fn(
        "hstore",
        vec![SqlType::AnyArray],
        SqlType::Text,
        fn_hstore_arr,
      ),
      PluginFuncDef::scalar_fn("akeys", vec![SqlType::Text], SqlType::AnyArray, fn_akeys),
      PluginFuncDef::scalar_fn("avals", vec![SqlType::Text], SqlType::AnyArray, fn_avals),
      PluginFuncDef::set_fn("skeys", vec![SqlType::Text], SqlType::Text, fn_skeys),
      PluginFuncDef::set_fn("svals", vec![SqlType::Text], SqlType::Text, fn_svals),
      PluginFuncDef::set_fn("each", vec![SqlType::Text], SqlType::Text, fn_each).with_out_col_li(
        vec![
          (String::from("key"), SqlType::Text),
          (String::from("value"), SqlType::Text),
        ],
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_json",
        vec![SqlType::Text],
        SqlType::Json,
        fn_hstore_to_json,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_jsonb",
        vec![SqlType::Text],
        SqlType::Jsonb,
        fn_hstore_to_jsonb,
      ),
      PluginFuncDef::scalar_fn(
        "exist",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_exist,
      ),
      PluginFuncDef::scalar_fn(
        "defined",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_defined,
      ),
      PluginFuncDef::scalar_fn(
        "delete",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_delete,
      ),
      PluginFuncDef::scalar_fn(
        "slice",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::Text,
        fn_slice,
      ),
      PluginFuncDef::scalar_fn(
        "fetchval",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_fetchval,
      ),
      PluginFuncDef::scalar_fn(
        "hs_contains",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_hs_contains,
      ),
      PluginFuncDef::scalar_fn(
        "hs_contained",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_hs_contained,
      ),
      PluginFuncDef::scalar_fn(
        "hs_concat",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_hs_concat,
      ),
    ]
  }

  fn op_li(&self) -> Vec<PluginOpDef> {
    vec![
      hs_op("->", SqlType::Text, "fetchval"),
      hs_op("?", SqlType::Bool, "exist"),
      hs_op("@>", SqlType::Bool, "hs_contains"),
      hs_op("<@", SqlType::Bool, "hs_contained"),
    ]
  }
}

fn hs_op(symbol: &str, ret_ty: SqlType, func_name: &str) -> PluginOpDef {
  PluginOpDef {
    symbol: symbol.to_owned(),
    left_ty: Some(SqlType::Text),
    right_ty: SqlType::Text,
    ret_ty,
    func_name: func_name.to_owned(),
  }
}

/// Parses PostgreSQL `hstore` text format (`"a"=>"1", "b"=>NULL`).
pub fn parse_hstore(raw: &str) -> Result<BTreeMap<String, Option<String>>> {
  let bytes = raw.as_bytes();
  let mut idx = 0;
  let mut map = BTreeMap::new();
  loop {
    idx = skip_ws(bytes, idx);
    if idx >= bytes.len() {
      break;
    }
    let (key, next_idx) = parse_token(raw, idx)?;
    let Some(key) = key else {
      return Err(plugin_err(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        "hstore key cannot be NULL",
      ));
    };
    idx = skip_ws(bytes, next_idx);
    if bytes.get(idx..idx + 2) != Some(b"=>") {
      return Err(plugin_err(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        "syntax error in hstore near '=>'",
      ));
    }
    idx = skip_ws(bytes, idx + 2);
    let (val, after_val) = parse_token(raw, idx)?;
    map.insert(key, val);
    idx = skip_ws(bytes, after_val);
    if idx < bytes.len() {
      if bytes[idx] == b',' {
        idx += 1;
      } else {
        return Err(plugin_err(
          SQLSTATE_INVALID_TEXT_REPRESENTATION,
          "expected ',' between hstore pairs",
        ));
      }
    }
  }
  Ok(map)
}

/// Serializes an ordered map into canonical PostgreSQL `hstore` text.
pub fn format_hstore(map: &BTreeMap<String, Option<String>>) -> String {
  let mut out = String::new();
  for (i, (k, v)) in map.iter().enumerate() {
    if i > 0 {
      out.push_str(", ");
    }
    push_quoted(&mut out, k);
    out.push_str("=>");
    match v {
      Some(val) => push_quoted(&mut out, val),
      None => out.push_str("NULL"),
    }
  }
  out
}

fn push_quoted(out: &mut String, text: &str) {
  out.push('"');
  for ch in text.chars() {
    if ch == '"' || ch == '\\' {
      out.push('\\');
    }
    out.push(ch);
  }
  out.push('"');
}

fn skip_ws(bytes: &[u8], mut idx: usize) -> usize {
  while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
    idx += 1;
  }
  idx
}

fn parse_token(raw: &str, start: usize) -> Result<(Option<String>, usize)> {
  let bytes = raw.as_bytes();
  if start >= bytes.len() {
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "unexpected end of hstore input",
    ));
  }
  if bytes[start] == b'"' {
    let mut out = String::new();
    let mut idx = start + 1;
    let mut esc = false;
    while idx < bytes.len() {
      let ch = raw[idx..].chars().next().unwrap_or('\0');
      let ch_len = ch.len_utf8();
      idx += ch_len;
      if esc {
        out.push(ch);
        esc = false;
      } else if ch == '\\' {
        esc = true;
      } else if ch == '"' {
        return Ok((Some(out), idx));
      } else {
        out.push(ch);
      }
    }
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "unterminated quoted token in hstore",
    ));
  }
  let mut idx = start;
  while idx < bytes.len()
    && !bytes[idx].is_ascii_whitespace()
    && bytes[idx] != b'='
    && bytes[idx] != b','
  {
    idx += 1;
  }
  let word = &raw[start..idx];
  if word.eq_ignore_ascii_case("NULL") {
    Ok((None, idx))
  } else {
    Ok((Some(word.to_owned()), idx))
  }
}

fn datum_str(datum: &OwnedDatum) -> Result<&str> {
  match datum {
    OwnedDatum::Text(s) => Ok(s.as_str()),
    OwnedDatum::Bytea(b) => from_utf8(b.as_slice())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid UTF-8 string")),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text argument",
    )),
  }
}

fn fn_hstore_kv(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let mut map = BTreeMap::new();
  let key = datum_str(&args[0])?.to_owned();
  let val = if args[1].is_null() {
    None
  } else {
    Some(datum_str(&args[1])?.to_owned())
  };
  map.insert(key, val);
  Ok(OwnedDatum::Text(format_hstore(&map).into()))
}

fn fn_hstore_arr(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let OwnedDatum::Array(arr) = &args[0] else {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "hstore(text[]) expects a text array",
    ));
  };
  let aref = arr.as_ref();
  if !aref.len().is_multiple_of(2) {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "array must have even number of elements",
    ));
  }
  let mut map = BTreeMap::new();
  for idx in (0..aref.len()).step_by(2) {
    let key = aref
      .get_str(idx)
      .ok_or_else(|| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore key array element is NULL"))?;
    let val = aref.get_str(idx + 1).map(str::to_owned);
    map.insert(key.to_owned(), val);
  }
  Ok(OwnedDatum::Text(format_hstore(&map).into()))
}

fn fn_akeys(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  let keys: Vec<&str> = map.keys().map(String::as_str).collect();
  Ok(OwnedDatum::Array(PgArray::from_text_slice(&keys)))
}

fn fn_avals(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  let vals: Vec<&str> = map.values().map(|v| v.as_deref().unwrap_or("")).collect();
  Ok(OwnedDatum::Array(PgArray::from_text_slice(&vals)))
}

fn fn_skeys(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<Vec<Vec<OwnedDatum>>> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  Ok(
    map
      .into_keys()
      .map(|k| vec![OwnedDatum::Text(k.into())])
      .collect(),
  )
}

fn fn_svals(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<Vec<Vec<OwnedDatum>>> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  Ok(
    map
      .into_values()
      .map(|v| vec![v.map_or(OwnedDatum::Null, |s| OwnedDatum::Text(s.into()))])
      .collect(),
  )
}

fn fn_each(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<Vec<Vec<OwnedDatum>>> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  Ok(
    map
      .into_iter()
      .map(|(k, v)| {
        vec![
          OwnedDatum::Text(k.into()),
          v.map_or(OwnedDatum::Null, |s| OwnedDatum::Text(s.into())),
        ]
      })
      .collect(),
  )
}

fn hstore_json_text(raw: &str) -> Result<String> {
  let map = parse_hstore(raw)?;
  let mut out = String::from("{");
  for (i, (k, v)) in map.iter().enumerate() {
    if i > 0 {
      out.push(',');
    }
    push_json_str(&mut out, k);
    out.push(':');
    match v {
      Some(val) => push_json_str(&mut out, val),
      None => out.push_str("null"),
    }
  }
  out.push('}');
  Ok(out)
}

fn push_json_str(out: &mut String, s: &str) {
  out.push('"');
  for ch in s.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      c if c.is_control() => {
        let _ = write!(out, "\\u{:04x}", c as u32);
      }
      c => out.push(c),
    }
  }
  out.push('"');
}

fn fn_hstore_to_json(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Text(
    hstore_json_text(datum_str(&args[0])?)?.into(),
  ))
}

fn fn_hstore_to_jsonb(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let json = hstore_json_text(datum_str(&args[0])?)?;
  let doc = JsonbDoc::from_json_str(&json)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to encode hstore as jsonb"))?;
  Ok(OwnedDatum::Jsonb(doc.into_bytes()))
}

fn fn_exist(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  let key = datum_str(&args[1])?;
  Ok(OwnedDatum::Bool(map.contains_key(key)))
}

fn fn_defined(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  let key = datum_str(&args[1])?;
  Ok(OwnedDatum::Bool(map.get(key).is_some_and(Option::is_some)))
}

fn fn_delete(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let mut map = parse_hstore(datum_str(&args[0])?)?;
  map.remove(datum_str(&args[1])?);
  Ok(OwnedDatum::Text(format_hstore(&map).into()))
}

fn fn_slice(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  let OwnedDatum::Array(arr) = &args[1] else {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "slice expects a text[] key list",
    ));
  };
  let aref = arr.as_ref();
  let mut out = BTreeMap::new();
  for idx in 0..aref.len() {
    if let Some(k) = aref.get_str(idx)
      && let Some(v) = map.get(k)
    {
      out.insert(k.to_owned(), v.clone());
    }
  }
  Ok(OwnedDatum::Text(format_hstore(&out).into()))
}

fn fn_fetchval(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let map = parse_hstore(datum_str(&args[0])?)?;
  let key = datum_str(&args[1])?;
  Ok(
    map
      .get(key)
      .and_then(|opt| opt.as_deref())
      .map_or(OwnedDatum::Null, |v| OwnedDatum::Text(v.to_owned().into())),
  )
}

fn fn_hs_contains(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let left = parse_hstore(datum_str(&args[0])?)?;
  let right = parse_hstore(datum_str(&args[1])?)?;
  let ok = right.iter().all(|(k, v)| left.get(k) == Some(v));
  Ok(OwnedDatum::Bool(ok))
}

fn fn_hs_contained(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let left = parse_hstore(datum_str(&args[0])?)?;
  let right = parse_hstore(datum_str(&args[1])?)?;
  let ok = left.iter().all(|(k, v)| right.get(k) == Some(v));
  Ok(OwnedDatum::Bool(ok))
}

fn fn_hs_concat(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let mut left = parse_hstore(datum_str(&args[0])?)?;
  let right = parse_hstore(datum_str(&args[1])?)?;
  left.extend(right);
  Ok(OwnedDatum::Text(format_hstore(&left).into()))
}

#[cfg(test)]
mod tests {
  use std::rc::Rc;

  use anydb_plugin_spi::{LocalPluginCallCtx, PluginRegistry};

  use super::*;

  #[test]
  fn hstore_codec_operators_and_each_srf() {
    let mut reg = PluginRegistry::new();
    reg.register_builtin(Rc::new(HstorePlugin));
    reg
      .install_builtin("hstore", None, None, false, false)
      .unwrap();

    let mut ctx = LocalPluginCallCtx::default();
    let hs = reg
      .resolve_func("hstore", 1)
      .unwrap()
      .eval_scalar(
        &[OwnedDatum::Array(PgArray::from_text_slice(&[
          "a", "1", "b", "hello",
        ]))],
        &mut ctx,
      )
      .unwrap();
    let v = reg
      .resolve_func("fetchval", 2)
      .unwrap()
      .eval_scalar(&[hs.clone(), OwnedDatum::Text("b".into())], &mut ctx)
      .unwrap();
    assert_eq!(v, OwnedDatum::Text("hello".into()));

    let rows = reg
      .resolve_func("each", 1)
      .unwrap()
      .eval_set(&[hs], &mut ctx)
      .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], OwnedDatum::Text("a".into()));
    assert_eq!(rows[1][1], OwnedDatum::Text("hello".into()));
  }
}
