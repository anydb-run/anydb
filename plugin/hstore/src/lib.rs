//! Built-in PostgreSQL `hstore` key-value extension for `anydb`.
//!
//! Values are stored in the text (`hstore` base type) representation, so every
//! operation parses the canonical pair text with a single-pass byte state
//! machine that mirrors `contrib/hstore/hstore_io.c`.

use core::{cmp::Ordering, str::from_utf8};
use std::borrow::Cow;

use anydb_base::{
  Datum, JsonbDoc, OwnedDatum, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_SYNTAX_ERROR,
  SqlArray, SqlArrayBuilder, SqlArrayRef, SqlType, jsonb_build_object, write_datum_json,
};
use anydb_plugin_spi::{
  PgPlugin, PluginErr, PluginFuncDef, PluginHost, PluginIndexAmDef, PluginManifest, PluginOpDef,
  PluginTypeDef, Result, plugin_err,
};
use ihash::{HashSet, HashSetExt};

/// PostgreSQL `null_value_not_allowed` (`22004`).
const SQLSTATE_NULL_VALUE_NOT_ALLOWED: &str = "22004";
/// PostgreSQL `array_subscript_error` (`2202E`).
const SQLSTATE_ARRAY_SUBSCRIPT_ERROR: &str = "2202E";

/// One borrowed `(key, value)` hstore pair; `None` value means SQL `NULL`.
type Pair<'a> = (Cow<'a, str>, Option<Cow<'a, str>>);

/// Token plus whether it was double-quoted (unquoted `NULL` detection).
type Token<'a> = (Cow<'a, str>, bool);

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
      require_li: Vec::new(),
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
        "hstore_in",
        vec![SqlType::Text],
        SqlType::Text,
        fn_hstore_in,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_out",
        vec![SqlType::Text],
        SqlType::Text,
        fn_hstore_out,
      ),
      // `hstore(text, text)` is CALLED ON NULL INPUT: a NULL key yields SQL
      // NULL while a NULL value yields `key=>NULL`.
      PluginFuncDef::scalar_fn(
        "hstore",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_hstore_kv,
      )
      .with_strict(false),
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
        "hstore_to_json_loose",
        vec![SqlType::Text],
        SqlType::Json,
        fn_hstore_to_json_loose,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_jsonb",
        vec![SqlType::Text],
        SqlType::Jsonb,
        fn_hstore_to_jsonb,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_jsonb_loose",
        vec![SqlType::Text],
        SqlType::Jsonb,
        fn_hstore_to_jsonb_loose,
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
        "slice_array",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::AnyArray,
        fn_slice_array,
      ),
      PluginFuncDef::scalar_fn(
        "fetchval",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_fetchval,
      ),
      PluginFuncDef::scalar_fn(
        "exists_any",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::Bool,
        fn_exists_any,
      ),
      PluginFuncDef::scalar_fn(
        "exists_all",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::Bool,
        fn_exists_all,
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
      PluginFuncDef::scalar_fn(
        "hstore_to_array",
        vec![SqlType::Text],
        SqlType::AnyArray,
        fn_hstore_to_array,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_matrix",
        vec![SqlType::Text],
        SqlType::AnyArray,
        fn_hstore_to_matrix,
      ),
    ]
  }

  fn op_li(&self) -> Vec<PluginOpDef> {
    vec![
      bin_op("->", SqlType::Text, SqlType::Text, "fetchval"),
      bin_op("->", SqlType::AnyArray, SqlType::Text, "slice_array"),
      bin_op("?", SqlType::Text, SqlType::Bool, "exist"),
      bin_op("?|", SqlType::AnyArray, SqlType::Bool, "exists_any"),
      bin_op("?&", SqlType::AnyArray, SqlType::Bool, "exists_all"),
      bin_op("@>", SqlType::Text, SqlType::Bool, "hs_contains"),
      bin_op("<@", SqlType::Text, SqlType::Bool, "hs_contained"),
      bin_op("||", SqlType::Text, SqlType::Text, "hs_concat"),
      prefix_op("%%", SqlType::Text, SqlType::AnyArray, "hstore_to_array"),
      prefix_op("%#", SqlType::Text, SqlType::AnyArray, "hstore_to_matrix"),
    ]
  }

  fn index_am_li(&self) -> Vec<PluginIndexAmDef> {
    vec![
      PluginIndexAmDef {
        name: String::from("gin"),
        opclass_li: vec![String::from("gin_hstore_ops")],
      },
      PluginIndexAmDef {
        name: String::from("gist"),
        opclass_li: vec![String::from("gist_hstore_ops")],
      },
    ]
  }
}

fn bin_op(symbol: &str, right_ty: SqlType, ret_ty: SqlType, func_name: &str) -> PluginOpDef {
  PluginOpDef {
    symbol: symbol.to_owned(),
    left_ty: Some(SqlType::Text),
    right_ty,
    ret_ty,
    func_name: func_name.to_owned(),
  }
}

fn prefix_op(symbol: &str, right_ty: SqlType, ret_ty: SqlType, func_name: &str) -> PluginOpDef {
  PluginOpDef {
    symbol: symbol.to_owned(),
    left_ty: None,
    right_ty,
    ret_ty,
    func_name: func_name.to_owned(),
  }
}

/// C `isspace()` set; `u8::is_ascii_whitespace` omits vertical tab.
#[inline]
const fn is_hstore_space(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

#[inline]
const fn is_text_elem(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Char
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::VarBit
      | SqlType::Bit
  )
}

/// Single-pass byte parser mirroring PostgreSQL `get_val`/`parse_hstore`.
struct HstoreParser<'a> {
  raw: &'a str,
  pos: usize,
}

impl<'a> HstoreParser<'a> {
  const fn new(raw: &'a str) -> Self {
    Self { raw, pos: 0 }
  }

  /// Parses one `(key, =>, value)` group, returning `None` at the input end.
  fn next_pair(&mut self) -> Result<Option<Pair<'a>>> {
    let Some((key, _)) = self.next_token(false)? else {
      return Ok(None);
    };
    self.skip_space();
    if self.peek() != Some(b'=') {
      return Err(self.syntax_error());
    }
    self.pos += 1;
    self.skip_space();
    if self.peek() != Some(b'>') {
      return Err(self.syntax_error());
    }
    self.pos += 1;
    let Some((value, escaped)) = self.next_token(true)? else {
      return Err(eof_error());
    };
    let value = if !escaped && value.len() == 4 && value.eq_ignore_ascii_case("null") {
      None
    } else {
      Some(value)
    };
    self.skip_space();
    match self.peek() {
      Some(b',') => self.pos += 1,
      None => {}
      Some(_) => return Err(self.syntax_error()),
    }
    Ok(Some((key, value)))
  }

  /// Scans one key or value token, honouring backslash escapes and the
  /// distinct key (`=`) / value (`,`) unquoted delimiters.
  fn next_token(&mut self, is_value: bool) -> Result<Option<Token<'a>>> {
    let raw = self.raw;
    let raw_slice = raw.as_bytes();
    loop {
      match raw_slice.get(self.pos) {
        None => return Ok(None),
        Some(b'"') => return self.scan_quoted(),
        Some(b'\\') => return self.scan_unquoted(is_value, true),
        Some(b'=') if !is_value => return Err(self.syntax_error()),
        Some(&byte) if !is_hstore_space(byte) => return self.scan_unquoted(is_value, false),
        Some(_) => self.pos += 1,
      }
    }
  }

  fn scan_quoted(&mut self) -> Result<Option<Token<'a>>> {
    let raw = self.raw;
    let raw_slice = raw.as_bytes();
    let len = raw_slice.len();
    self.pos += 1;
    let start = self.pos;
    let mut escaped_out: Option<String> = None;
    loop {
      if self.pos >= len {
        return Err(eof_error());
      }
      match raw_slice[self.pos] {
        b'\\' => {
          let buf = escaped_out.get_or_insert_with(|| raw[start..self.pos].to_owned());
          self.pos += 1;
          let Some(ch) = raw[self.pos..].chars().next() else {
            return Err(eof_error());
          };
          buf.push(ch);
          self.pos += ch.len_utf8();
        }
        b'"' => {
          let end = self.pos;
          self.pos += 1;
          let text = escaped_out.map_or_else(|| Cow::Borrowed(&raw[start..end]), Cow::Owned);
          return Ok(Some((text, true)));
        }
        byte => {
          let ch = raw[self.pos..].chars().next().unwrap_or(char::from(byte));
          if let Some(buf) = escaped_out.as_mut() {
            buf.push(ch);
          }
          self.pos += ch.len_utf8();
        }
      }
    }
  }

  fn scan_unquoted(
    &mut self,
    is_value: bool,
    starts_with_escape: bool,
  ) -> Result<Option<Token<'a>>> {
    let raw = self.raw;
    let raw_slice = raw.as_bytes();
    let len = raw_slice.len();
    let start = self.pos;
    let mut escaped_out: Option<String> = if starts_with_escape {
      Some(String::new())
    } else {
      None
    };
    // PostgreSQL `GV_WAITVAL` always consumes the first byte, so a leading
    // delimiter byte is token content rather than an empty delimiter hit.
    let mut first = true;
    loop {
      if self.pos >= len {
        break;
      }
      match raw_slice[self.pos] {
        b'\\' => {
          let buf = escaped_out.get_or_insert_with(|| raw[start..self.pos].to_owned());
          self.pos += 1;
          let Some(ch) = raw[self.pos..].chars().next() else {
            return Err(eof_error());
          };
          buf.push(ch);
          self.pos += ch.len_utf8();
          first = false;
        }
        b'=' if !is_value && !first => break,
        b',' if is_value && !first => break,
        byte if is_hstore_space(byte) && !first => break,
        _ => {
          if let Some(buf) = escaped_out.as_mut() {
            let ch = raw[self.pos..].chars().next().unwrap_or('\0');
            buf.push(ch);
            self.pos += ch.len_utf8();
          } else {
            self.pos += 1;
          }
          first = false;
        }
      }
    }
    let text = escaped_out.map_or_else(|| Cow::Borrowed(&raw[start..self.pos]), Cow::Owned);
    Ok(Some((text, false)))
  }

  fn skip_space(&mut self) {
    let raw_slice = self.raw.as_bytes();
    while raw_slice
      .get(self.pos)
      .is_some_and(|&byte| is_hstore_space(byte))
    {
      self.pos += 1;
    }
  }

  #[inline]
  fn peek(&self) -> Option<u8> {
    self.raw.as_bytes().get(self.pos).copied()
  }

  fn syntax_error(&self) -> PluginErr {
    let near = self
      .raw
      .get(self.pos..)
      .and_then(|tail| tail.chars().next())
      .map_or_else(String::new, String::from);
    plugin_err(
      SQLSTATE_SYNTAX_ERROR,
      format!(
        "syntax error in hstore, near \"{near}\" at position {}",
        self.pos
      ),
    )
  }
}

fn eof_error() -> PluginErr {
  plugin_err(
    SQLSTATE_SYNTAX_ERROR,
    "syntax error in hstore: unexpected end of string",
  )
}

/// Compares keys in PostgreSQL's canonical `(length, byte)` order.
#[inline]
fn key_cmp(left: &str, right: &str) -> Ordering {
  left
    .len()
    .cmp(&right.len())
    .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

/// Parses every pair, preserving input order and zero-copy borrowed tokens.
fn parse_pair_li(raw: &str) -> Result<Vec<Pair<'_>>> {
  let mut parser = HstoreParser::new(raw);
  let mut pair_li = Vec::new();
  while let Some(pair) = parser.next_pair()? {
    pair_li.push(pair);
  }
  Ok(pair_li)
}

/// Sorts pairs by PostgreSQL key order and keeps the last duplicate key.
fn sort_unique(pair_li: &mut Vec<Pair<'_>>) {
  pair_li.sort_by(|left, right| key_cmp(&left.0, &right.0));
  pair_li.reverse();
  pair_li.dedup_by(|left, right| left.0 == right.0);
  pair_li.reverse();
}

/// Parses and canonicalizes an hstore text value.
fn sorted_pair_li(raw: &str) -> Result<Vec<Pair<'_>>> {
  let mut pair_li = parse_pair_li(raw)?;
  sort_unique(&mut pair_li);
  Ok(pair_li)
}

fn push_quoted(out: &mut String, text: &str) {
  out.push('"');
  let raw_slice = text.as_bytes();
  let mut start = 0;
  for (idx, &byte) in raw_slice.iter().enumerate() {
    if byte == b'"' || byte == b'\\' {
      out.push_str(&text[start..idx]);
      out.push('\\');
      out.push(char::from(byte));
      start = idx + 1;
    }
  }
  out.push_str(&text[start..]);
  out.push('"');
}

fn format_pair_li(pair_li: &[Pair<'_>]) -> String {
  let capacity: usize = pair_li
    .iter()
    .map(|(key, value)| {
      6 + key.len().saturating_mul(2) + value.as_ref().map_or(2, |val| val.len().saturating_mul(2))
    })
    .sum();
  let mut out = String::with_capacity(capacity);
  for (idx, (key, value)) in pair_li.iter().enumerate() {
    if idx > 0 {
      out.push_str(", ");
    }
    push_quoted(&mut out, key);
    out.push_str("=>");
    match value {
      Some(val) => push_quoted(&mut out, val),
      None => out.push_str("NULL"),
    }
  }
  out
}

fn text_arg(datum: &OwnedDatum) -> Result<&str> {
  match datum {
    OwnedDatum::Text(text) => Ok(text.as_str()),
    OwnedDatum::Bytea(raw) => from_utf8(raw.as_slice())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid UTF-8 string")),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text argument",
    )),
  }
}

fn ensure_text_array(array: SqlArrayRef<'_>) -> Result<()> {
  if !array.is_empty() && !is_text_elem(array.elem_type()) {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "hstore expects a text array argument",
    ));
  }
  Ok(())
}

fn array_text_at(array: SqlArrayRef<'_>, idx: usize) -> Result<Option<&str>> {
  if array.is_null(idx) {
    return Ok(None);
  }
  array.get_str(idx).map(Some).ok_or_else(|| {
    plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "invalid UTF-8 array element",
    )
  })
}

fn fn_hstore_in(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_in", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

fn fn_hstore_out(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_out", arg_li.len()));
  };
  Ok(OwnedDatum::Text(text_arg(raw)?.to_owned().into()))
}

fn fn_hstore_kv(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [key, value] = arg_li else {
    return Err(arity_error("hstore", arg_li.len()));
  };
  if key.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let value = if value.is_null() {
    None
  } else {
    Some(Cow::Borrowed(text_arg(value)?))
  };
  let pair = (Cow::Borrowed(text_arg(key)?), value);
  Ok(OwnedDatum::Text(format_pair_li(&[pair]).into()))
}

fn fn_hstore_arr(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [array] = arg_li else {
    return Err(arity_error("hstore", arg_li.len()));
  };
  let OwnedDatum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "hstore(text[]) expects a text array",
    ));
  };
  let array = array.as_ref();
  ensure_text_array(array)?;
  let count = array.len();
  match array.ndim() {
    0 => return Ok(OwnedDatum::Text(String::new().into())),
    1 if !count.is_multiple_of(2) => {
      return Err(plugin_err(
        SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
        "array must have even number of elements",
      ));
    }
    2 if array.dim_len(1) != Some(2) => {
      return Err(plugin_err(
        SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
        "array must have two columns",
      ));
    }
    1 | 2 => {}
    _ => {
      return Err(plugin_err(
        SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
        "wrong number of array subscripts",
      ));
    }
  }
  let mut pair_li = Vec::with_capacity(count / 2);
  let mut idx = 0;
  while idx < count {
    let Some(key) = array_text_at(array, idx)? else {
      return Err(plugin_err(
        SQLSTATE_NULL_VALUE_NOT_ALLOWED,
        "null value not allowed for hstore key",
      ));
    };
    pair_li.push((
      Cow::Borrowed(key),
      array_text_at(array, idx + 1)?.map(Cow::Borrowed),
    ));
    idx += 2;
  }
  sort_unique(&mut pair_li);
  Ok(OwnedDatum::Text(format_pair_li(&pair_li).into()))
}

fn fn_akeys(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("akeys", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let key_li: Vec<&str> = pair_li.iter().map(|(key, _)| key.as_ref()).collect();
  SqlArray::from_text_slice(&key_li)
    .map(OwnedDatum::Array)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array length"))
}

fn fn_avals(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("avals", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let has_null = pair_li.iter().any(|(_, value)| value.is_none());
  let blob_hint: usize = pair_li
    .iter()
    .filter_map(|(_, value)| value.as_ref())
    .map(|value| value.len())
    .sum();
  let mut builder =
    SqlArrayBuilder::with_capacity(SqlType::Text, pair_li.len(), has_null, blob_hint)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array length"))?;
  for (_, value) in &pair_li {
    match value {
      Some(val) => builder
        .push_varlen_bytes(val.as_bytes())
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
      None => builder
        .push_null()
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
    }
  }
  let array = builder
    .finish()
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array"))?;
  Ok(OwnedDatum::Array(array))
}

fn fn_skeys(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<Vec<Vec<OwnedDatum>>> {
  let [raw] = arg_li else {
    return Err(arity_error("skeys", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(
    pair_li
      .into_iter()
      .map(|(key, _)| vec![OwnedDatum::Text(key.into_owned().into())])
      .collect(),
  )
}

fn fn_svals(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<Vec<Vec<OwnedDatum>>> {
  let [raw] = arg_li else {
    return Err(arity_error("svals", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(
    pair_li
      .into_iter()
      .map(|(_, value)| vec![owned_value(value)])
      .collect(),
  )
}

fn fn_each(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<Vec<Vec<OwnedDatum>>> {
  let [raw] = arg_li else {
    return Err(arity_error("each", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(
    pair_li
      .into_iter()
      .map(|(key, value)| {
        vec![
          OwnedDatum::Text(key.into_owned().into()),
          owned_value(value),
        ]
      })
      .collect(),
  )
}

fn owned_value(value: Option<Cow<'_, str>>) -> OwnedDatum {
  value.map_or(OwnedDatum::Null, |val| {
    OwnedDatum::Text(val.into_owned().into())
  })
}

fn push_json_text(out: &mut String, text: &str) -> Result<()> {
  write_datum_json(Datum::Text(text), out)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to encode hstore as json"))
}

fn hstore_json_text(pair_li: &[Pair<'_>]) -> Result<String> {
  let mut out = String::with_capacity(pair_li.len().saturating_mul(16).saturating_add(2));
  out.push('{');
  for (idx, (key, value)) in pair_li.iter().enumerate() {
    if idx > 0 {
      out.push(',');
    }
    push_json_text(&mut out, key)?;
    out.push(':');
    match value {
      Some(val) => push_json_text(&mut out, val)?,
      None => out.push_str("null"),
    }
  }
  out.push('}');
  Ok(out)
}

fn is_valid_json_number(raw: &[u8]) -> bool {
  let len = raw.len();
  let mut idx = 0;
  if raw.first() == Some(&b'-') {
    idx = 1;
  }
  if idx >= len {
    return false;
  }
  match raw[idx] {
    b'0' => idx += 1,
    b'1'..=b'9' => {
      idx += 1;
      while idx < len && raw[idx].is_ascii_digit() {
        idx += 1;
      }
    }
    _ => return false,
  }
  if raw.get(idx) == Some(&b'.') {
    idx += 1;
    if idx >= len || !raw[idx].is_ascii_digit() {
      return false;
    }
    while idx < len && raw[idx].is_ascii_digit() {
      idx += 1;
    }
  }
  if matches!(raw.get(idx), Some(b'e' | b'E')) {
    idx += 1;
    if matches!(raw.get(idx), Some(b'+' | b'-')) {
      idx += 1;
    }
    if idx >= len || !raw[idx].is_ascii_digit() {
      return false;
    }
    while idx < len && raw[idx].is_ascii_digit() {
      idx += 1;
    }
  }
  idx == len
}

fn push_json_loose_value(out: &mut String, value: Option<&str>) -> Result<()> {
  match value {
    None => out.push_str("null"),
    Some("t") => out.push_str("true"),
    Some("f") => out.push_str("false"),
    Some(val) if is_valid_json_number(val.as_bytes()) => out.push_str(val),
    Some(val) => push_json_text(out, val)?,
  }
  Ok(())
}

fn hstore_json_loose_text(pair_li: &[Pair<'_>]) -> Result<String> {
  let mut out = String::with_capacity(pair_li.len().saturating_mul(16).saturating_add(2));
  out.push('{');
  for (idx, (key, value)) in pair_li.iter().enumerate() {
    if idx > 0 {
      out.push(',');
    }
    push_json_text(&mut out, key)?;
    out.push(':');
    push_json_loose_value(&mut out, value.as_deref())?;
  }
  out.push('}');
  Ok(out)
}

fn fn_hstore_to_json(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_to_json", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(OwnedDatum::Text(hstore_json_text(&pair_li)?.into()))
}

fn fn_hstore_to_json_loose(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_to_json_loose", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(OwnedDatum::Text(hstore_json_loose_text(&pair_li)?.into()))
}

fn fn_hstore_to_jsonb(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_to_jsonb", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let entry_li: Vec<(&str, Datum<'_>)> = pair_li
    .iter()
    .map(|(key, value)| {
      let datum = value.as_deref().map_or(Datum::Null, Datum::Text);
      (key.as_ref(), datum)
    })
    .collect();
  let doc = jsonb_build_object(&entry_li)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to encode hstore as jsonb"))?;
  Ok(OwnedDatum::Jsonb(doc.into_bytes()))
}

fn fn_hstore_to_jsonb_loose(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_to_jsonb_loose", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let json = hstore_json_loose_text(&pair_li)?;
  let doc = JsonbDoc::from_json_str(&json)
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to encode hstore as jsonb"))?;
  Ok(OwnedDatum::Jsonb(doc.into_bytes()))
}

fn fn_exist(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_error("exist", arg_li.len()));
  };
  let key_arg = text_arg(key_arg)?;
  let mut parser = HstoreParser::new(text_arg(raw)?);
  while let Some((key, _)) = parser.next_pair()? {
    if key.as_ref() == key_arg {
      return Ok(OwnedDatum::Bool(true));
    }
  }
  Ok(OwnedDatum::Bool(false))
}

fn fn_defined(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_error("defined", arg_li.len()));
  };
  let key_arg = text_arg(key_arg)?;
  let mut parser = HstoreParser::new(text_arg(raw)?);
  while let Some((key, value)) = parser.next_pair()? {
    if key.as_ref() == key_arg {
      return Ok(OwnedDatum::Bool(value.is_some()));
    }
  }
  Ok(OwnedDatum::Bool(false))
}

fn fn_delete(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_error("delete", arg_li.len()));
  };
  let key_arg = text_arg(key_arg)?;
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let kept: Vec<Pair<'_>> = pair_li
    .into_iter()
    .filter(|(key, _)| key.as_ref() != key_arg)
    .collect();
  Ok(OwnedDatum::Text(format_pair_li(&kept).into()))
}

fn fn_slice(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_error("slice", arg_li.len()));
  };
  let OwnedDatum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "slice expects a text[] key list",
    ));
  };
  let array = array.as_ref();
  ensure_text_array(array)?;
  let mut key_set: HashSet<&str> = HashSet::with_capacity(array.len());
  for idx in 0..array.len() {
    if let Some(key) = array_text_at(array, idx)? {
      key_set.insert(key);
    }
  }
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let selected: Vec<Pair<'_>> = pair_li
    .into_iter()
    .filter(|(key, _)| key_set.contains(key.as_ref()))
    .collect();
  Ok(OwnedDatum::Text(format_pair_li(&selected).into()))
}

fn fn_slice_array(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_error("slice_array", arg_li.len()));
  };
  let OwnedDatum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "slice_array expects a text[] key list",
    ));
  };
  let array = array.as_ref();
  ensure_text_array(array)?;
  let ndim = array.ndim();
  if ndim == 0 {
    return Ok(OwnedDatum::Array(SqlArray::empty(SqlType::Text)));
  }
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let mut dim_li = Vec::with_capacity(ndim);
  let mut lbound_li = Vec::with_capacity(ndim);
  for dim in 0..ndim {
    dim_li.push(array.dim_len(dim).unwrap_or(0));
    lbound_li.push(array.lbound(dim).unwrap_or(1));
  }
  let count = array.len();
  let mut value_li: Vec<Option<&str>> = Vec::with_capacity(count);
  for idx in 0..count {
    let value = match array_text_at(array, idx)? {
      Some(key) => pair_li
        .binary_search_by(|(pair_key, _)| key_cmp(pair_key, key))
        .ok()
        .and_then(|pos| pair_li[pos].1.as_deref()),
      None => None,
    };
    value_li.push(value);
  }
  let has_null = value_li.iter().any(Option::is_none);
  let blob_hint: usize = value_li.iter().flatten().map(|val| val.len()).sum();
  let mut builder =
    SqlArrayBuilder::with_dim_li(SqlType::Text, &dim_li, &lbound_li, has_null, blob_hint).map_err(
      |_| {
        plugin_err(
          SQLSTATE_DATA_EXCEPTION,
          "failed to build hstore slice array",
        )
      },
    )?;
  for value in value_li {
    match value {
      Some(val) => builder
        .push_varlen_bytes(val.as_bytes())
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
      None => builder
        .push_null()
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
    }
  }
  let array = builder
    .finish()
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array"))?;
  Ok(OwnedDatum::Array(array))
}

fn fn_fetchval(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, key_arg] = arg_li else {
    return Err(arity_error("fetchval", arg_li.len()));
  };
  let key_arg = text_arg(key_arg)?;
  let mut parser = HstoreParser::new(text_arg(raw)?);
  while let Some((key, value)) = parser.next_pair()? {
    if key.as_ref() == key_arg {
      return Ok(owned_value(value));
    }
  }
  Ok(OwnedDatum::Null)
}

fn fn_exists_any(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_error("exists_any", arg_li.len()));
  };
  let OwnedDatum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "exists_any expects a text[] key list",
    ));
  };
  let array = array.as_ref();
  ensure_text_array(array)?;
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let mut key_set: HashSet<&str> = HashSet::with_capacity(pair_li.len());
  for (key, _) in &pair_li {
    key_set.insert(key.as_ref());
  }
  for idx in 0..array.len() {
    if let Some(key) = array_text_at(array, idx)?
      && key_set.contains(key)
    {
      return Ok(OwnedDatum::Bool(true));
    }
  }
  Ok(OwnedDatum::Bool(false))
}

fn fn_exists_all(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw, array] = arg_li else {
    return Err(arity_error("exists_all", arg_li.len()));
  };
  let OwnedDatum::Array(array) = array else {
    return Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      "exists_all expects a text[] key list",
    ));
  };
  let array = array.as_ref();
  ensure_text_array(array)?;
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  let mut key_set: HashSet<&str> = HashSet::with_capacity(pair_li.len());
  for (key, _) in &pair_li {
    key_set.insert(key.as_ref());
  }
  for idx in 0..array.len() {
    if let Some(key) = array_text_at(array, idx)?
      && !key_set.contains(key)
    {
      return Ok(OwnedDatum::Bool(false));
    }
  }
  Ok(OwnedDatum::Bool(true))
}

fn fn_hs_contains(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_error("hs_contains", arg_li.len()));
  };
  let left = sorted_pair_li(text_arg(left)?)?;
  let right = sorted_pair_li(text_arg(right)?)?;
  Ok(OwnedDatum::Bool(is_subset(&right, &left)))
}

fn fn_hs_contained(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_error("hs_contained", arg_li.len()));
  };
  let left = sorted_pair_li(text_arg(left)?)?;
  let right = sorted_pair_li(text_arg(right)?)?;
  Ok(OwnedDatum::Bool(is_subset(&left, &right)))
}

fn is_subset(subset: &[Pair<'_>], superset: &[Pair<'_>]) -> bool {
  let mut sub_idx = 0;
  let mut super_idx = 0;
  while sub_idx < subset.len() {
    if super_idx >= superset.len() {
      return false;
    }
    match key_cmp(&subset[sub_idx].0, &superset[super_idx].0) {
      Ordering::Less => return false,
      Ordering::Greater => super_idx += 1,
      Ordering::Equal => {
        if subset[sub_idx].1 != superset[super_idx].1 {
          return false;
        }
        sub_idx += 1;
        super_idx += 1;
      }
    }
  }
  true
}

fn fn_hs_concat(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_error("hs_concat", arg_li.len()));
  };
  let left = sorted_pair_li(text_arg(left)?)?;
  let right = sorted_pair_li(text_arg(right)?)?;
  let mut out = Vec::with_capacity(left.len() + right.len());
  let mut left_idx = 0;
  let mut right_idx = 0;
  while left_idx < left.len() && right_idx < right.len() {
    match key_cmp(&left[left_idx].0, &right[right_idx].0) {
      Ordering::Less => {
        out.push(left[left_idx].clone());
        left_idx += 1;
      }
      Ordering::Greater => {
        out.push(right[right_idx].clone());
        right_idx += 1;
      }
      Ordering::Equal => {
        out.push(right[right_idx].clone());
        left_idx += 1;
        right_idx += 1;
      }
    }
  }
  out.extend_from_slice(&left[left_idx..]);
  out.extend_from_slice(&right[right_idx..]);
  Ok(OwnedDatum::Text(format_pair_li(&out).into()))
}

fn fn_hstore_to_array(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_to_array", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(OwnedDatum::Array(hstore_to_array_internal(&pair_li, 1)?))
}

fn fn_hstore_to_matrix(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [raw] = arg_li else {
    return Err(arity_error("hstore_to_matrix", arg_li.len()));
  };
  let pair_li = sorted_pair_li(text_arg(raw)?)?;
  Ok(OwnedDatum::Array(hstore_to_array_internal(&pair_li, 2)?))
}

fn hstore_to_array_internal(pair_li: &[Pair<'_>], ndim: usize) -> Result<SqlArray> {
  let count = pair_li.len();
  if count == 0 {
    return Ok(SqlArray::empty(SqlType::Text));
  }
  let has_null = pair_li.iter().any(|(_, value)| value.is_none());
  let blob_hint: usize = pair_li
    .iter()
    .map(|(key, value)| key.len() + value.as_ref().map_or(0, |val| val.len()))
    .sum();
  let mut builder = if ndim == 1 {
    SqlArrayBuilder::with_capacity(SqlType::Text, count * 2, has_null, blob_hint)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to build hstore array"))?
  } else {
    let dim_li = [i32::try_from(count).unwrap_or(i32::MAX), 2];
    SqlArrayBuilder::with_dim_li(SqlType::Text, &dim_li, &[1, 1], has_null, blob_hint)
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to build hstore array"))?
  };
  for (key, value) in pair_li {
    builder
      .push_varlen_bytes(key.as_bytes())
      .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?;
    match value {
      Some(val) => builder
        .push_varlen_bytes(val.as_bytes())
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
      None => builder
        .push_null()
        .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "hstore array element"))?,
    }
  }
  builder
    .finish()
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "failed to build hstore array"))
}

fn arity_error(name: &str, argc: usize) -> PluginErr {
  plugin_err(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    format!("function {name} does not accept {argc} argument(s)"),
  )
}
