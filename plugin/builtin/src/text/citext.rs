//! PostgreSQL `citext` case-insensitive text extension.
//!
//! Mirrors `contrib/citext/citext.c`: equality and ordering lower-case both
//! operands with the default collation, pattern comparisons compare the
//! lower-cased bytes, `LIKE` matches the lower-cased pattern, and hashing
//! hashes the lower-cased bytes. The operands carry the [`SqlType::Citext`]
//! logical type while the payload stays `text`.

use core::cmp::Ordering;
use std::borrow::Cow;

use anydb_plugin_core::{args, ascii_lower, cmp_ord, i64 as arg_i64, text};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginIndexAmDef,
  PluginManifest, PluginOpDef, PluginResult, PluginScalarDispatch, PluginSetBuf, PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

/// PostgreSQL `citext` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct CitextPlugin;

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("citext"),
  default_version: Cow::Borrowed("1.8"),
  comment: Cow::Borrowed("data type for case-insensitive character strings"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("citext"),
};

const TYPE_LI: &[PluginTypeDef] = &[PluginTypeDef::static_def(
  "citext",
  SqlType::Citext,
  true,
  Some("citextin"),
  Some("citextout"),
)];

const FUNC_LI: &[SpiPluginFuncDef] = &[
  fn2("citext_eq", SqlType::Bool),
  fn2("citext_ne", SqlType::Bool),
  fn2("citext_lt", SqlType::Bool),
  fn2("citext_le", SqlType::Bool),
  fn2("citext_gt", SqlType::Bool),
  fn2("citext_ge", SqlType::Bool),
  fn2("citext_cmp", SqlType::Int4),
  fn2("citext_pattern_lt", SqlType::Bool),
  fn2("citext_pattern_le", SqlType::Bool),
  fn2("citext_pattern_gt", SqlType::Bool),
  fn2("citext_pattern_ge", SqlType::Bool),
  fn2("citext_pattern_cmp", SqlType::Int4),
  fn2("citext_smaller", SqlType::Citext),
  fn2("citext_larger", SqlType::Citext),
  fn2("citext_like_ci", SqlType::Bool),
  fn1("citext_hash", SqlType::Int4),
  fn1_hash_extended(),
  SpiPluginFuncDef::static_scalar("citextin", &[SqlType::Text], SqlType::Citext),
  SpiPluginFuncDef::static_scalar("citextout", &[SqlType::Citext], SqlType::Text),
];

/// `citext_hash_extended(citext, bigint)` keeps the seed as `int8`.
const fn fn1_hash_extended() -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(
    "citext_hash_extended",
    &[SqlType::Citext, SqlType::Int8],
    SqlType::Int8,
  )
}

const fn fn1(name: &'static str, ret_ty: SqlType) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Citext], ret_ty)
}

const fn fn2(name: &'static str, ret_ty: SqlType) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Citext, SqlType::Citext], ret_ty)
}

/// Equality and ordering operators of `citext_ops`, backed by plugin functions.
const OP_LI: &[PluginOpDef] = &[
  op("=", "citext_eq", SqlType::Bool),
  op("<>", "citext_ne", SqlType::Bool),
  op("<", "citext_lt", SqlType::Bool),
  op("<=", "citext_le", SqlType::Bool),
  op(">", "citext_gt", SqlType::Bool),
  op(">=", "citext_ge", SqlType::Bool),
  op("~<~", "citext_pattern_lt", SqlType::Bool),
  op("~<=~", "citext_pattern_le", SqlType::Bool),
  op("~>=~", "citext_pattern_ge", SqlType::Bool),
  op("~>~", "citext_pattern_gt", SqlType::Bool),
  op("~~", "citext_like_ci", SqlType::Bool),
  op("~~*", "citext_like_ci", SqlType::Bool),
];

const fn op(symbol: &'static str, func_name: &'static str, ret_ty: SqlType) -> PluginOpDef {
  PluginOpDef::static_binary(
    symbol,
    Some(SqlType::Citext),
    SqlType::Citext,
    ret_ty,
    func_name,
  )
}

const BTREE_OPCLASS_LI: &[Cow<'static, str>] = &[
  Cow::Borrowed("citext_ops"),
  Cow::Borrowed("citext_pattern_ops"),
];
const HASH_OPCLASS_LI: &[Cow<'static, str>] = &[Cow::Borrowed("citext_ops")];
const INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("btree", BTREE_OPCLASS_LI),
  PluginIndexAmDef::static_def("hash", HASH_OPCLASS_LI),
];

/// Dispatch table aligned by index with [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len()] = [
  PluginScalarDispatch::Ptr(fn_citext_eq),
  PluginScalarDispatch::Ptr(fn_citext_ne),
  PluginScalarDispatch::Ptr(fn_citext_lt),
  PluginScalarDispatch::Ptr(fn_citext_le),
  PluginScalarDispatch::Ptr(fn_citext_gt),
  PluginScalarDispatch::Ptr(fn_citext_ge),
  PluginScalarDispatch::Ptr(fn_citext_cmp),
  PluginScalarDispatch::Ptr(fn_citext_pattern_lt),
  PluginScalarDispatch::Ptr(fn_citext_pattern_le),
  PluginScalarDispatch::Ptr(fn_citext_pattern_gt),
  PluginScalarDispatch::Ptr(fn_citext_pattern_ge),
  PluginScalarDispatch::Ptr(fn_citext_pattern_cmp),
  PluginScalarDispatch::Ptr(fn_citext_smaller),
  PluginScalarDispatch::Ptr(fn_citext_larger),
  PluginScalarDispatch::Ptr(fn_citext_like_ci),
  PluginScalarDispatch::Ptr(fn_citext_hash),
  PluginScalarDispatch::Ptr(fn_citext_hash_extended),
  PluginScalarDispatch::Ptr(fn_citext_text_alias), // citextin
  PluginScalarDispatch::Ptr(fn_citext_text_alias), // citextout
];

impl PgPlugin for CitextPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    TYPE_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    OP_LI
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    INDEX_AM_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    DISPATCH_LI.get(func_idx).copied()
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

/// Folds a string to lower case without allocating when it is already ASCII.
fn fold_ci(input: &str) -> Cow<'_, str> {
  if input.is_ascii() {
    ascii_lower(input)
  } else {
    Cow::Owned(input.chars().flat_map(char::to_lowercase).collect())
  }
}

/// Case-insensitive ordering, matching `citextcmp` with the default collation.
fn cmp_ci(left: &str, right: &str) -> Ordering {
  if left.is_ascii() && right.is_ascii() {
    left
      .bytes()
      .map(|byte| byte.to_ascii_lowercase())
      .cmp(right.bytes().map(|byte| byte.to_ascii_lowercase()))
  } else {
    left
      .chars()
      .flat_map(char::to_lowercase)
      .cmp(right.chars().flat_map(char::to_lowercase))
  }
}

/// Orders a bound `text` pair case-insensitively.
fn ci_pair(arg_li: &[Datum<'_>]) -> PluginResult<Ordering> {
  let [left, right] = args::<2>(arg_li)?;
  Ok(cmp_ci(text(left)?, text(right)?))
}

/// Bytewise ordering of the case-folded strings, matching
/// `internal_citext_pattern_cmp`.
fn cmp_pattern(arg_li: &[Datum<'_>]) -> PluginResult<Ordering> {
  let [left, right] = args::<2>(arg_li)?;
  let left = fold_ci(text(left)?);
  let right = fold_ci(text(right)?);
  Ok(left.as_bytes().cmp(right.as_bytes()))
}

fn fn_citext_eq(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(ci_pair(arg_li)? == Ordering::Equal))
}

fn fn_citext_ne(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(ci_pair(arg_li)? != Ordering::Equal))
}

fn fn_citext_lt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(ci_pair(arg_li)? == Ordering::Less))
}

fn fn_citext_le(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(ci_pair(arg_li)? != Ordering::Greater))
}

fn fn_citext_gt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(ci_pair(arg_li)? == Ordering::Greater))
}

fn fn_citext_ge(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(ci_pair(arg_li)? != Ordering::Less))
}

fn fn_citext_cmp(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Int4(cmp_ord(ci_pair(arg_li)?)))
}

fn fn_citext_pattern_lt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(cmp_pattern(arg_li)? == Ordering::Less))
}

fn fn_citext_pattern_le(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(cmp_pattern(arg_li)? != Ordering::Greater))
}

fn fn_citext_pattern_gt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(cmp_pattern(arg_li)? == Ordering::Greater))
}

fn fn_citext_pattern_ge(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Bool(cmp_pattern(arg_li)? != Ordering::Less))
}

fn fn_citext_pattern_cmp(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Int4(cmp_ord(cmp_pattern(arg_li)?)))
}

fn fn_citext_smaller(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  if ci_pair(arg_li)? == Ordering::Less {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

fn fn_citext_larger(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  if ci_pair(arg_li)? == Ordering::Greater {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

/// One `LIKE` pattern element after the escape decode.
enum LikeToken {
  /// `%` matches any run of characters.
  AnyRun,
  /// `_` matches exactly one character.
  AnyChar,
  /// A literal, already folded character.
  Literal(char),
}

/// Decodes a `LIKE` pattern, folding every literal character to lower case.
fn like_token_li(pattern: &str) -> Vec<LikeToken> {
  let mut token_li = Vec::with_capacity(pattern.len());
  let mut escaped = false;
  for ch in fold_ci(pattern).chars() {
    if escaped {
      escaped = false;
      token_li.push(LikeToken::Literal(ch));
    } else if ch == '\\' {
      escaped = true;
    } else if ch == '%' {
      token_li.push(LikeToken::AnyRun);
    } else if ch == '_' {
      token_li.push(LikeToken::AnyChar);
    } else {
      token_li.push(LikeToken::Literal(ch));
    }
  }
  if escaped {
    token_li.push(LikeToken::Literal('\\'));
  }
  token_li
}

/// Matches `subject` against a folded `LIKE` pattern, so `~~` and `~~*` both
/// match case-insensitively the way `citext` documents.
fn like_match_ci(subject: &str, pattern: &str) -> bool {
  let subject_li: Vec<char> = fold_ci(subject).chars().collect();
  let token_li = like_token_li(pattern);
  let mut subject_idx = 0_usize;
  let mut token_idx = 0_usize;
  let mut run_token: Option<usize> = None;
  let mut run_idx = 0_usize;
  while subject_idx < subject_li.len() {
    match token_li.get(token_idx) {
      Some(LikeToken::AnyRun) => {
        run_token = Some(token_idx);
        run_idx = subject_idx;
        token_idx += 1;
      }
      Some(LikeToken::AnyChar) => {
        token_idx += 1;
        subject_idx += 1;
      }
      Some(LikeToken::Literal(found)) if *found == subject_li[subject_idx] => {
        token_idx += 1;
        subject_idx += 1;
      }
      _ => {
        let Some(run) = run_token else {
          return false;
        };
        run_idx += 1;
        subject_idx = run_idx;
        token_idx = run + 1;
      }
    }
  }
  while matches!(token_li.get(token_idx), Some(LikeToken::AnyRun)) {
    token_idx += 1;
  }
  token_idx == token_li.len()
}

fn fn_citext_like_ci(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  Ok(OwnedDatum::Bool(like_match_ci(text(left)?, text(right)?)))
}

fn fn_citext_hash(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  let folded = fold_ci(text(value)?);
  Ok(OwnedDatum::Int4(ihash::hash32(folded.as_bytes()) as i32))
}

fn fn_citext_hash_extended(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value, seed] = args::<2>(arg_li)?;
  let seed = arg_i64(seed)?;
  let folded = fold_ci(text(value)?);
  Ok(OwnedDatum::Int8(
    (ihash::hash64(folded.as_bytes()).rotate_left(17) ^ (seed as u64)) as i64,
  ))
}

/// `citextin` and `citextout` are upstream `LANGUAGE internal` aliases of
/// `textin` and `textout`, so the payload passes through unchanged.
fn fn_citext_text_alias(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Text(text(value)?.to_owned().into()))
}
