//! PostgreSQL `citext` case-insensitive text extension.

use core::cmp::Ordering;
use std::borrow::Cow;

use anydb_plugin_core::{arity_err, ascii_lower, datum_str};
use anydb_spi_plugin::{
  PgPlugin,
  PluginErr,
  PluginHost,
  PluginIndexAmDef,
  PluginManifest,
  PluginScalarDispatch,
  PluginTypeDef,
  PluginResult,
  ScalarPluginFnPtr,
  PluginFuncDef as SpiPluginFuncDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

/// PostgreSQL `citext` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct CitextPlugin;

const CITEXT_MANIFEST: PluginManifest = PluginManifest {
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

const CITEXT_TYPE_LI: &[PluginTypeDef] = &[PluginTypeDef::static_def(
  "citext",
  SqlType::Text,
  true,
  Some("citextin"),
  Some("citextout"),
)];

const CITEXT_FUNC_LI: &[SpiPluginFuncDef] = &[
  plugin_fn2("citext_eq", SqlType::Bool),
  plugin_fn2("citext_ne", SqlType::Bool),
  plugin_fn2("citext_lt", SqlType::Bool),
  plugin_fn2("citext_le", SqlType::Bool),
  plugin_fn2("citext_gt", SqlType::Bool),
  plugin_fn2("citext_ge", SqlType::Bool),
  plugin_fn2("citext_cmp", SqlType::Int4),
  plugin_fn2("citext_pattern_lt", SqlType::Bool),
  plugin_fn2("citext_pattern_le", SqlType::Bool),
  plugin_fn2("citext_pattern_gt", SqlType::Bool),
  plugin_fn2("citext_pattern_ge", SqlType::Bool),
  plugin_fn2("citext_pattern_cmp", SqlType::Int4),
  plugin_fn2("citext_smaller", SqlType::Text),
  plugin_fn2("citext_larger", SqlType::Text),
  plugin_fn1("citext_hash", SqlType::Int4),
  SpiPluginFuncDef::static_scalar(
    "citext_hash_extended",
    &[SqlType::Text, SqlType::Int8],
    SqlType::Int8,
  ),
];

const CITEXT_BTREE: &[Cow<'static, str>] = &[
  Cow::Borrowed("citext_ops"),
  Cow::Borrowed("citext_pattern_ops"),
];
const CITEXT_HASH: &[Cow<'static, str>] = &[Cow::Borrowed("citext_ops")];
const CITEXT_INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("btree", CITEXT_BTREE),
  PluginIndexAmDef::static_def("hash", CITEXT_HASH),
];

const CITEXT_PTR_LI: [ScalarPluginFnPtr; CITEXT_FUNC_LI.len()] = [
  fn_citext_eq,
  fn_citext_ne,
  fn_citext_lt,
  fn_citext_le,
  fn_citext_gt,
  fn_citext_ge,
  fn_citext_cmp,
  fn_pattern_lt,
  fn_pattern_le,
  fn_pattern_gt,
  fn_pattern_ge,
  fn_pattern_cmp,
  fn_citext_smaller,
  fn_citext_larger,
  fn_citext_hash,
  fn_citext_hash_extended,
];

impl PgPlugin for CitextPlugin {
  fn manifest(&self) -> &PluginManifest {
    &CITEXT_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    CITEXT_FUNC_LI
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    CITEXT_TYPE_LI
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    CITEXT_INDEX_AM_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    CITEXT_PTR_LI
      .get(func_idx)
      .copied()
      .map(PluginScalarDispatch::Ptr)
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    match ascii_lower(name).as_ref() {
      "citext_eq" => fn_citext_eq(arg_li, host),
      "citext_ne" => fn_citext_ne(arg_li, host),
      "citext_lt" => fn_citext_lt(arg_li, host),
      "citext_le" => fn_citext_le(arg_li, host),
      "citext_gt" => fn_citext_gt(arg_li, host),
      "citext_ge" => fn_citext_ge(arg_li, host),
      "citext_cmp" => fn_citext_cmp(arg_li, host),
      "citext_pattern_lt" => fn_pattern_lt(arg_li, host),
      "citext_pattern_le" => fn_pattern_le(arg_li, host),
      "citext_pattern_gt" => fn_pattern_gt(arg_li, host),
      "citext_pattern_ge" => fn_pattern_ge(arg_li, host),
      "citext_pattern_cmp" => fn_pattern_cmp(arg_li, host),
      "citext_smaller" => fn_citext_smaller(arg_li, host),
      "citext_larger" => fn_citext_larger(arg_li, host),
      "citext_hash" => fn_citext_hash(arg_li, host),
      "citext_hash_extended" => fn_citext_hash_extended(arg_li, host),
      _ => Err(PluginErr::NotFound(name.into())),
    }
  }

  fn invoke_set(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    Err(PluginErr::NotFound(name.into()))
  }
}

const fn plugin_fn1(name: &'static str, ret_ty: SqlType) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Text], ret_ty)
}

const fn plugin_fn2(name: &'static str, ret_ty: SqlType) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Text, SqlType::Text], ret_ty)
}

/// Folds an ASCII string without allocating when it is already lower case.
fn fold_ci(input: &str) -> Cow<'_, str> {
  if input.is_ascii() {
    ascii_lower(input)
  } else {
    Cow::Owned(input.chars().flat_map(char::to_lowercase).collect())
  }
}

/// Case-insensitive ordering with an ASCII fast path.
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

fn eq_ci(left: &str, right: &str) -> bool {
  if left.is_ascii() && right.is_ascii() {
    left.eq_ignore_ascii_case(right)
  } else {
    cmp_ci(left, right) == Ordering::Equal
  }
}

/// Bytewise ordering of the case-folded strings, matching `citext_pattern_ops`.
fn cmp_pattern(left: &str, right: &str) -> Ordering {
  let left = fold_ci(left);
  let right = fold_ci(right);
  left.as_bytes().cmp(right.as_bytes())
}

fn fn_citext_eq(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_eq", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(eq_ci(datum_str(left)?, datum_str(right)?)))
}

fn fn_citext_ne(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_ne", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(!eq_ci(
    datum_str(left)?,
    datum_str(right)?,
  )))
}

fn fn_citext_lt(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_lt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Less,
  ))
}

fn fn_citext_le(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_le", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) != Ordering::Greater,
  ))
}

fn fn_citext_gt(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_gt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Greater,
  ))
}

fn fn_citext_ge(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_ge", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) != Ordering::Less,
  ))
}

fn ordering_code(ordering: Ordering) -> i32 {
  match ordering {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }
}

fn fn_citext_cmp(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_cmp", arg_li.len()));
  };
  Ok(OwnedDatum::Int4(ordering_code(cmp_ci(
    datum_str(left)?,
    datum_str(right)?,
  ))))
}

fn fn_pattern_lt(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_lt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) == Ordering::Less,
  ))
}

fn fn_pattern_le(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_le", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) != Ordering::Greater,
  ))
}

fn fn_pattern_gt(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_gt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) == Ordering::Greater,
  ))
}

fn fn_pattern_ge(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_ge", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) != Ordering::Less,
  ))
}

fn fn_pattern_cmp(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_cmp", arg_li.len()));
  };
  Ok(OwnedDatum::Int4(ordering_code(cmp_pattern(
    datum_str(left)?,
    datum_str(right)?,
  ))))
}

fn fn_citext_smaller(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_smaller", arg_li.len()));
  };
  if cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Less {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

fn fn_citext_larger(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_larger", arg_li.len()));
  };
  if cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Greater {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

fn fn_citext_hash(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("citext_hash", arg_li.len()));
  };
  let folded = fold_ci(datum_str(value)?);
  Ok(OwnedDatum::Int4(ihash::hash32(folded.as_bytes()) as i32))
}

fn fn_citext_hash_extended(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let [value, seed] = arg_li else {
    return Err(arity_err("citext_hash_extended", arg_li.len()));
  };
  let seed = match seed {
    Datum::Int8(value) => *value,
    Datum::Int4(value) => i64::from(*value),
    _ => 0,
  };
  let folded = fold_ci(datum_str(value)?);
  let hash = ihash::hash64(folded.as_bytes()).rotate_left(17) ^ (seed as u64);
  Ok(OwnedDatum::Int8(hash as i64))
}
