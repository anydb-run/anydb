//! PostgreSQL `citext` case-insensitive text extension.

use core::{cmp::Ordering, marker::PhantomData};
use std::borrow::Cow;

use anydb_plugin_core::{arity_err, ascii_lower, datum_str};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginIndexAmDef,
  PluginManifest, PluginResult, PluginScalarDispatch, PluginSetBuf, PluginTypeDef,
  ScalarPluginFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use crate::dispatch::{GenericScalarFnPtr, invoke_scalar_by_table, scalar_dispatch_ptr};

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

struct CitextTable<H: ?Sized>(PhantomData<fn(&mut H)>);

impl<H: PluginHost + ?Sized> CitextTable<H> {
  const PTR_LI: [GenericScalarFnPtr<H>; CITEXT_FUNC_LI.len()] = [
    fn_citext_eq::<H>,
    fn_citext_ne::<H>,
    fn_citext_lt::<H>,
    fn_citext_le::<H>,
    fn_citext_gt::<H>,
    fn_citext_ge::<H>,
    fn_citext_cmp::<H>,
    fn_pattern_lt::<H>,
    fn_pattern_le::<H>,
    fn_pattern_gt::<H>,
    fn_pattern_ge::<H>,
    fn_pattern_cmp::<H>,
    fn_citext_smaller::<H>,
    fn_citext_larger::<H>,
    fn_citext_hash::<H>,
    fn_citext_hash_extended::<H>,
  ];
}

const CITEXT_DYN_PTR_LI: [ScalarPluginFnPtr; CITEXT_FUNC_LI.len()] = [
  |a, h| fn_citext_eq(a, h),
  |a, h| fn_citext_ne(a, h),
  |a, h| fn_citext_lt(a, h),
  |a, h| fn_citext_le(a, h),
  |a, h| fn_citext_gt(a, h),
  |a, h| fn_citext_ge(a, h),
  |a, h| fn_citext_cmp(a, h),
  |a, h| fn_pattern_lt(a, h),
  |a, h| fn_pattern_le(a, h),
  |a, h| fn_pattern_gt(a, h),
  |a, h| fn_pattern_ge(a, h),
  |a, h| fn_pattern_cmp(a, h),
  |a, h| fn_citext_smaller(a, h),
  |a, h| fn_citext_larger(a, h),
  |a, h| fn_citext_hash(a, h),
  |a, h| fn_citext_hash_extended(a, h),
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
    scalar_dispatch_ptr(&CITEXT_DYN_PTR_LI, func_idx)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    invoke_scalar_by_table(
      CITEXT_FUNC_LI,
      &CitextTable::<H>::PTR_LI,
      name,
      arg_li,
      host,
    )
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

fn fn_citext_eq<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_eq", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(eq_ci(datum_str(left)?, datum_str(right)?)))
}

fn fn_citext_ne<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_ne", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(!eq_ci(
    datum_str(left)?,
    datum_str(right)?,
  )))
}

fn fn_citext_lt<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_lt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Less,
  ))
}

fn fn_citext_le<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_le", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) != Ordering::Greater,
  ))
}

fn fn_citext_gt<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_gt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Greater,
  ))
}

fn fn_citext_ge<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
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

fn fn_citext_cmp<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_cmp", arg_li.len()));
  };
  Ok(OwnedDatum::Int4(ordering_code(cmp_ci(
    datum_str(left)?,
    datum_str(right)?,
  ))))
}

fn fn_pattern_lt<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_lt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) == Ordering::Less,
  ))
}

fn fn_pattern_le<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_le", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) != Ordering::Greater,
  ))
}

fn fn_pattern_gt<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_gt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) == Ordering::Greater,
  ))
}

fn fn_pattern_ge<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_ge", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) != Ordering::Less,
  ))
}

fn fn_pattern_cmp<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_cmp", arg_li.len()));
  };
  Ok(OwnedDatum::Int4(ordering_code(cmp_pattern(
    datum_str(left)?,
    datum_str(right)?,
  ))))
}

fn fn_citext_smaller<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_smaller", arg_li.len()));
  };
  if cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Less {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

fn fn_citext_larger<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_larger", arg_li.len()));
  };
  if cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Greater {
    Ok(left.to_owned())
  } else {
    Ok(right.to_owned())
  }
}

fn fn_citext_hash<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("citext_hash", arg_li.len()));
  };
  let folded = fold_ci(datum_str(value)?);
  Ok(OwnedDatum::Int4(ihash::hash32(folded.as_bytes()) as i32))
}

fn fn_citext_hash_extended<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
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
