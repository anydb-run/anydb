//! PostgreSQL `citext` case-insensitive text extension.

use core::cmp::Ordering;
use std::borrow::Cow;

use anydb_base::{OwnedDatum, SqlType};
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginHost, PluginIndexAmDef, PluginManifest, PluginTypeDef, Result,
  ScalarPluginFnPtr, arity_err, ascii_lower, datum_str,
};

/// PostgreSQL `citext` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct CitextPlugin;

impl PgPlugin for CitextPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("citext"),
      default_version: String::from("1.8"),
      comment: String::from("data type for case-insensitive character strings"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("citext"),
    }
  }

  fn type_li(&self) -> &'static [PluginTypeDef] {
    thread_local! {
      static LI: &'static [PluginTypeDef] = Box::leak(vec![PluginTypeDef {
      name: String::from("citext"),
      base_ty: SqlType::Text,
      case_insensitive: true,
      input_func: Some(String::from("citextin")),
      output_func: Some(String::from("citextout")),
    }].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    thread_local! {
      static LI: &'static [PluginFuncDef] = Box::leak(vec![
      plugin_fn2("citext_eq", SqlType::Bool, fn_citext_eq),
      plugin_fn2("citext_ne", SqlType::Bool, fn_citext_ne),
      plugin_fn2("citext_lt", SqlType::Bool, fn_citext_lt),
      plugin_fn2("citext_le", SqlType::Bool, fn_citext_le),
      plugin_fn2("citext_gt", SqlType::Bool, fn_citext_gt),
      plugin_fn2("citext_ge", SqlType::Bool, fn_citext_ge),
      plugin_fn2("citext_cmp", SqlType::Int4, fn_citext_cmp),
      plugin_fn2("citext_pattern_lt", SqlType::Bool, fn_pattern_lt),
      plugin_fn2("citext_pattern_le", SqlType::Bool, fn_pattern_le),
      plugin_fn2("citext_pattern_gt", SqlType::Bool, fn_pattern_gt),
      plugin_fn2("citext_pattern_ge", SqlType::Bool, fn_pattern_ge),
      plugin_fn2("citext_pattern_cmp", SqlType::Int4, fn_pattern_cmp),
      plugin_fn2("citext_smaller", SqlType::Text, fn_citext_smaller),
      plugin_fn2("citext_larger", SqlType::Text, fn_citext_larger),
      plugin_fn1("citext_hash", SqlType::Int4, fn_citext_hash),
      PluginFuncDef::scalar_fn(
        "citext_hash_extended",
        vec![SqlType::Text, SqlType::Int8],
        SqlType::Int8,
        fn_citext_hash_extended,
      ),
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn index_am_li(&self) -> &'static [PluginIndexAmDef] {
    thread_local! {
      static LI: &'static [PluginIndexAmDef] = Box::leak(vec![
      PluginIndexAmDef {
        name: String::from("btree"),
        opclass_li: vec![
          String::from("citext_ops"),
          String::from("citext_pattern_ops"),
        ],
      },
      PluginIndexAmDef {
        name: String::from("hash"),
        opclass_li: vec![String::from("citext_ops")],
      },
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }
}

fn plugin_fn1(name: &str, ret_ty: SqlType, handler: ScalarPluginFnPtr) -> PluginFuncDef {
  PluginFuncDef::scalar_fn(name, vec![SqlType::Text], ret_ty, handler)
}

fn plugin_fn2(name: &str, ret_ty: SqlType, handler: ScalarPluginFnPtr) -> PluginFuncDef {
  PluginFuncDef::scalar_fn(name, vec![SqlType::Text, SqlType::Text], ret_ty, handler)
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

fn fn_citext_eq(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_eq", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(eq_ci(datum_str(left)?, datum_str(right)?)))
}

fn fn_citext_ne(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_ne", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(!eq_ci(
    datum_str(left)?,
    datum_str(right)?,
  )))
}

fn fn_citext_lt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_lt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Less,
  ))
}

fn fn_citext_le(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_le", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) != Ordering::Greater,
  ))
}

fn fn_citext_gt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_gt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Greater,
  ))
}

fn fn_citext_ge(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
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

fn fn_citext_cmp(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_cmp", arg_li.len()));
  };
  Ok(OwnedDatum::Int4(ordering_code(cmp_ci(
    datum_str(left)?,
    datum_str(right)?,
  ))))
}

fn fn_pattern_lt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_lt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) == Ordering::Less,
  ))
}

fn fn_pattern_le(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_le", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) != Ordering::Greater,
  ))
}

fn fn_pattern_gt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_gt", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) == Ordering::Greater,
  ))
}

fn fn_pattern_ge(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_ge", arg_li.len()));
  };
  Ok(OwnedDatum::Bool(
    cmp_pattern(datum_str(left)?, datum_str(right)?) != Ordering::Less,
  ))
}

fn fn_pattern_cmp(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_pattern_cmp", arg_li.len()));
  };
  Ok(OwnedDatum::Int4(ordering_code(cmp_pattern(
    datum_str(left)?,
    datum_str(right)?,
  ))))
}

fn fn_citext_smaller(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_smaller", arg_li.len()));
  };
  if cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Less {
    Ok(left.clone())
  } else {
    Ok(right.clone())
  }
}

fn fn_citext_larger(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("citext_larger", arg_li.len()));
  };
  if cmp_ci(datum_str(left)?, datum_str(right)?) == Ordering::Greater {
    Ok(left.clone())
  } else {
    Ok(right.clone())
  }
}

fn fn_citext_hash(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("citext_hash", arg_li.len()));
  };
  let folded = fold_ci(datum_str(value)?);
  Ok(OwnedDatum::Int4(ihash::hash32(folded.as_bytes()) as i32))
}

fn fn_citext_hash_extended(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let [value, seed] = arg_li else {
    return Err(arity_err("citext_hash_extended", arg_li.len()));
  };
  let seed = match seed {
    OwnedDatum::Int8(value) => *value,
    OwnedDatum::Int4(value) => i64::from(*value),
    _ => 0,
  };
  let folded = fold_ci(datum_str(value)?);
  let hash = ihash::hash64(folded.as_bytes()).rotate_left(17) ^ (seed as u64);
  Ok(OwnedDatum::Int8(hash as i64))
}
