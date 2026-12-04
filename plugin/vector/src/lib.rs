//! Built-in PostgreSQL `vector` (`pgvector`) extension for `anydb`.

use std::borrow::Cow;

use anydb_base::{OwnedDatum, SQLSTATE_DATA_EXCEPTION, SQLSTATE_INVALID_PARAMETER_VALUE, SqlType};
use anydb_plugin_spi::{
  PgPlugin, PluginCallCtx, PluginFuncDef, PluginIndexAmDef, PluginManifest, PluginOpDef,
  PluginTypeDef, Result, plugin_err,
};

/// PostgreSQL `vector` (`pgvector`) built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgVectorPlugin;

impl PgPlugin for PgVectorPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("vector"),
      default_version: String::from("0.8.0"),
      comment: String::from("vector data type and ivfflat and hnsw access methods"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: Some("pgvector"),
    }
  }

  fn type_li(&self) -> Vec<PluginTypeDef> {
    vec![
      PluginTypeDef {
        name: String::from("vector"),
        base_ty: SqlType::Vector,
        case_insensitive: false,
        input_func: Some(String::from("vector_in")),
        output_func: Some(String::from("vector_out")),
      },
      PluginTypeDef {
        name: String::from("halfvec"),
        base_ty: SqlType::Vector,
        case_insensitive: false,
        input_func: Some(String::from("halfvec_in")),
        output_func: Some(String::from("halfvec_out")),
      },
    ]
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn(
        "l2_distance",
        vec![SqlType::Vector, SqlType::Vector],
        SqlType::Float8,
        fn_l2_distance,
      ),
      PluginFuncDef::scalar_fn(
        "cosine_distance",
        vec![SqlType::Vector, SqlType::Vector],
        SqlType::Float8,
        fn_cosine_distance,
      ),
      PluginFuncDef::scalar_fn(
        "inner_product",
        vec![SqlType::Vector, SqlType::Vector],
        SqlType::Float8,
        fn_inner_product,
      ),
      PluginFuncDef::scalar_fn(
        "vector_neg_inner_product",
        vec![SqlType::Vector, SqlType::Vector],
        SqlType::Float8,
        fn_neg_inner_product,
      ),
      PluginFuncDef::scalar_fn(
        "l1_distance",
        vec![SqlType::Vector, SqlType::Vector],
        SqlType::Float8,
        fn_l1_distance,
      ),
      PluginFuncDef::scalar_fn(
        "vector_dims",
        vec![SqlType::Vector],
        SqlType::Int4,
        fn_vector_dims,
      ),
      PluginFuncDef::scalar_fn(
        "vector_norm",
        vec![SqlType::Vector],
        SqlType::Float8,
        fn_vector_norm,
      ),
      PluginFuncDef::scalar_fn(
        "l2_normalize",
        vec![SqlType::Vector],
        SqlType::Vector,
        fn_l2_normalize,
      ),
      PluginFuncDef::scalar_fn(
        "subvector",
        vec![SqlType::Vector, SqlType::Int4, SqlType::Int4],
        SqlType::Vector,
        fn_subvector,
      ),
      PluginFuncDef::scalar_fn(
        "binary_quantize",
        vec![SqlType::Vector],
        SqlType::Text,
        fn_binary_quantize,
      ),
    ]
  }

  fn op_li(&self) -> Vec<PluginOpDef> {
    vec![
      vec_op("<->", "l2_distance"),
      vec_op("<=>", "cosine_distance"),
      vec_op("<#>", "vector_neg_inner_product"),
      vec_op("<+>", "l1_distance"),
    ]
  }

  fn index_am_li(&self) -> Vec<PluginIndexAmDef> {
    vec![
      PluginIndexAmDef {
        name: String::from("hnsw"),
        opclass_li: vec![
          String::from("vector_l2_ops"),
          String::from("vector_cosine_ops"),
          String::from("vector_ip_ops"),
          String::from("halfvec_l2_ops"),
          String::from("halfvec_cosine_ops"),
          String::from("halfvec_ip_ops"),
        ],
      },
      PluginIndexAmDef {
        name: String::from("ivfflat"),
        opclass_li: vec![
          String::from("vector_l2_ops"),
          String::from("vector_cosine_ops"),
          String::from("vector_ip_ops"),
        ],
      },
    ]
  }
}

fn vec_op(symbol: &str, func_name: &str) -> PluginOpDef {
  PluginOpDef {
    symbol: symbol.to_owned(),
    left_ty: Some(SqlType::Vector),
    right_ty: SqlType::Vector,
    ret_ty: SqlType::Float8,
    func_name: func_name.to_owned(),
  }
}

fn parse_vec_text(raw: &str) -> Result<Vec<f32>> {
  let trimmed = raw.trim();
  let inner = trimmed
    .strip_prefix('[')
    .and_then(|s| s.strip_suffix(']'))
    .ok_or_else(|| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid vector syntax"))?
    .trim();
  if inner.is_empty() {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "vector must have at least 1 dimension",
    ));
  }
  inner
    .split(',')
    .map(|part| {
      part
        .trim()
        .parse::<f32>()
        .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid vector element"))
    })
    .collect()
}

fn datum_vec(datum: &OwnedDatum) -> Result<Cow<'_, [f32]>> {
  match datum {
    OwnedDatum::Vector(v) => Ok(Cow::Borrowed(v.as_slice())),
    OwnedDatum::Text(s) => Ok(Cow::Owned(parse_vec_text(s.as_str())?)),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected vector argument",
    )),
  }
}

fn check_same_dims(a: &[f32], b: &[f32]) -> Result<()> {
  if a.len() != b.len() {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      format!("different vector dimensions {} and {}", a.len(), b.len()),
    ));
  }
  Ok(())
}

fn fn_l2_distance(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let b = datum_vec(&args[1])?;
  check_same_dims(&a, &b)?;
  let sum_sq: f64 = a
    .iter()
    .zip(b.iter())
    .map(|(&x, &y)| {
      let d = f64::from(x) - f64::from(y);
      d * d
    })
    .sum();
  Ok(OwnedDatum::Float8(sum_sq.sqrt()))
}

fn fn_cosine_distance(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let b = datum_vec(&args[1])?;
  check_same_dims(&a, &b)?;
  let (mut dot, mut na, mut nb) = (0.0_f64, 0.0_f64, 0.0_f64);
  for (&x, &y) in a.iter().zip(b.iter()) {
    let fx = f64::from(x);
    let fy = f64::from(y);
    dot += fx * fy;
    na += fx * fx;
    nb += fy * fy;
  }
  let denom = (na * nb).sqrt();
  let dist = if denom == 0.0 {
    f64::NAN
  } else {
    1.0 - (dot / denom).clamp(-1.0, 1.0)
  };
  Ok(OwnedDatum::Float8(dist))
}

fn fn_inner_product(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let b = datum_vec(&args[1])?;
  check_same_dims(&a, &b)?;
  let dot: f64 = a
    .iter()
    .zip(b.iter())
    .map(|(&x, &y)| f64::from(x) * f64::from(y))
    .sum();
  Ok(OwnedDatum::Float8(dot))
}

fn fn_neg_inner_product(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let OwnedDatum::Float8(dot) = fn_inner_product(args, _ctx)? else {
    unreachable!()
  };
  Ok(OwnedDatum::Float8(-dot))
}

fn fn_l1_distance(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let b = datum_vec(&args[1])?;
  check_same_dims(&a, &b)?;
  let sum: f64 = a
    .iter()
    .zip(b.iter())
    .map(|(&x, &y)| (f64::from(x) - f64::from(y)).abs())
    .sum();
  Ok(OwnedDatum::Float8(sum))
}

fn fn_vector_dims(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let dims = i32::try_from(a.len())
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "vector dimensions overflow"))?;
  Ok(OwnedDatum::Int4(dims))
}

fn fn_vector_norm(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let norm_sq: f64 = a.iter().map(|&x| f64::from(x) * f64::from(x)).sum();
  Ok(OwnedDatum::Float8(norm_sq.sqrt()))
}

fn fn_l2_normalize(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let norm: f64 = a
    .iter()
    .map(|&x| f64::from(x) * f64::from(x))
    .sum::<f64>()
    .sqrt();
  if norm == 0.0 {
    return Ok(OwnedDatum::Vector(a.into_owned()));
  }
  let out: Vec<f32> = a.iter().map(|&x| (f64::from(x) / norm) as f32).collect();
  Ok(OwnedDatum::Vector(out))
}

fn fn_subvector(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let start_1 = match args[1] {
    OwnedDatum::Int4(v) => v,
    OwnedDatum::Int8(v) => i32::try_from(v).unwrap_or(-1),
    _ => -1,
  };
  let count = match args[2] {
    OwnedDatum::Int4(v) => v,
    OwnedDatum::Int8(v) => i32::try_from(v).unwrap_or(-1),
    _ => -1,
  };
  if start_1 < 1 || count < 1 {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "subvector start and count must be positive",
    ));
  }
  let start = (start_1 - 1) as usize;
  let end = start.saturating_add(count as usize);
  if end > a.len() {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "subvector slice out of bounds",
    ));
  }
  Ok(OwnedDatum::Vector(a[start..end].to_vec()))
}

fn fn_binary_quantize(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_vec(&args[0])?;
  let mut bits = String::with_capacity(a.len());
  for &v in a.iter() {
    bits.push(if v > 0.0 { '1' } else { '0' });
  }
  Ok(OwnedDatum::Text(bits.into()))
}

#[cfg(test)]
mod tests {
  use std::rc::Rc;

  use anydb_plugin_spi::{LocalPluginCallCtx, PluginRegistry};

  use super::*;

  #[test]
  fn vector_functions_and_hnsw_index_am() {
    let mut reg = PluginRegistry::new();
    reg.register_builtin(Rc::new(PgVectorPlugin));
    reg
      .install_builtin("vector", None, None, false, false)
      .unwrap();
    assert!(reg.has_index_am("hnsw"));
    assert!(
      reg
        .index_am("hnsw")
        .unwrap()
        .opclass_li
        .iter()
        .any(|op| op == "vector_cosine_ops")
    );

    let mut ctx = LocalPluginCallCtx::default();
    let dist = reg
      .resolve_func("l2_distance", 2)
      .unwrap()
      .eval_scalar(
        &[
          OwnedDatum::Vector(vec![0.0, 0.0]),
          OwnedDatum::Vector(vec![3.0, 4.0]),
        ],
        &mut ctx,
      )
      .unwrap();
    assert_eq!(dist, OwnedDatum::Float8(5.0));

    let dims = reg
      .resolve_func("vector_dims", 1)
      .unwrap()
      .eval_scalar(&[OwnedDatum::Vector(vec![1.0, 2.0, 3.0])], &mut ctx)
      .unwrap();
    assert_eq!(dims, OwnedDatum::Int4(3));
  }
}
