//! Built-in PostgreSQL `vector` (`pgvector`) extension for `anydb`.
//!
//! Every distance kernel delegates to [`anydb_tuple::VectorFloat32Ref`] so the
//! plugin agrees bit-for-bit with TiKV coprocessor pushdown and the expression
//! layer: accumulation happens in `f32`, the final root/projection widens to
//! `f64`. Inputs are validated against pgvector's limits (1..=16000 finite
//! dimensions) before a kernel runs, and text literals follow pgvector's
//! `[1, 2, 3]` syntax.

use std::borrow::Cow;

use anydb_base::{
  OwnedDatum, SQLSTATE_DATA_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SqlType,
};
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginGucDef, PluginHost, PluginIndexAmDef, PluginManifest, PluginOpDef,
  PluginSpec, PluginTypeDef, Result, arity_err, plugin_err,
};
use anydb_tuple::{Error, VectorFloat32Ref};

/// Minimum accepted element count; pgvector rejects empty vectors.
const MIN_DIM: usize = 1;
/// Maximum accepted element count, matching pgvector's `vector` limit.
const MAX_DIM: usize = 16_000;

/// Borrowed or freshly parsed vector elements.
type VecCow<'a> = Cow<'a, [f32]>;
/// A pair of validated vector operands.
type VecPair<'a> = (VecCow<'a>, VecCow<'a>);

/// PostgreSQL `vector` (`pgvector`) built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgVectorPlugin;

impl PgPlugin for PgVectorPlugin {
  fn spec(&self) -> PluginSpec {
    let manifest = PluginManifest {
      name: String::from("vector"),
      default_version: String::from("0.8.0"),
      comment: String::from("vector data type and ivfflat and hnsw access methods"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("pgvector"),
    };
    let type_li = {
      const LI: &[PluginTypeDef] = &[
        PluginTypeDef::static_def(
          "vector",
          SqlType::Vector,
          false,
          Some("vector_in"),
          Some("vector_out"),
        ),
        PluginTypeDef::static_def(
          "halfvec",
          SqlType::Vector,
          false,
          Some("halfvec_in"),
          Some("halfvec_out"),
        ),
      ];
      LI.to_vec()
    };

    let func_li = {
      const LI: &[PluginFuncDef] = &[
        PluginFuncDef::static_scalar(
          "l2_distance",
          &[SqlType::Vector, SqlType::Vector],
          SqlType::Float8,
          fn_l2_distance,
        ),
        PluginFuncDef::static_scalar(
          "cosine_distance",
          &[SqlType::Vector, SqlType::Vector],
          SqlType::Float8,
          fn_cosine_distance,
        ),
        PluginFuncDef::static_scalar(
          "inner_product",
          &[SqlType::Vector, SqlType::Vector],
          SqlType::Float8,
          fn_inner_product,
        ),
        PluginFuncDef::static_scalar(
          "vector_negative_inner_product",
          &[SqlType::Vector, SqlType::Vector],
          SqlType::Float8,
          fn_negative_inner_product,
        ),
        PluginFuncDef::static_scalar(
          "l1_distance",
          &[SqlType::Vector, SqlType::Vector],
          SqlType::Float8,
          fn_l1_distance,
        ),
        PluginFuncDef::static_scalar(
          "vector_dims",
          &[SqlType::Vector],
          SqlType::Int4,
          fn_vector_dim,
        ),
        PluginFuncDef::static_scalar(
          "vector_norm",
          &[SqlType::Vector],
          SqlType::Float8,
          fn_vector_norm,
        ),
        PluginFuncDef::static_scalar(
          "l2_normalize",
          &[SqlType::Vector],
          SqlType::Vector,
          fn_l2_normalize,
        ),
        PluginFuncDef::static_scalar(
          "subvector",
          &[SqlType::Vector, SqlType::Int4, SqlType::Int4],
          SqlType::Vector,
          fn_subvector,
        ),
        PluginFuncDef::static_scalar(
          "binary_quantize",
          &[SqlType::Vector],
          SqlType::Text,
          fn_binary_quantize,
        ),
      ];
      LI.to_vec()
    };

    let op_li = {
      const LI: &[PluginOpDef] = &[
        vec_op("<->", "l2_distance"),
        vec_op("<=>", "cosine_distance"),
        vec_op("<#>", "vector_negative_inner_product"),
        vec_op("<+>", "l1_distance"),
      ];
      LI.to_vec()
    };

    let guc_li = {
      const LI: &[PluginGucDef] = &[
        PluginGucDef::static_def(
          "hnsw.ef_search",
          "40",
          "Sets the size of the dynamic candidate list for search.",
        ),
        PluginGucDef::static_def(
          "hnsw.iterative_scan",
          "off",
          "Sets the mode for iterative scans.",
        ),
        PluginGucDef::static_def(
          "hnsw.max_scan_tuples",
          "20000",
          "Sets the maximum number of tuples to scan for iterative scans.",
        ),
        PluginGucDef::static_def(
          "hnsw.scan_mem_multiplier",
          "1",
          "Sets the multiplier for the scanned tuples in iterative scans.",
        ),
        PluginGucDef::static_def(
          "ivfflat.probes",
          "1",
          "Sets the number of probes for search.",
        ),
        PluginGucDef::static_def(
          "ivfflat.iterative_scan",
          "off",
          "Sets the mode for iterative scans.",
        ),
        PluginGucDef::static_def(
          "ivfflat.max_probes",
          "32768",
          "Sets the maximum number of probes for iterative scans.",
        ),
      ];
      LI.to_vec()
    };

    let index_am_li = {
      const HNSW: &[Cow<'static, str>] = &[
        Cow::Borrowed("vector_l2_ops"),
        Cow::Borrowed("vector_cosine_ops"),
        Cow::Borrowed("vector_ip_ops"),
        Cow::Borrowed("vector_l1_ops"),
        Cow::Borrowed("halfvec_l2_ops"),
        Cow::Borrowed("halfvec_cosine_ops"),
        Cow::Borrowed("halfvec_ip_ops"),
        Cow::Borrowed("halfvec_l1_ops"),
      ];
      const IVFFLAT: &[Cow<'static, str>] = &[
        Cow::Borrowed("vector_l2_ops"),
        Cow::Borrowed("vector_cosine_ops"),
        Cow::Borrowed("vector_ip_ops"),
        Cow::Borrowed("halfvec_l2_ops"),
        Cow::Borrowed("halfvec_cosine_ops"),
        Cow::Borrowed("halfvec_ip_ops"),
      ];
      const LI: &[PluginIndexAmDef] = &[
        PluginIndexAmDef::static_def("hnsw", HNSW),
        PluginIndexAmDef::static_def("ivfflat", IVFFLAT),
      ];
      LI.to_vec()
    };

    PluginSpec::new(manifest)
      .with_type_li(type_li)
      .with_func_li(func_li)
      .with_op_li(op_li)
      .with_guc_li(guc_li)
      .with_index_am_li(index_am_li)
  }
}

const fn vec_op(symbol: &'static str, func_name: &'static str) -> PluginOpDef {
  PluginOpDef::static_binary(
    symbol,
    Some(SqlType::Vector),
    SqlType::Vector,
    SqlType::Float8,
    func_name,
  )
}

/// C `isspace` predicate (including the vertical tab) used by pgvector's parser.
fn is_ascii_space(character: char) -> bool {
  character.is_ascii_whitespace() || character == '\u{b}'
}

fn invalid_text(raw: &str) -> anydb_plugin_spi::PluginErr {
  plugin_err(
    SQLSTATE_INVALID_TEXT_REPRESENTATION,
    format!("invalid input syntax for type vector: \"{raw}\""),
  )
}

fn min_dim_err() -> anydb_plugin_spi::PluginErr {
  plugin_err(
    SQLSTATE_DATA_EXCEPTION,
    "vector must have at least 1 dimension",
  )
}

fn max_dim_err() -> anydb_plugin_spi::PluginErr {
  plugin_err(
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    format!("vector cannot have more than {MAX_DIM} dimensions"),
  )
}

fn not_finite_err(value: f32) -> anydb_plugin_spi::PluginErr {
  if value.is_nan() {
    plugin_err(SQLSTATE_DATA_EXCEPTION, "NaN not allowed in vector")
  } else {
    plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "infinite value not allowed in vector",
    )
  }
}

fn tuple_err(error: anydb_tuple::Error) -> anydb_plugin_spi::PluginErr {
  let sqlstate = match error {
    Error::LittleEndianOnly => SQLSTATE_FEATURE_NOT_SUPPORTED,
    _ => SQLSTATE_DATA_EXCEPTION,
  };
  plugin_err(sqlstate, error.to_string())
}

/// Validates dimension bounds and element finiteness for handlers that do not
/// borrow the vector through [`VectorFloat32Ref`].
fn check_vec(value: &[f32]) -> Result<()> {
  if value.len() < MIN_DIM {
    return Err(min_dim_err());
  }
  if value.len() > MAX_DIM {
    return Err(max_dim_err());
  }
  for &element in value {
    if !element.is_finite() {
      return Err(not_finite_err(element));
    }
  }
  Ok(())
}

/// Parses pgvector's `[1.0, 2.5, -3]` text form in a single pass.
fn parse_vec_text(raw: &str) -> Result<Vec<f32>> {
  let trimmed = raw.trim_matches(is_ascii_space);
  let inner = trimmed
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
    .ok_or_else(|| invalid_text(raw))?;
  if inner.trim_matches(is_ascii_space).is_empty() {
    return Err(min_dim_err());
  }
  // Pre-size from the literal length, bounded by the pgvector dimension limit.
  let mut value_li = Vec::with_capacity((inner.len() / 2 + 1).min(MAX_DIM));
  for token in inner.split(',') {
    let token = token.trim_matches(is_ascii_space);
    let element: f32 = token.parse().map_err(|_| invalid_text(raw))?;
    if !element.is_finite() {
      return Err(not_finite_err(element));
    }
    if value_li.len() == MAX_DIM {
      return Err(max_dim_err());
    }
    value_li.push(if element == 0.0 { 0.0 } else { element });
  }
  Ok(value_li)
}

fn datum_vec(datum: &OwnedDatum) -> Result<VecCow<'_>> {
  let value = datum_vec_inner(datum)?;
  check_vec(&value)?;
  Ok(value)
}

/// Borrows a vector for distance kernels, enforcing the pgvector length bounds
/// in O(1) so `VectorFloat32Ref::from_f32` remains the single element scan.
fn datum_vec_kernel(datum: &OwnedDatum) -> Result<VecCow<'_>> {
  let value = datum_vec_inner(datum)?;
  if value.len() < MIN_DIM {
    return Err(min_dim_err());
  }
  if value.len() > MAX_DIM {
    return Err(max_dim_err());
  }
  Ok(value)
}

fn datum_vec_inner(datum: &OwnedDatum) -> Result<VecCow<'_>> {
  match datum {
    OwnedDatum::Vector(value) => Ok(Cow::Borrowed(value.as_slice())),
    OwnedDatum::Text(text) => Ok(Cow::Owned(parse_vec_text(text.as_str())?)),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected vector argument",
    )),
  }
}

fn vector_pair<'a>(arg_li: &'a [OwnedDatum], name: &str) -> Result<VecPair<'a>> {
  let [left, right] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  Ok((datum_vec_kernel(left)?, datum_vec_kernel(right)?))
}

fn check_same_dim(left: &[f32], right: &[f32]) -> Result<()> {
  if left.len() != right.len() {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      format!(
        "different vector dimensions {} and {}",
        left.len(),
        right.len()
      ),
    ));
  }
  Ok(())
}

fn to_ref(value: &[f32]) -> Result<VectorFloat32Ref<'_>> {
  VectorFloat32Ref::from_f32(value).map_err(tuple_err)
}

fn fn_l2_distance(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let (left, right) = vector_pair(arg_li, "l2_distance")?;
  check_same_dim(&left, &right)?;
  let distance = to_ref(&left)?
    .l2_distance(to_ref(&right)?)
    .map_err(tuple_err)?;
  Ok(OwnedDatum::Float8(distance))
}

fn fn_cosine_distance(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let (left, right) = vector_pair(arg_li, "cosine_distance")?;
  check_same_dim(&left, &right)?;
  let distance = to_ref(&left)?
    .cosine_distance(to_ref(&right)?)
    .map_err(tuple_err)?;
  Ok(OwnedDatum::Float8(distance))
}

fn fn_inner_product(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let (left, right) = vector_pair(arg_li, "inner_product")?;
  check_same_dim(&left, &right)?;
  let product = to_ref(&left)?
    .inner_product(to_ref(&right)?)
    .map_err(tuple_err)?;
  Ok(OwnedDatum::Float8(product))
}

fn fn_negative_inner_product(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let (left, right) = vector_pair(arg_li, "vector_negative_inner_product")?;
  check_same_dim(&left, &right)?;
  let product = to_ref(&left)?
    .negative_inner_product(to_ref(&right)?)
    .map_err(tuple_err)?;
  Ok(OwnedDatum::Float8(product))
}

fn fn_l1_distance(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let (left, right) = vector_pair(arg_li, "l1_distance")?;
  check_same_dim(&left, &right)?;
  let distance = to_ref(&left)?
    .l1_distance(to_ref(&right)?)
    .map_err(tuple_err)?;
  Ok(OwnedDatum::Float8(distance))
}

fn fn_vector_dim(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("vector_dims", arg_li.len()));
  };
  let value = datum_vec(value)?;
  let dim = i32::try_from(value.len())
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "vector dimensions overflow"))?;
  Ok(OwnedDatum::Int4(dim))
}

fn fn_vector_norm(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("vector_norm", arg_li.len()));
  };
  let value = datum_vec_kernel(value)?;
  Ok(OwnedDatum::Float8(to_ref(&value)?.l2_norm()))
}

fn fn_l2_normalize(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("l2_normalize", arg_li.len()));
  };
  let value = datum_vec_kernel(value)?;
  let norm = to_ref(&value)?.l2_norm();
  if norm == 0.0 {
    return Ok(OwnedDatum::Vector(vec![0.0_f32; value.len()]));
  }
  let normalized = value
    .iter()
    .map(|&element| {
      let scaled = (f64::from(element) / norm) as f32;
      if scaled == 0.0 { 0.0 } else { scaled }
    })
    .collect();
  Ok(OwnedDatum::Vector(normalized))
}

fn int_arg(datum: &OwnedDatum, label: &str) -> Result<i32> {
  match datum {
    OwnedDatum::Int2(value) => Ok(i32::from(*value)),
    OwnedDatum::Int4(value) => Ok(*value),
    OwnedDatum::Int8(value) => i32::try_from(*value).map_err(|_| {
      plugin_err(
        SQLSTATE_NUMERIC_OUT_OF_RANGE,
        format!("{label} is out of range"),
      )
    }),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("{label} must be an integer"),
    )),
  }
}

fn fn_subvector(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [value, start_datum, count_datum] = arg_li else {
    return Err(arity_err("subvector", arg_li.len()));
  };
  let value = datum_vec(value)?;
  let start = int_arg(start_datum, "start")?;
  let count = int_arg(count_datum, "count")?;
  if count < 1 {
    return Err(min_dim_err());
  }
  let dim = i32::try_from(value.len())
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "vector dimensions overflow"))?;
  // Overflow-safe pgvector clipping: only add when the sum stays in range.
  let end = if start > dim - count {
    dim + 1
  } else {
    start + count
  };
  let start = start.max(1);
  if start > dim || end <= start {
    return Err(min_dim_err());
  }
  let from = (start - 1) as usize;
  let to = (end - 1) as usize;
  Ok(OwnedDatum::Vector(value[from..to].to_vec()))
}

fn fn_binary_quantize(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("binary_quantize", arg_li.len()));
  };
  let value = datum_vec(value)?;
  let mut bit_str = String::with_capacity(value.len());
  for &element in value.iter() {
    bit_str.push(if element > 0.0 { '1' } else { '0' });
  }
  Ok(OwnedDatum::Text(bit_str.into()))
}
