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
  PluginTypeDef, Result, arity_err, plugin_err,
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
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("vector"),
      default_version: String::from("0.8.0"),
      comment: String::from("vector data type and ivfflat and hnsw access methods"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("pgvector"),
    }
  }

  fn type_li(&self) -> &'static [PluginTypeDef] {
    thread_local! {
      static LI: &'static [PluginTypeDef] = Box::leak(vec![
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
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    thread_local! {
      static LI: &'static [PluginFuncDef] = Box::leak(vec![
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
        "vector_negative_inner_product",
        vec![SqlType::Vector, SqlType::Vector],
        SqlType::Float8,
        fn_negative_inner_product,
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
        fn_vector_dim,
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
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn op_li(&self) -> &'static [PluginOpDef] {
    thread_local! {
      static LI: &'static [PluginOpDef] = Box::leak(vec![
      vec_op("<->", "l2_distance"),
      vec_op("<=>", "cosine_distance"),
      vec_op("<#>", "vector_negative_inner_product"),
      vec_op("<+>", "l1_distance"),
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn guc_li(&self) -> &'static [PluginGucDef] {
    thread_local! {
      static LI: &'static [PluginGucDef] = Box::leak(vec![
      guc(
        "hnsw.ef_search",
        "40",
        "Sets the size of the dynamic candidate list for search.",
      ),
      guc(
        "hnsw.iterative_scan",
        "off",
        "Sets the mode for iterative scans.",
      ),
      guc(
        "hnsw.max_scan_tuples",
        "20000",
        "Sets the maximum number of tuples to scan for iterative scans.",
      ),
      guc(
        "hnsw.scan_mem_multiplier",
        "1",
        "Sets the multiplier for the scanned tuples in iterative scans.",
      ),
      guc(
        "ivfflat.probes",
        "1",
        "Sets the number of probes for search.",
      ),
      guc(
        "ivfflat.iterative_scan",
        "off",
        "Sets the mode for iterative scans.",
      ),
      guc(
        "ivfflat.max_probes",
        "32768",
        "Sets the maximum number of probes for iterative scans.",
      ),
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn index_am_li(&self) -> &'static [PluginIndexAmDef] {
    thread_local! {
      static LI: &'static [PluginIndexAmDef] = Box::leak(vec![
      PluginIndexAmDef {
        name: String::from("hnsw"),
        opclass_li: vec![
          String::from("vector_l2_ops"),
          String::from("vector_cosine_ops"),
          String::from("vector_ip_ops"),
          String::from("vector_l1_ops"),
          String::from("halfvec_l2_ops"),
          String::from("halfvec_cosine_ops"),
          String::from("halfvec_ip_ops"),
          String::from("halfvec_l1_ops"),
        ],
      },
      PluginIndexAmDef {
        name: String::from("ivfflat"),
        opclass_li: vec![
          String::from("vector_l2_ops"),
          String::from("vector_cosine_ops"),
          String::from("vector_ip_ops"),
          String::from("halfvec_l2_ops"),
          String::from("halfvec_cosine_ops"),
          String::from("halfvec_ip_ops"),
        ],
      },
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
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

fn guc(name: &str, default_val: &str, short_desc: &str) -> PluginGucDef {
  PluginGucDef {
    name: name.to_owned(),
    default_val: default_val.to_owned(),
    short_desc: short_desc.to_owned(),
  }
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
