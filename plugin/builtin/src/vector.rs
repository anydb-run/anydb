//! Built-in PostgreSQL `vector` (`pgvector`) extension for `anydb`.
//!
//! Every distance kernel delegates to [`anydb_tuple::VectorFloat32Ref`]
//! (`vec_dist` SIMD kernels) so the plugin agrees with the expression layer
//! and pgvector semantics: accumulation happens in `f32`, the final
//! root/projection widens to `f64`. Inputs are validated against pgvector's
//! limits (1..=16000 finite dimensions) before a kernel runs, and text
//! literals follow pgvector's `[1, 2, 3]` syntax.

use core::{marker::PhantomData, result::Result as CoreResult};
use std::borrow::Cow;

use anydb_plugin_core::{
  arity_err, plugin_err,
  sqlstate::{
    SQLSTATE_DATA_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE,
    SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_NUMERIC_OUT_OF_RANGE,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  },
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginResult, PluginScalarDispatch, PluginSetBuf,
  PluginTypeDef, ScalarPluginFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use anydb_tuple::{Error, VectorFloat32Ref};

use crate::dispatch::{GenericScalarFnPtr, invoke_scalar_by_table, scalar_dispatch_ptr};

/// Minimum accepted element count; pgvector rejects empty vectors.
const MIN_DIM: usize = 1;
/// Maximum accepted element count, matching pgvector's `vector` limit.
const MAX_DIM: usize = 16_000;

/// Borrowed or freshly parsed vector elements.
type VecCow<'a> = Cow<'a, [f32]>;

/// PostgreSQL `vector` (`pgvector`) built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgVectorPlugin;

const VEC_MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("vector"),
  default_version: Cow::Borrowed("0.8.0"),
  comment: Cow::Borrowed("vector data type and ivfflat and hnsw access methods"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("pgvector"),
};

const VEC_TYPE_LI: &[PluginTypeDef] = &[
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

const VEC_FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar(
    "l2_distance",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Float8,
  ),
  SpiPluginFuncDef::static_scalar(
    "cosine_distance",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Float8,
  ),
  SpiPluginFuncDef::static_scalar(
    "inner_product",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Float8,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_negative_inner_product",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Float8,
  ),
  SpiPluginFuncDef::static_scalar(
    "l1_distance",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Float8,
  ),
  SpiPluginFuncDef::static_scalar("vector_dims", &[SqlType::Vector], SqlType::Int4),
  SpiPluginFuncDef::static_scalar("vector_norm", &[SqlType::Vector], SqlType::Float8),
  SpiPluginFuncDef::static_scalar("l2_normalize", &[SqlType::Vector], SqlType::Vector),
  SpiPluginFuncDef::static_scalar(
    "subvector",
    &[SqlType::Vector, SqlType::Int4, SqlType::Int4],
    SqlType::Vector,
  ),
  SpiPluginFuncDef::static_scalar("binary_quantize", &[SqlType::Vector], SqlType::Text),
];

const VEC_OP_LI: &[PluginOpDef] = &[
  vec_op("<->", "l2_distance"),
  vec_op("<=>", "cosine_distance"),
  vec_op("<#>", "vector_negative_inner_product"),
  vec_op("<+>", "l1_distance"),
];

const VEC_GUC_LI: &[PluginGucDef] = &[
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

const VEC_HNSW: &[Cow<'static, str>] = &[
  Cow::Borrowed("vector_l2_ops"),
  Cow::Borrowed("vector_cosine_ops"),
  Cow::Borrowed("vector_ip_ops"),
  Cow::Borrowed("vector_l1_ops"),
  Cow::Borrowed("halfvec_l2_ops"),
  Cow::Borrowed("halfvec_cosine_ops"),
  Cow::Borrowed("halfvec_ip_ops"),
  Cow::Borrowed("halfvec_l1_ops"),
];
const VEC_IVFFLAT: &[Cow<'static, str>] = &[
  Cow::Borrowed("vector_l2_ops"),
  Cow::Borrowed("vector_cosine_ops"),
  Cow::Borrowed("vector_ip_ops"),
  Cow::Borrowed("halfvec_l2_ops"),
  Cow::Borrowed("halfvec_cosine_ops"),
  Cow::Borrowed("halfvec_ip_ops"),
];
const VEC_INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("hnsw", VEC_HNSW),
  PluginIndexAmDef::static_def("ivfflat", VEC_IVFFLAT),
];

struct VecTable<H: ?Sized>(PhantomData<fn(&mut H)>);

impl<H: PluginHost + ?Sized> VecTable<H> {
  const PTR_LI: [GenericScalarFnPtr<H>; VEC_FUNC_LI.len()] = [
    fn_l2_distance::<H>,
    fn_cosine_distance::<H>,
    fn_inner_product::<H>,
    fn_negative_inner_product::<H>,
    fn_l1_distance::<H>,
    fn_vector_dim::<H>,
    fn_vector_norm::<H>,
    fn_l2_normalize::<H>,
    fn_subvector::<H>,
    fn_binary_quantize::<H>,
  ];
}

const VEC_DYN_PTR_LI: [ScalarPluginFnPtr; VEC_FUNC_LI.len()] = [
  |a, h| fn_l2_distance(a, h),
  |a, h| fn_cosine_distance(a, h),
  |a, h| fn_inner_product(a, h),
  |a, h| fn_negative_inner_product(a, h),
  |a, h| fn_l1_distance(a, h),
  |a, h| fn_vector_dim(a, h),
  |a, h| fn_vector_norm(a, h),
  |a, h| fn_l2_normalize(a, h),
  |a, h| fn_subvector(a, h),
  |a, h| fn_binary_quantize(a, h),
];

impl PgPlugin for PgVectorPlugin {
  fn manifest(&self) -> &PluginManifest {
    &VEC_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    VEC_FUNC_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    VEC_OP_LI
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    VEC_TYPE_LI
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    VEC_GUC_LI
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    VEC_INDEX_AM_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    scalar_dispatch_ptr(&VEC_DYN_PTR_LI, func_idx)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    invoke_scalar_by_table(VEC_FUNC_LI, &VecTable::<H>::PTR_LI, name, arg_li, host)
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

const fn vec_op(symbol: &'static str, func_name: &'static str) -> PluginOpDef {
  PluginOpDef::static_binary(
    symbol,
    Some(SqlType::Vector),
    SqlType::Vector,
    SqlType::Float8,
    func_name,
  )
}

fn invalid_text(raw: &str) -> PluginErr {
  plugin_err(
    SQLSTATE_INVALID_TEXT_REPRESENTATION,
    format!("invalid input syntax for type vector: \"{raw}\""),
  )
}

fn min_dim_err() -> PluginErr {
  plugin_err(
    SQLSTATE_DATA_EXCEPTION,
    "vector must have at least 1 dimension",
  )
}

fn max_dim_err() -> PluginErr {
  plugin_err(
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    format!("vector cannot have more than {MAX_DIM} dimensions"),
  )
}

fn not_finite_err(value: f32) -> PluginErr {
  if value.is_nan() {
    plugin_err(SQLSTATE_DATA_EXCEPTION, "NaN not allowed in vector")
  } else {
    plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "infinite value not allowed in vector",
    )
  }
}

fn tuple_err(error: anydb_tuple::Error) -> PluginErr {
  let sqlstate = match error {
    Error::VectorDimMismatch { left, right } => {
      return plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("different vector dimensions {left} and {right}"),
      );
    }
    Error::LittleEndianOnly => SQLSTATE_FEATURE_NOT_SUPPORTED,
    _ => SQLSTATE_DATA_EXCEPTION,
  };
  plugin_err(sqlstate, error.to_string())
}

/// Validates dimension bounds and element finiteness for handlers that do not
/// borrow the vector through [`VectorFloat32Ref`].
fn check_vec(value: &[f32]) -> PluginResult<()> {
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

/// Parses pgvector's `[1.0, 2.5, -3]` text form.
fn parse_vec_text(raw: &str) -> PluginResult<Vec<f32>> {
  let trimmed = raw.trim();
  let Some(inner) = trimmed
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
  else {
    return Err(invalid_text(raw));
  };
  let mut value_li = Vec::new();
  if !inner.trim().is_empty() {
    for part in inner.split(',') {
      let value = part.trim().parse::<f32>().map_err(|_| invalid_text(raw))?;
      if !value.is_finite() {
        return Err(plugin_err(
          SQLSTATE_DATA_EXCEPTION,
          "vector element is not a finite number",
        ));
      }
      value_li.push(if value == 0.0 { 0.0 } else { value });
    }
  }
  if value_li.len() < MIN_DIM {
    return Err(min_dim_err());
  }
  if value_li.len() > MAX_DIM {
    return Err(max_dim_err());
  }
  Ok(value_li)
}

fn datum_vec<'a>(datum: &Datum<'a>) -> PluginResult<VecCow<'a>> {
  let value = datum_vec_inner(datum)?;
  check_vec(&value)?;
  Ok(value)
}

/// Borrows a vector for distance kernels, enforcing the pgvector length bounds
/// in O(1) so `VectorFloat32Ref::from_f32` remains the single element scan.
fn datum_vec_kernel<'a>(datum: &Datum<'a>) -> PluginResult<VecCow<'a>> {
  let value = datum_vec_inner(datum)?;
  if value.len() < MIN_DIM {
    return Err(min_dim_err());
  }
  if value.len() > MAX_DIM {
    return Err(max_dim_err());
  }
  Ok(value)
}

fn datum_vec_inner<'a>(datum: &Datum<'a>) -> PluginResult<VecCow<'a>> {
  match datum {
    Datum::Vector(value) => Ok(Cow::Borrowed(value)),
    Datum::Text(text) => Ok(Cow::Owned(parse_vec_text(text)?)),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected vector argument",
    )),
  }
}

fn to_ref(value: &[f32]) -> PluginResult<VectorFloat32Ref<'_>> {
  VectorFloat32Ref::from_f32(value).map_err(tuple_err)
}

fn metric(
  arg_li: &[Datum<'_>],
  name: &str,
  apply: impl for<'a> FnOnce(VectorFloat32Ref<'a>, VectorFloat32Ref<'a>) -> CoreResult<f64, Error>,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  let left = datum_vec_kernel(left)?;
  let right = datum_vec_kernel(right)?;
  apply(to_ref(&left)?, to_ref(&right)?)
    .map(OwnedDatum::Float8)
    .map_err(tuple_err)
}

fn fn_l2_distance<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  metric(arg_li, "l2_distance", |a, b| a.l2_distance(b))
}

fn fn_cosine_distance<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  metric(arg_li, "cosine_distance", |a, b| a.cosine_distance(b))
}

fn fn_inner_product<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  metric(arg_li, "inner_product", |a, b| a.inner_product(b))
}

fn fn_negative_inner_product<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  metric(arg_li, "vector_negative_inner_product", |a, b| {
    a.negative_inner_product(b)
  })
}

fn fn_l1_distance<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  metric(arg_li, "l1_distance", |a, b| a.l1_distance(b))
}

fn fn_vector_dim<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("vector_dims", arg_li.len()));
  };
  let value = datum_vec(value)?;
  let dim = i32::try_from(value.len())
    .map_err(|_| plugin_err(SQLSTATE_DATA_EXCEPTION, "vector dimensions overflow"))?;
  Ok(OwnedDatum::Int4(dim))
}

fn fn_vector_norm<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("vector_norm", arg_li.len()));
  };
  let value = datum_vec_kernel(value)?;
  Ok(OwnedDatum::Float8(
    to_ref(&value)?.l2_norm().map_err(tuple_err)?,
  ))
}

fn fn_l2_normalize<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("l2_normalize", arg_li.len()));
  };
  let value = datum_vec_kernel(value)?;
  let norm = to_ref(&value)?.l2_norm().map_err(tuple_err)?;
  if norm == 0.0 {
    return Ok(OwnedDatum::Vector(vec![0.0_f32; value.len()].into()));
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

fn int_arg(datum: &Datum<'_>, label: &str) -> PluginResult<i32> {
  match datum {
    Datum::Int2(value) => Ok(i32::from(*value)),
    Datum::Int4(value) => Ok(*value),
    Datum::Int8(value) => i32::try_from(*value).map_err(|_| {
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

fn fn_subvector<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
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
  Ok(OwnedDatum::Vector(value[from..to].to_vec().into()))
}

fn fn_binary_quantize<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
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
