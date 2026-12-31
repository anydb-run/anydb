//! Built-in PostgreSQL `vector` (`pgvector`) extension for `anydb`.
//!
//! Every distance kernel delegates to [`VectorFloat32Ref`] (`vec_dist` SIMD
//! kernels) so the plugin agrees with the expression layer: accumulation stays
//! in `f32` and the final projection widens to `f64`. The text routines follow
//! pgvector's `vector_in`/`vector_out` (`[1, 2, 3]` spelling, ASCII whitespace,
//! float4 range), and element-wise arithmetic and comparisons mirror
//! `vector.c`.
//!
//! The provider is split into focused modules:
//! - `codec`: dimension constants, text parsing/formatting and argument helpers;
//! - `op`: distance metrics, arithmetic, normalization, quantization, subvector,
//!   concatenation and comparison operators;
//! - `guc`: GUC range, probes, scan memory multiplier and iterative scan checks.
//!
//! [`VectorFloat32Ref`]: anydb_tuple::VectorFloat32Ref

mod codec;
mod guc;
mod op;

use std::borrow::Cow;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginResult, PluginScalarDispatch, PluginSetBuf,
  PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use self::{
  codec::{fn_vector_in, fn_vector_out},
  guc::{
    check_guc_range, check_hnsw_iterative_scan, check_ivfflat_iterative_scan, check_probes,
    check_scan_mem_multiplier,
  },
  op::{
    CompareOp, Metric, ZipOp, fn_binary_quantize, fn_l2_normalize, fn_metric,
    fn_spherical_distance, fn_subvector, fn_vector_cmp, fn_vector_compare, fn_vector_concat,
    fn_vector_dims, fn_vector_norm, fn_zip_vector,
  },
};

/// PostgreSQL `vector` (`pgvector`) built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgVectorPlugin;

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("vector"),
  default_version: Cow::Borrowed("1.0.0"),
  comment: Cow::Borrowed("vector data type and ivfflat and hnsw access methods"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("pgvector"),
};

const TYPE_LI: &[PluginTypeDef] = &[PluginTypeDef::static_def(
  "vector",
  SqlType::Vector,
  false,
  Some("vector_in"),
  Some("vector_out"),
)];

const FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("vector_in", &[SqlType::Text], SqlType::Vector),
  SpiPluginFuncDef::static_scalar("vector_out", &[SqlType::Vector], SqlType::Text),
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
  SpiPluginFuncDef::static_scalar("binary_quantize", &[SqlType::Vector], SqlType::Bit),
  SpiPluginFuncDef::static_scalar(
    "subvector",
    &[SqlType::Vector, SqlType::Int4, SqlType::Int4],
    SqlType::Vector,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_spherical_distance",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Float8,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_add",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Vector,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_sub",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Vector,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_mul",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Vector,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_concat",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Vector,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_lt",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_le",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_eq",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_ne",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_ge",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_gt",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "vector_cmp",
    &[SqlType::Vector, SqlType::Vector],
    SqlType::Int4,
  ),
];

/// Dispatch table aligned by index with [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len()] = [
  PluginScalarDispatch::Ptr(fn_vector_in),
  PluginScalarDispatch::Ptr(fn_vector_out),
  PluginScalarDispatch::Tagged(fn_metric, Metric::L2 as u64),
  PluginScalarDispatch::Tagged(fn_metric, Metric::Cosine as u64),
  PluginScalarDispatch::Tagged(fn_metric, Metric::Inner as u64),
  PluginScalarDispatch::Tagged(fn_metric, Metric::NegativeInner as u64),
  PluginScalarDispatch::Tagged(fn_metric, Metric::L1 as u64),
  PluginScalarDispatch::Ptr(fn_vector_dims),
  PluginScalarDispatch::Ptr(fn_vector_norm),
  PluginScalarDispatch::Ptr(fn_l2_normalize),
  PluginScalarDispatch::Ptr(fn_binary_quantize),
  PluginScalarDispatch::Ptr(fn_subvector),
  PluginScalarDispatch::Ptr(fn_spherical_distance),
  PluginScalarDispatch::Tagged(fn_zip_vector, ZipOp::Add as u64),
  PluginScalarDispatch::Tagged(fn_zip_vector, ZipOp::Sub as u64),
  PluginScalarDispatch::Tagged(fn_zip_vector, ZipOp::Mul as u64),
  PluginScalarDispatch::Ptr(fn_vector_concat),
  PluginScalarDispatch::Tagged(fn_vector_compare, CompareOp::Lt as u64),
  PluginScalarDispatch::Tagged(fn_vector_compare, CompareOp::Le as u64),
  PluginScalarDispatch::Tagged(fn_vector_compare, CompareOp::Eq as u64),
  PluginScalarDispatch::Tagged(fn_vector_compare, CompareOp::Ne as u64),
  PluginScalarDispatch::Tagged(fn_vector_compare, CompareOp::Ge as u64),
  PluginScalarDispatch::Tagged(fn_vector_compare, CompareOp::Gt as u64),
  PluginScalarDispatch::Ptr(fn_vector_cmp),
];

const OP_LI: &[PluginOpDef] = &[
  vec_op("<->", SqlType::Float8, "l2_distance"),
  vec_op("<=>", SqlType::Float8, "cosine_distance"),
  vec_op("<#>", SqlType::Float8, "vector_negative_inner_product"),
  vec_op("<+>", SqlType::Float8, "l1_distance"),
  vec_op("+", SqlType::Vector, "vector_add"),
  vec_op("-", SqlType::Vector, "vector_sub"),
  vec_op("*", SqlType::Vector, "vector_mul"),
  vec_op("||", SqlType::Vector, "vector_concat"),
  vec_op("<", SqlType::Bool, "vector_lt"),
  vec_op("<=", SqlType::Bool, "vector_le"),
  vec_op("=", SqlType::Bool, "vector_eq"),
  vec_op("<>", SqlType::Bool, "vector_ne"),
  vec_op(">=", SqlType::Bool, "vector_ge"),
  vec_op(">", SqlType::Bool, "vector_gt"),
];

const GUC_LI: &[PluginGucDef] = &[
  PluginGucDef::static_def(
    "hnsw.ef_search",
    "40",
    "Sets the size of the dynamic candidate list for search",
  )
  .with_check(|raw| check_guc_range(raw, "hnsw.ef_search", 1, 1_000)),
  PluginGucDef::static_def(
    "hnsw.iterative_scan",
    "strict_order",
    "Sets the mode for iterative scans",
  )
  .with_check(check_hnsw_iterative_scan),
  PluginGucDef::static_def(
    "hnsw.max_scan_tuples",
    "20000",
    "Sets the max number of tuples to visit for iterative scans",
  )
  .with_check(|raw| check_guc_range(raw, "hnsw.max_scan_tuples", 1, i32::MAX)),
  PluginGucDef::static_def(
    "hnsw.scan_mem_multiplier",
    "1",
    "Sets the multiple of work_mem to use for iterative scans",
  )
  .with_check(check_scan_mem_multiplier),
  PluginGucDef::static_def("ivfflat.probes", "-1", "Sets the number of probes")
    .with_check(check_probes),
  PluginGucDef::static_def(
    "ivfflat.iterative_scan",
    "off",
    "Sets the mode for iterative scans",
  )
  .with_check(check_ivfflat_iterative_scan),
  PluginGucDef::static_def(
    "ivfflat.max_probes",
    "32768",
    "Sets the max number of probes for iterative scans",
  )
  .with_check(|raw| check_guc_range(raw, "ivfflat.max_probes", 1, 32_768)),
];

/// hnsw opclasses for the `vector` metric families (`halfvec` needs an f16
/// storage type the engine does not provide yet).
const OPCLASS_HNSW: &[Cow<'static, str>] = &[
  Cow::Borrowed("vector_l2_ops"),
  Cow::Borrowed("vector_cosine_ops"),
  Cow::Borrowed("vector_ip_ops"),
  Cow::Borrowed("vector_l1_ops"),
];
/// ivfflat opclasses for the `vector` metric families.
const OPCLASS_IVFFLAT: &[Cow<'static, str>] = &[
  Cow::Borrowed("vector_l2_ops"),
  Cow::Borrowed("vector_cosine_ops"),
  Cow::Borrowed("vector_ip_ops"),
];
const INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("hnsw", OPCLASS_HNSW),
  PluginIndexAmDef::static_def("ivfflat", OPCLASS_IVFFLAT),
];

impl PgPlugin for PgVectorPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    OP_LI
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    TYPE_LI
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    GUC_LI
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

const fn vec_op(symbol: &'static str, ret_ty: SqlType, func_name: &'static str) -> PluginOpDef {
  PluginOpDef::static_binary(
    symbol,
    Some(SqlType::Vector),
    SqlType::Vector,
    ret_ty,
    func_name,
  )
}
