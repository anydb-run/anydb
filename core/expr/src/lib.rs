//! Shared scalar expression kernel for single-row and columnar evaluation.
//!
//! The crate is pure computation: it never touches the parser, catalog or
//! storage engine. A compiled expression is a flat [`ExprIr`] over two borrowed
//! slices, so generated code can place it in `.rodata`, and the same IR feeds
//! both the zero-allocation [`eval_row`] fast path and the SIMD
//! [`eval_batch_mask`] / [`eval_batch_project_into`] columnar paths.

mod batch;
mod cast;
mod effect;
mod error;
mod eval;
mod func;
mod ir;
#[cfg(feature = "mariadb")]
mod mariadb;
mod pushdown;
mod scratch;
mod text;

pub use batch::{
  BatchCol, BatchScratch, ColumnSink, eval_batch_mask, eval_batch_mask_with_policy,
  eval_batch_project_into, eval_batch_tree, is_pure_vectorizable,
};
pub use cast::{CastContext, TypeClass, can_cast, type_class};
pub use effect::EvalEffect;
pub use error::{Error, Result, TypeMismatchData};
pub use eval::{
  EvalCtx, EvalPolicy, RegexStore, UdfHook, cast_datum, cast_datum_mod, eval_row, row_cmp_equal,
  row_cmp_step,
};
pub use func::{FuncId, FuncPurity, FuncSig, RoutineId, SQL_UDF_TAG};
pub use ir::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp};
pub use pushdown::{
  CollationHint, ColumnHint, CompareClass, ParamValue, PushdownGuard, SchemaHint,
  TiKvPushdownPolicy, class_compatible, comparison_class, date_trunc_ts_unit_micro,
  extract_ts_unit_spec, is_tikv_pushable, scalar_supported,
};
pub use text::datum_to_text;
