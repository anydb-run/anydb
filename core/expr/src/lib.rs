//! Shared scalar expression kernel for single-row and columnar evaluation.
//!
//! The crate is pure computation: it never touches the parser, catalog or
//! storage engine. A compiled expression is a flat [`ExprIr`] over two borrowed
//! slices, so generated code can place it in `.rodata`, and the same IR feeds
//! both the zero-allocation [`eval_row`] fast path and the SIMD
//! [`eval_batch`] columnar path.

mod batch;
mod cast;
mod effect;
mod error;
mod eval;
mod func;
mod ir;
mod pushdown;
mod scratch;
mod text;

pub use batch::{eval_batch, eval_batch_project};
pub use cast::{
  CAST_MATRIX, CLASS_LEN, CastContext, CastKind, TypeClass, can_cast, cast_kind, type_class,
};
pub use effect::{EvalEffect, EvalEffectCell, eval_effect_finish, eval_effect_start};
pub use error::{
  Error, Result, SQLSTATE_DATA_EXCEPTION, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DIVISION_BY_ZERO,
  SQLSTATE_INVALID_DATETIME_FORMAT, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_REGULAR_EXPRESSION, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_NUMERIC_OUT_OF_RANGE,
};
pub use eval::{EvalCtx, EvalPolicy, MAX_FRAME, RegexStore, cast_datum, eval_row};
pub use func::{FUNC_BY_NAME, FuncId, FuncSig};
pub use ir::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp};
pub use pushdown::{
  CollationHint, ColumnHint, PushdownGuard, ScalarOp, SchemaHint, TiKvPushdownPolicy,
  is_tikv_pushable,
};
