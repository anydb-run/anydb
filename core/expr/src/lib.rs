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
#[cfg(feature = "mariadb")]
pub mod mariadb;
mod pushdown;
mod scratch;
mod text;

pub use batch::{eval_batch, eval_batch_project};
pub use cast::{CastContext, TypeClass, can_cast, type_class};
pub use effect::EvalEffect;
pub use error::{Error, Result};
pub use eval::{
  EvalCtx, EvalPolicy, RegexStore, cast_datum, cast_datum_mod, eval_row, row_cmp_equal,
  row_cmp_step,
};
pub use func::{FuncId, FuncSig};
pub use ir::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp};
pub use pushdown::{
  CollationHint, ColumnHint, ParamValue, PushdownGuard, SchemaHint, TiKvPushdownPolicy,
  is_tikv_pushable,
};
pub use text::datum_to_text;
