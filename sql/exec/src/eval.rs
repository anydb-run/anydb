//! Plan-expression evaluation on one materialized row.
//!
//! A bound plan stores runtime-resolved leaves as [`Slot`] entries and refers
//! to them through [`ExprNode::Param`]. The executor materializes every slot
//! into a parameter lane, so the shared scalar kernel can evaluate the rest of
//! the expression without knowing about aggregates, windows or subqueries.

use core::{cell::RefCell, fmt, future::Future};
use std::rc::Rc;

use anydb_base::{
  Datum, OwnedDatum, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_UNDEFINED_FUNCTION, SqlArrayBuilder,
  SqlDiag, SqlType, TimeoutBudget, parse_array_text,
};
use anydb_expr::{
  EvalCtx, EvalEffect, EvalPolicy, ExprId, ExprIr, ExprNode, RegexStore, cast_datum_mod, eval_row,
};
use anydb_plan::{PlanIr, PlanRef, Slot};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PluginErr, PluginFuncDef, PluginRegistryView, PluginResult, PluginScope, PluginSqlResult,
};
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use ihash::HashMap;
use smallvec::SmallVec;

use crate::{
  builtin::eval_builtin,
  chunk::DataRow,
  context::{AmbientFuture, ExecContext},
  error::{Error, Result, SysViewError},
  scan::SysScanRegistry,
};

include!("eval/host.rs");

include!("eval/slot.rs");

include!("eval/scratch.rs");

include!("eval/eval.rs");

include!("eval/entry.rs");

include!("eval/async_entry.rs");
