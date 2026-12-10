//! Plan-expression evaluation on one materialized row.
//!
//! A bound plan stores runtime-resolved leaves as [`Slot`] entries and refers
//! to them through [`ExprNode::Param`]. The executor materializes every slot
//! into a parameter lane, so the shared scalar kernel can evaluate the rest of
//! the expression without knowing about aggregates, windows or subqueries.

use core::{cell::RefCell, fmt, future::Future, str::FromStr};
use std::{borrow::Cow, rc::Rc};

use anydb_base::{
  Datum, OwnedDatum, SQLSTATE_FEATURE_NOT_SUPPORTED, SchemaId, SqlArrayBuilder, SqlDecimal,
  SqlType, parse_array_text,
};
use anydb_expr::{
  EvalCtx, EvalEffect, EvalPolicy, ExprId, ExprIr, ExprNode, RegexStore, cast_datum_mod, eval_row,
};
use anydb_kv::KvClient;
use anydb_plan::{BoundValue, PlanIr, PlanRef, Slot};
use anydb_plugin_spi::{
  PluginCatalogView, PluginErr, PluginFuncDef, PluginHost, PluginRegistry, PluginSqlResult,
  Result as PluginResult, plugin_err,
};
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use bigdecimal::BigDecimal;
use ihash::HashMap;
use smallvec::SmallVec;

use crate::{
  builtin::eval_builtin,
  chunk::DataRow,
  context::ExecContext,
  error::{Error, Result},
};

include!("eval/host.rs");

include!("eval/scratch.rs");

include!("eval/eval.rs");

include!("eval/entry.rs");
