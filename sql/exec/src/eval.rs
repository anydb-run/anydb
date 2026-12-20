//! Plan-expression evaluation on one materialized row.
//!
//! A bound plan stores runtime-resolved leaves as [`Slot`] entries and refers
//! to them through [`ExprNode::Param`]. The executor materializes every slot
//! into a parameter lane, so the shared scalar kernel can evaluate the rest of
//! the expression without knowing about aggregates, windows or subqueries.

use core::{cell::RefCell, fmt, future::Future, str::FromStr};
use std::{borrow::Cow, rc::Rc, time::Instant};

use anydb_base::{
  Datum, OwnedDatum, SQLSTATE_FEATURE_NOT_SUPPORTED, SqlArrayBuilder, SqlDecimal, SqlType,
  TimeoutBudget, cpu, parse_array_text,
};
use anydb_engine_spi::{
  PluginAbort, PluginErr, PluginFuncDef, PluginHost, PluginRegistryView, PluginScope, plugin_err,
};
use anydb_expr::{
  EvalCtx, EvalEffect, EvalPolicy, ExprId, ExprIr, ExprNode, RegexStore, cast_datum_mod, eval_row,
};
use anydb_kv::KvClient;
use anydb_plan::{BoundValue, PlanIr, PlanRef, Slot};
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use bigdecimal::BigDecimal;
use ihash::HashMap;
use smallvec::SmallVec;

use crate::{
  builtin::eval_builtin,
  chunk::DataRow,
  context::{AmbientFuture, ExecContext},
  error::{Error, Result, SysViewError},
  scan::SysScanRegistry,
};

/// Result payload of one plugin `SPI_execute` call.
pub type PluginSqlResult = anydb_engine_spi::PluginSqlResult;

/// Fallible plugin result.
pub type PluginResult<T> = anydb_engine_spi::Result<T>;

/// Builds the plugin diagnostic reported by a host without an SPI sink.
pub fn plugin_feature_not_supported(message: &str) -> PluginErr {
  plugin_err(SQLSTATE_FEATURE_NOT_SUPPORTED, message)
}

include!("eval/host.rs");

include!("eval/slot.rs");

include!("eval/scratch.rs");

include!("eval/eval.rs");

include!("eval/entry.rs");

include!("eval/async_entry.rs");
