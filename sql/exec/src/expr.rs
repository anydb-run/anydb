//! Executor-local scalar expressions and predicates.
//!
//! A bound plan expression is wrapped by [`ScalarExpr::Bound`], while simple
//! column, constant and comparison trees stay allocation-light for tests and
//! for operators that build predicates programmatically.

use core::{cell::RefCell, cmp::Ordering, fmt, mem::take, str::from_utf8};
use std::rc::Rc;

use anydb_base::{Datum, JsonbRef, OwnedDatum, SqlType, civil_from_day};
use anydb_expr::ExprId;
use anydb_plan::PlanIr;
use anydb_sql_dialect::SqlDialect;
use bigdecimal::BigDecimal;
use jiff::Timestamp;

use crate::{
  context::ExecContext,
  error::{Error, Result},
  eval::{
    EvalEnv, EvalInput, EvalScratch, LaneOverride, NoSysViewProvider, SlotValue, SysViewHostSpi,
    eval_expr_offset_env, eval_expr_with_col_li_env, eval_expr_with_lane,
    eval_expr_with_offset_env,
  },
  runtime_filter::canonical_encode,
};

include!("expr/part_1.rs");

include!("expr/part_2.rs");
