//! Executor-local scalar expressions and predicates.
//!
//! A bound plan expression is wrapped by [`ScalarExpr::Bound`], while simple
//! column, constant and comparison trees stay allocation-light for tests and
//! for operators that build predicates programmatically.

use core::{cell::RefCell, cmp::Ordering, fmt, mem::take, num::FpCategory};
use std::rc::Rc;

use anydb_base::{Datum, OwnedDatum, SqlDecimal, SqlType, write_date, write_time};
use anydb_expr::{ExprId, ExprNode};
use anydb_spi_kv::KvStore;
use anydb_plan::PlanIr;
use anydb_sql_dialect::{NoSysView, SqlDialect};
use bigdecimal::BigDecimal;
use jiff::Timestamp;
use zmij::Buffer as ZmijBuffer;

use crate::{
  context::ExecContext,
  error::{Error, Result},
  eval::{
    EvalEnv, EvalInput, EvalScratch, LaneOverride, SlotValue, SysViewHostSpi, eval_expr_offset_env,
    eval_expr_with_col_li_env, eval_expr_with_lane, eval_expr_with_offset_env,
  },
  runtime_filter::canonical_encode_unified,
};

include!("expr/scalar.rs");

include!("expr/text.rs");
