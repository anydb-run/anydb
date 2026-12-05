//! Lowering of a bound [`PlanIr`] into a [`PhysExec`] pipeline.
//!
//! Storage-backed leaves (TiKV DAG, point get, index lookup, system scan,
//! DML and `ANALYZE`) need a live keyspace handle, so the caller supplies a
//! [`LeafFn`]. Every pure operator — scan wrappers, filters, projections,
//! aggregation with grouping sets, windows, sorts (including top-N), joins,
//! set operations and lateral subqueries — is lowered here.

use core::{cell::RefCell, marker::PhantomData, slice::from_ref};
use std::rc::Rc;

use anydb_base::{OwnedDatum, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggregateNode, FrameBoundKind, JoinNode, PlanId, PlanIr, PlanNode, PlanRef,
  SetOpKind as AnyDbPlanSetOpKind, Slot, SortKey, SubqueryKind, SubqueryRef, WindowFrame,
  WindowFunc, WindowItem, WindowNode,
};
use anydb_sql_dialect::{PgDialect, SqlDialect};
use anydb_sql_ir::{JoinKind as AstJoinKind, NullOrder};
use ihash::{HashMap, HashSet};

use crate::{
  aggregate::{AggOrderKey, AggSpec, AggregateExec},
  chunk::DataRow,
  context::dialect_policy,
  error::{Error, Result},
  eval::{
    EvalEnv, EvalScratch, NoSysViewProvider, OuterRowCell, SlotValue, SubqueryCell, SysEvalHost,
    SysViewHostSpi, eval_expr_env,
  },
  expr::{Predicate, ScalarExpr, SlotLane},
  operator::{
    CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec, CorrelatedSubqueryPlan,
    CorrelatedSubquerySpec, CteExec, DecorrelatedExists, DecorrelatedScalarAgg, DeltaExec,
    DistinctExec, FilterExec, HashJoinExec, JoinKind, LateralFactory, LateralJoinExec, LimitExec,
    OuterKeyExpr, PhysExec, PkKeySource, PkLookupJoinCfg, PkLookupJoinExec, ProjectExec,
    RecursiveCteExec, RecursiveFactory, SetOpExec, SetOpKind, SingleRowExec, SortKeySpec,
    SortedExec, SubqueryExec, SubqueryFactory, SubqueryPlan, ValuesExec, default_null_order,
  },
  scan::{ScanExec, TableScanExec, pk_col_li},
  window::{FrameBound, FrameSpec, WindowExec, WindowFuncSpec, WindowSpec, validate_frame},
};

include!("compile/part_1.rs");

include!("compile/part_2.rs");

include!("compile/part_3.rs");

include!("compile/part_4.rs");

include!("compile/part_5.rs");
