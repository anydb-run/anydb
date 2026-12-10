//! Lowering of a bound [`PlanIr`] into a [`PhysExec`] pipeline.
//!
//! Storage-backed leaves (TiKV DAG, point get, index lookup, system scan,
//! DML and `ANALYZE`) need a live keyspace handle, so the caller supplies a
//! [`LeafBuilder`]. Every pure operator — scan wrappers, filters, projections,
//! aggregation with grouping sets, windows, sorts (including top-N), joins,
//! set operations and lateral subqueries — is lowered here.

use core::{cell::RefCell, marker::PhantomData, slice::from_ref};
use std::{
  env,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_base::{OwnedDatum, SqlType};
use anydb_expr::{BinaryOp, EvalEffect, ExprId, ExprNode, FuncId};
use anydb_kv::{TiKvClient, KvClient};
use anydb_plan::{
  AggFunc, AggregateNode, ConflictAction, FrameBoundKind, HierarchyPlan, JoinNode, MergeActionPlan,
  PlanId, PlanIr, PlanNode, PlanRef, SequencePlan, Slot, SortKey, SubqueryKind, SubqueryRef,
  TableFunc, TableFuncNode, WindowFrame, WindowFunc, WindowItem, WindowNode, opt::DagRuntimeStat,
};
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{JoinKind as AstJoinKind, NullOrder, SetOpKind};
use ihash::{HashMap, HashSet};

use crate::{
  aggregate::{AggOrderKey, AggSpec, AggregateExec},
  chunk::DataRow,
  context::dialect_policy,
  error::{Error, Result},
  eval::{
    EvalEnv, EvalScratch, OuterRowCell, SlotValue, SubqueryCell, SysEvalHost, SysViewHostSpi,
    eval_expr_env, next_plan_seq,
  },
  expr::{Predicate, ScalarExpr, SlotLane},
  hierarchy::{HierarchyCfg, HierarchyExec, SiblingKey},
  operator::{
    CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec, CorrelatedSubqueryPlan,
    CorrelatedSubquerySpec, CteExec, DecorrelatedExists, DecorrelatedScalarAgg, DeltaExec,
    DistinctExec, FilterExec, HashJoinExec, JoinKind, LateralFactory, LateralJoinExec, LimitExec,
    OuterKeyExpr, PhysExec, PkKeySource, PkLookupJoinCfg, PkLookupJoinExec, ProjectExec,
    RecursiveCteExec, RecursiveFactory, SetOpExec, SingleRowExec, SortKeySpec, SortedExec,
    SubqueryExec, SubqueryFactory, SubqueryPlan, ValuesExec, default_null_order,
  },
  scan::{
    ScanExec, TableScanExec, column_info_of, column_ty, datum_to_i64, index_scan_col_li, pk_col_li,
  },
  sequence::{SequenceExec, SequenceMeta, SequenceState},
  spill::{HioSpillDevice, SpillBackend, SpillManager},
  window::{FrameBound, FrameSpec, WindowExec, WindowFuncSpec, WindowSpec, validate_frame},
};

include!("compile/entry.rs");

include!("compile/lower.rs");

include!("compile/aggregate.rs");

include!("compile/oracle.rs");

include!("compile/join.rs");

include!("compile/lateral.rs");

include!("compile/expr.rs");

include!("compile/util.rs");

include!("compile/dag.rs");
