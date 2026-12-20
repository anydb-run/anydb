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
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::{
  AggFunc, AggregateNode, ConflictAction, FrameBoundKind, HierarchyPlan, JoinNode, MergeActionPlan,
  PlanId, PlanIr, PlanNode, PlanRef, SequencePlan, Slot, SortKey, SubqueryKind, SubqueryRef,
  WindowFrame, WindowFunc, WindowItem, WindowNode,
  ir::ScanOrder,
  opt::{
    DagRuntimeStat, decorrelate_subqueries,
    order::{SortContract, resolve_sort},
    splitter::conjunct_li,
  },
};
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{JoinKind as AstJoinKind, NullOrder, SetOpKind};
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use ihash::{HashMap, HashSet};

use crate::{
  aggregate::{AggOrderKey, AggSpec, AggregateExec, PartialAggLayout},
  chunk::DataRow,
  context::dialect_policy,
  error::{Error, Result},
  eval::{
    EvalEnv, EvalScratch, OuterRowCell, SlotValue, SubqueryCell, SysEvalHost, SysViewHostSpi,
    eval_expr_env, next_plan_seq,
  },
  expr::{BoundScalar, Predicate, ScalarExpr, SlotLane},
  hierarchy::{HierarchyCfg, HierarchyExec, SiblingKey},
  operator::{
    CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec, CorrelatedSubqueryPlan,
    CorrelatedSubquerySpec, CteExec, DecorrelatedExists, DecorrelatedIn, DecorrelatedQuantified,
    DecorrelatedScalarAgg, DeltaExec, DistinctExec, FilterExec, HashJoinExec, JoinKind,
    LateralJoinCfg, LateralJoinExec, LimitExec, OuterKeyExpr, PhysExec, PkExistsProbe, PkKeySource,
    PkLookupJoinCfg, PkLookupJoinExec, ProjectExec, RecursiveCteExec, SetOpExec, SingleRowExec,
    SortKeySpec, SortedExec, SubqueryExec, SubqueryPlan, ValuesExec, default_null_order,
    direct_col_slot,
  },
  scan::{
    IndexMergeExec, ScanExec, TableScanExec, column_info_of, column_ty, datum_to_i64,
    index_scan_col_li, pk_col_li,
  },
  sequence::{SequenceExec, SequenceMeta, SequenceState},
  spill::{HioSpillDevice, SpillBackend, SpillManager},
  window::{FrameBound, FrameSpec, WindowExec, WindowFuncSpec, WindowSpec, validate_frame},
};

include!("compile/entry.rs");

include!("compile/lower/construct.rs");

include!("compile/lower/build.rs");

include!("compile/lower/build_proj.rs");

include!("compile/lower/sample.rs");

include!("compile/aggregate.rs");

include!("compile/oracle.rs");

include!("compile/join.rs");

include!("compile/lateral.rs");

include!("compile/expr/core.rs");

include!("compile/expr/correlated.rs");

include!("compile/expr/correlated_in.rs");

include!("compile/expr/decorrelate.rs");

include!("compile/expr/helper.rs");

include!("compile/util/expr.rs");

include!("compile/util/plan.rs");

include!("compile/util/const.rs");

include!("compile/dag.rs");
