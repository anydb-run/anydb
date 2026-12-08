//! Unified DML executor: `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`,
//! constraints, pessimistic row locking, triggers, partition routing & GIN sync.

use core::{
  cell::RefCell,
  cmp::Ordering,
  fmt::Write as _,
  ops::Range,
  slice::from_ref,
  str::{FromStr, from_utf8},
};
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{
  ColId, LockStrength as ParserLockStrength, LockStrength as StoreLockStrength, LockWait,
  OwnedDatum, SqlArray, SqlArrayBuilder, SqlDecimal, SqlType, TableId, TimeoutBudget, Tso, strinc,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, DatabaseMeta, EnumTypeMeta, GeneratedKind, IndexKind, IndexMeta,
  SchemaFence, TableMeta,
};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  DataRow, Error as AnyDbExecError, EvalEnv, EvalScratch, SlotValue, cmp_datum,
  copy_to_text_row_li, dialect_policy, eval_expr_env, eval_expr_with_env, expr_subquery_li,
  plan_uses_outer, predicate_holds_env,
};
use anydb_expr::{Error as AnyDbExprError, ExprId, ExprNode, FuncId};
use anydb_index::{
  Handle, IndexEntry, IndexKeyBuf, IndexSpec, Row as IndexRow, encode_key_col_into,
  index_prefix_into,
};
use anydb_parser::{CopyOption, CopyValue, Node, Stmt, parse};
use anydb_partition::PartValue;
use anydb_pg_err::{
  PgDiag, PgErr, SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
  SQLSTATE_STRING_DATA_RIGHT_TRUNCATION, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, PgResult, datum_matches, decode_pg_array_text, encode_datum_binary,
  pg_error,
};
use anydb_plan::{
  BindContext, ConflictAction, CopyNode, DeleteNode, ForeignKey, InsertNode, MergeActionPlan,
  MergeNode, MergeWhenPlan, PlanId, PlanIr, PlanNode, PlanRef, ReturningOldNew, RoleContext,
  SubqueryKind, SystemColumn, UpdateNode,
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::MergeMatch;
use anydb_store::{SqlTxn, TableStore, encode_row};
use anydb_sysview::PgSysViewProvider;
use anydb_trigger::{Action, Event, RowImage, Timing, TransitionCapture, TriggerMeta};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use itoa::Buffer;

use super::{
  exec_bridge::{
    BridgeCtx, PgHost, assignment_li, build_sys_host_for_part, col_ref_li, encode_pk_handle,
    exec_diag, execute_query_plan, execute_query_plan_outer, expr_ref_li, extract_dml_pk_range_li,
    extract_pk_point_handle_li, flush_exec_host, from_row_image, handle_col, internal, pk_col_li,
    prepare_exec_host, row_handle_for_insert, select_dml_secondary_index, store_diag, to_row_image,
  },
  pinned, util,
};
use crate::{
  engine::{DEFAULT_SCHEMA_ID, EngineCtx, auto_id_key_for_column},
  pl_host::{PlMemTable, PlSessionHost},
  tier2::{
    AfterRowReq, BeforeRowReq, GinPending, HioSpill, StmtTriggerReq, Tier2State,
    datum_to_part_value, recompute_generated_with_host,
  },
};

mod auto_id;
mod conflict;
mod constraint;
mod copy;
mod default;
mod delete;
mod encode;
mod insert;
mod merge;
mod partition;
mod pl_host_bridge;
mod returning;
mod target;
mod trigger;
mod update;
mod util_bridge;

use auto_id::{alloc_auto_id, rollback_auto_id, value_of_kind};
use conflict::{
  ConflictProbe, UpdateProbe, check_insert_partial_unique, check_update_partial_unique,
  find_conflict, find_update_conflict, has_partial_unique,
};
pub(crate) use constraint::validate_fast_update_row;
use constraint::{ValidateReq, validate_row_constraint};
use copy::run_copy;
use default::apply_default_li;
use delete::run_delete;
pub(crate) use encode::{coerce_for_column, col_pos_map, remap_row_if_needed};
use encode::{
  col_set, col_value, full_row, remap_col_li, row_value_li, same_col_set, value_row_eq,
};
use insert::{InsertReq, run_insert};
use merge::run_merge;
use partition::{collect_target_store_li, resolve_target_partition};
use pl_host_bridge::{PlHostBaseline, PlHostBuildReq, build_pl_host_scoped, flush_pl_host_scoped};
pub(crate) use pl_host_bridge::{build_pl_host, flush_pl_host};
pub(crate) use returning::append_sys_col;
use returning::{ReturningReq, combine_extra_row_li, returning_row};
use target::{LockRefreshReq, TargetFetchReq, load_dml_target_row_li, lock_and_refresh_dml_row};
use trigger::{AfterRowPending, flush_after_row_li};
use update::run_update;
use util_bridge::{
  check_abort, command_tag, eval_expr_with_refill, needs_pl_host, store_lock_strength, table_fk_li,
  table_identity, value_row_li,
};

const SCAN_LIMIT: u32 = u32::MAX;
const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";
const SQLSTATE_FOREIGN_KEY_VIOLATION: &str = "23503";
const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";
const SQLSTATE_CHECK_VIOLATION: &str = "23514";

/// Framed `COPY TO STDOUT` byte stream carried out of DML execution.
#[derive(Debug, Clone)]
pub(crate) struct CopyOutPayload {
  pub binary: bool,
  pub col_format_li: Vec<FormatCode>,
  pub chunk_li: Vec<Vec<u8>>,
}

/// Pending `COPY FROM STDIN` input stream.
#[derive(Debug, Clone)]
pub(crate) struct CopyInPayload {
  /// Parameterized `INSERT` that consumes one decoded source row.
  pub insert_sql: String,
  /// Whether the client sends a binary `PGCOPY` stream.
  pub binary: bool,
  /// Text field separator; unused for binary streams.
  pub delimiter: u8,
  /// Number of input columns.
  pub col_cnt: usize,
}

struct DmlExecCtx<'a> {
  pub(super) bridge: &'a BridgeCtx<'a>,
  pub(super) plan: &'a PlanIr,
  pub(super) plan_ref: &'a PlanRef<'a>,
  pub(super) slot: &'a SlotValue,
  pub(super) sys_host: Option<&'a PgHost>,
  pub(super) param_li: &'a [OwnedDatum],
}

/// Output of one DML or `COPY` execution.
#[derive(Default)]
pub(crate) struct DmlOut {
  pub row_li: Vec<DataRow>,
  pub affected_cnt: usize,
  pub tag: String,
  pub auto_id_fetch_cnt: u64,
  pub copy_out: Option<CopyOutPayload>,
  pub copy_in: Option<CopyInPayload>,
}

/// Evaluation environment pinned to the statement timestamp.
///
/// Every DML predicate and assignment must observe the same `now()` as the
/// index bounds and projections of its statement.
pub(super) fn dml_eval_env<'a>(
  sys_host: Option<&'a PgHost>,
  now_micro: i64,
) -> EvalEnv<'a, PgSysViewProvider> {
  EvalEnv {
    host: sys_host,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(now_micro),
    effect: sys_host.and_then(|host| host.effect()),
  }
}

/// Narrows a transaction timestamp to the 32-bit `xid` reported by `RETURNING`.
pub(super) fn txn_xid(txn: &SqlTxn) -> u32 {
  u32::try_from(txn.start_ts() & u64::from(u32::MAX))
    .unwrap_or(u32::MAX)
    .max(1)
}

/// Configuration for building one synchronous PL/pgSQL host.
#[derive(Clone, Copy)]
pub(crate) struct PlHostCfg {
  /// Whether to load every row of the database tables.
  pub full_snapshot: bool,
  /// Statement budget forwarded to catalog reads and sequence refills.
  pub budget: TimeoutBudget,
  /// Statement timestamp shared by every host expression.
  pub now_micro: i64,
}

/// Executes `INSERT`, `UPDATE`, `DELETE`, `MERGE`, or `COPY` plans.
pub(crate) async fn run_dml(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  root: PlanId,
  param_li: &[OwnedDatum],
  defer_autoid: bool,
  raw_sql: &str,
) -> PgResult<DmlOut> {
  if root == plan.root() {
    super::exec_bridge::check_plan_table_priv(bridge.engine, bridge.auth, bridge.catalog, plan)?;
  }
  let Some(node) = plan.node(root).cloned() else {
    return Err(internal("plan node is missing"));
  };
  // A data-modifying CTE attached to a DML root runs before the main
  // statement, exactly like the query path's pre-pass.
  if root == plan.root() {
    for &(cte_plan, _) in &plan.dml_cte_li {
      if cte_plan == root {
        continue;
      }
      Box::pin(run_dml(bridge, plan, cte_plan, param_li, false, "")).await?;
    }
  }
  let plan_ref = PlanIr::as_ref(plan);
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  };
  let (ext_pl_host, sys_host) = pinned(|| prepare_exec_host(bridge, &plan_ref)).await?;
  let out = match node {
    PlanNode::Insert(insert) => {
      Box::pin(run_insert(InsertReq {
        bridge,
        plan,
        plan_ref: &plan_ref,
        slot: &slot,
        sys_host: sys_host.as_deref(),
        param_li,
        insert: &insert,
        defer_autoid,
      }))
      .await
    }
    PlanNode::Update(update) => {
      Box::pin(run_update(
        DmlExecCtx {
          bridge,
          plan,
          plan_ref: &plan_ref,
          slot: &slot,
          sys_host: sys_host.as_deref(),
          param_li,
        },
        &update,
      ))
      .await
    }
    PlanNode::Delete(delete) => {
      Box::pin(run_delete(
        DmlExecCtx {
          bridge,
          plan,
          plan_ref: &plan_ref,
          slot: &slot,
          sys_host: sys_host.as_deref(),
          param_li,
        },
        &delete,
      ))
      .await
    }
    PlanNode::Merge(merge) => {
      Box::pin(run_merge(bridge, plan, &plan_ref, &slot, param_li, &merge)).await
    }
    PlanNode::Copy(copy) => {
      Box::pin(run_copy(bridge, plan, &plan_ref, param_li, &copy, raw_sql)).await
    }
    _ => Err(internal("unexpected DML node")),
  }?;
  // Release the system host (which keeps a clone of the PL host cell) before
  // flushing, otherwise the staged SPI write set is dropped silently.
  drop(sys_host);
  pinned(|| flush_exec_host(bridge, ext_pl_host)).await?;
  Ok(out)
}

/// Returns a slot whose subquery results are pre-evaluated for one filter.
///
/// DML filters run outside the generic query pipeline, so an uncorrelated
/// `WHERE col = (SELECT ...)` needs its subquery result published here.
pub(super) async fn slot_with_subquery_li(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  expr: Option<ExprId>,
  param_li: &[OwnedDatum],
) -> PgResult<SlotValue> {
  let mut out = slot.clone();
  if let Some(expr) = expr {
    let subquery_li = subquery_value_li(bridge, plan, plan_ref, &[expr], param_li, None).await?;
    if !subquery_li.is_empty() {
      out.subquery_li = subquery_li;
    }
  }
  Ok(out)
}

/// Pre-evaluates the subqueries of one `RETURNING` expression range.
pub(super) async fn slot_with_range_subquery_li(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  range: Range<u32>,
  param_li: &[OwnedDatum],
) -> PgResult<SlotValue> {
  let expr_li = plan_ref
    .expr_ref_li
    .get(range.start as usize..range.end as usize)
    .unwrap_or_default();
  let subquery_li = subquery_value_li(bridge, plan, plan_ref, expr_li, param_li, None).await?;
  let mut out = slot.clone();
  if !subquery_li.is_empty() {
    out.subquery_li = subquery_li;
  }
  Ok(out)
}

/// Evaluates every subquery reachable from `expr_li` into a slot vector.
///
/// The DML executor evaluates assignment expressions directly, outside the
/// generic query pipeline, so it must pre-compute their subquery slots. A
/// subquery that reads the row being written is evaluated with `outer_row`
/// bound; without one such a subquery would silently read `NULL` columns.
pub(super) async fn subquery_value_li(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  expr_li: &[ExprId],
  param_li: &[OwnedDatum],
  outer_row: Option<&[OwnedDatum]>,
) -> PgResult<Vec<OwnedDatum>> {
  let mut out: Vec<OwnedDatum> = Vec::new();
  for &expr in expr_li {
    for reference in expr_subquery_li(plan_ref, expr) {
      if outer_row.is_none() && plan_uses_outer(plan_ref, reference.plan) {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "correlated subquery needs an enclosing DML row",
        ));
      }
      let row_li = match outer_row {
        Some(row) => {
          execute_query_plan_outer(
            bridge,
            plan,
            param_li.to_vec(),
            reference.plan,
            row.to_vec(),
          )
          .await?
        }
        None => {
          execute_query_plan(bridge, plan, param_li.to_vec(), Some(reference.plan), None).await?
        }
      };
      let value = match reference.kind {
        SubqueryKind::Scalar => {
          if row_li.len() > 1 {
            return Err(pg_error(
              SQLSTATE_CARDINALITY_VIOLATION,
              "more than one row returned by a subquery used as an expression",
            ));
          }
          row_li
            .first()
            .and_then(|row| row.first())
            .cloned()
            .unwrap_or(OwnedDatum::Null)
        }
        SubqueryKind::Exists => OwnedDatum::Bool(!row_li.is_empty()),
        SubqueryKind::Array => {
          let item_li: Vec<OwnedDatum> = row_li
            .iter()
            .map(|row| row.first().cloned().unwrap_or(OwnedDatum::Null))
            .collect();
          OwnedDatum::Array(
            SqlArray::from_owned_slice(reference.elem_ty, &item_li)
              .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cannot build subquery array"))?,
          )
        }
        _ => {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "subquery form in a DML assignment",
          ));
        }
      };
      let index = reference.plan.index();
      if out.len() <= index {
        out.resize(index.saturating_add(1), OwnedDatum::Null);
      }
      out[index] = value;
    }
  }
  Ok(out)
}

/// Inputs for evaluating one expression range against an enclosing DML row.
pub(super) struct OuterSlotReq<'a> {
  pub(super) base: &'a SlotValue,
  pub(super) expr_li: &'a [ExprId],
  pub(super) outer_row: &'a [OwnedDatum],
}

/// Fills the subquery slots of one expression range for one enclosing row.
///
/// The caller must release the transaction guard before awaiting this helper,
/// because compiling the subquery locks the same transaction.
pub(super) async fn slot_with_outer_row(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  req: OuterSlotReq<'_>,
  param_li: &[OwnedDatum],
) -> PgResult<SlotValue> {
  let OuterSlotReq {
    base,
    expr_li,
    outer_row,
  } = req;
  let mut out = base.clone();
  out.subquery_li =
    subquery_value_li(bridge, plan, plan_ref, expr_li, param_li, Some(outer_row)).await?;
  Ok(out)
}

/// Whether any subquery reachable from `expr_li` reads an enclosing row.
pub(super) fn subquery_uses_outer(plan_ref: &PlanRef<'_>, expr_li: &[ExprId]) -> bool {
  expr_li.iter().any(|&expr| {
    expr_subquery_li(plan_ref, expr)
      .iter()
      .any(|reference| plan_uses_outer(plan_ref, reference.plan))
  })
}
