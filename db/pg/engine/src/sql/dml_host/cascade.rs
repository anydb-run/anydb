//! Referential action execution (`CASCADE`, `SET NULL`, `SET DEFAULT`, `NO ACTION`)
//! routed through `DeleteExec` / `UpdateExec` and `RoutineTrampoline`.

use core::{
  cell::{Cell, OnceCell, RefCell},
  cmp::Ordering,
};
use std::rc::Rc;

use anydb_base::{
  ColId, OwnedDatum, PgDiag, SQLSTATE_FOREIGN_KEY_VIOLATION, SQLSTATE_STATEMENT_TOO_COMPLEX,
  TableId, TimeoutBudget,
};
use anydb_catalog::{FkAction, FkMatch, TableMeta};
use anydb_exec::{
  DataRow, DeleteCfg, DeleteExec, Predicate, ScalarExpr, UpdateCfg, UpdateExec, cmp_datum,
};
use anydb_expr::EvalEffect;
use anydb_pg_err::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_pg_sysview::{GucWrite, SequenceState};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi};
use anydb_spi_type::SqlType;
use anydb_store::TableStore;
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};

use super::{
  constraint::{
    IncomingFkCheck, LeafCascadeCursor, RefMatchReq, ResolvedIncomingFk, ref_match,
    resolve_ref_col_li,
  },
  host::{EmbedDmlHost, HostCfg, HostKind},
  run::{exec_context, input_type_li, pull_exec, reserve_row_id_li, values_exec},
  *,
};
use crate::{
  engine::{EmbedCatalog, EngineCtx, IncomingFk},
  pl_host::RoutineTrampoline,
  sql::{cold_boxed, diag::store_error_diag},
  tier2::{AfterTriggerState, GinPending},
};

mod bridge;

use bridge::OwnedCascadeBridge;

/// Maximum FK cascade nesting depth allowed per statement, matching PostgreSQL's
/// stack depth budget so deep valid chains complete on a 2 MiB stack while
/// pathological schemas fail cleanly.
pub(super) const MAX_CASCADE_DEPTH: usize = 256;

/// Identifies one `(parent_table, constraint, old_key, new_key, is_delete)`
/// cascade edge on the active recursion stack to break cyclic referential loops.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CascadeEdge {
  parent_table_id: TableId,
  fk_name: String,
  old_val_key: Vec<u8>,
  new_val_key: Option<Vec<u8>>,
  is_delete: bool,
}

/// Shared per-statement cascade recursion state.
#[derive(Default)]
pub(super) struct CascadeState {
  depth: usize,
  mutated_phys_id: HashSet<i64>,
  active_edge: HashSet<CascadeEdge>,
}

impl CascadeState {
  /// Returns `true` if a cascade step in this statement has mutated `phys_table_id`.
  #[inline]
  pub(super) fn has_mutated(&self, phys_table_id: i64) -> bool {
    self.mutated_phys_id.contains(&phys_table_id)
  }

  fn note_mutated(&mut self, phys_table_id: i64) {
    self.mutated_phys_id.insert(phys_table_id);
  }
}

/// RAII guard restoring `CascadeState` depth and active edge set on exit or error.
struct CascadeFrameGuard {
  state: Rc<RefCell<CascadeState>>,
  edge: CascadeEdge,
}

impl Drop for CascadeFrameGuard {
  fn drop(&mut self) {
    let mut state = self.state.borrow_mut();
    state.depth = state.depth.saturating_sub(1);
    state.active_edge.remove(&self.edge);
  }
}

type ResolvedIncomingVal<'a> = (&'a ResolvedIncomingFk, Vec<OwnedDatum>);

fn resolve_incoming_slot<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  parent: &TableMeta,
  incoming: &IncomingFk,
  slot: &'a mut Option<ResolvedIncomingFk>,
  old_row: &[(ColId, OwnedDatum)],
  new_row: Option<&[(ColId, OwnedDatum)]>,
) -> PgResult<Option<ResolvedIncomingVal<'a>>> {
  let resolved = match slot {
    Some(r) => r,
    None => slot.insert(ResolvedIncomingFk {
      ref_col_li: resolve_ref_col_li(bridge, parent, incoming)?,
      leaf_li: super::partition::collect_target_store_li(
        bridge,
        &incoming.child,
        handle_col(&incoming.child),
      )?,
    }),
  };
  let old_val_li: Vec<OwnedDatum> = resolved
    .ref_col_li
    .iter()
    .map(|col_id| col_value(old_row, *col_id))
    .collect();
  if old_val_li.iter().any(OwnedDatum::is_null) {
    return Ok(None);
  }
  if let Some(new_r) = new_row
    && resolved
      .ref_col_li
      .iter()
      .zip(&old_val_li)
      .all(|(col_id, old)| cmp_datum(&col_value(new_r, *col_id), old) == Ordering::Equal)
  {
    return Ok(None);
  }
  Ok(Some((resolved, old_val_li)))
}

/// Executes post-write referential actions (`CASCADE`, `SET NULL`,
/// `SET DEFAULT`) and `NO ACTION` validation for one deleted or re-keyed parent row.
pub(super) async fn apply_incoming_fk_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  bridge: &BridgeCtx<'_, B, P>,
  incoming_li: &[IncomingFk],
  cache: &mut [Option<ResolvedIncomingFk>],
  check: IncomingFkCheck<'_>,
  cascade_state: &Rc<RefCell<CascadeState>>,
) -> PgResult<()> {
  let IncomingFkCheck {
    parent,
    store_meta: _,
    old_row,
    new_row,
    self_handle,
  } = check;
  let is_delete = new_row.is_none();

  let fk_action = |inc: &IncomingFk| {
    if is_delete {
      inc.fk.on_delete
    } else {
      inc.fk.on_update
    }
  };

  // Pass 1: Execute CASCADE / SET NULL / SET DEFAULT actions.
  type LeafFkKey = (i64, String);
  let mut seen_leaf_fk: HashSet<LeafFkKey> = HashSet::default();
  for (idx, incoming) in incoming_li.iter().enumerate() {
    if incoming.fk.match_type == FkMatch::Partial {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "MATCH PARTIAL not yet implemented",
      ));
    }
    let action = fk_action(incoming);
    if !matches!(
      action,
      FkAction::Cascade | FkAction::SetNull | FkAction::SetDefault
    ) {
      continue;
    }
    let Some((resolved, old_val_li)) =
      resolve_incoming_slot(bridge, parent, incoming, &mut cache[idx], old_row, new_row)?
    else {
      continue;
    };
    let new_val_li = new_row.map(|new_r| {
      resolved
        .ref_col_li
        .iter()
        .map(|col_id| col_value(new_r, *col_id))
        .collect::<Vec<_>>()
    });

    let Some(old_val_key) =
      fk_cache::encode_fk_cache_val(parent, &resolved.ref_col_li, &old_val_li)
    else {
      continue;
    };
    let new_val_key = new_val_li
      .as_ref()
      .and_then(|vals| fk_cache::encode_fk_cache_val(parent, &resolved.ref_col_li, vals));
    let edge = CascadeEdge {
      parent_table_id: parent.table_id,
      fk_name: incoming.fk.name.to_string(),
      old_val_key,
      new_val_key,
      is_delete,
    };
    {
      let state = cascade_state.borrow();
      if state.active_edge.contains(&edge) {
        continue;
      }
      if state.depth >= MAX_CASCADE_DEPTH {
        return Err(pg_error(
          SQLSTATE_STATEMENT_TOO_COMPLEX,
          "foreign key cascade depth limit exceeded",
        ));
      }
    }

    let child_pk = target_pk_col_li(&incoming.child)?.map_or_else(Vec::new, <[ColId]>::to_vec);
    let child_store = TableStore::new(incoming.child.clone(), handle_col(&incoming.child))
      .map_err(store_error_diag)?;
    let child_full = child_store.full_projection();
    let mut out_ty = input_type_li(&incoming.child, &child_full);
    if child_pk.is_empty() {
      out_ty.push(SqlType::Int8);
    }
    let (op_spec, where_pred) = build_cascade_op_spec(
      &incoming.fk.col_li,
      &child_full,
      action,
      &old_val_li,
      new_val_li.as_deref(),
    )?;
    let mut _guard: Option<CascadeFrameGuard> = None;
    for (_, leaf_meta, leaf_store) in &resolved.leaf_li {
      if !seen_leaf_fk.insert((leaf_meta.phys_table_id, edge.fk_name.clone())) {
        continue;
      }
      let mut probe = LeafCascadeCursor::new(
        &incoming.child,
        leaf_meta,
        leaf_store,
        &incoming.fk.col_li,
        &old_val_li,
      )?;
      while let Some(found) = {
        let mut txn = bridge.txn.lease().map_err(store_error_diag)?;
        probe.next_page(&mut txn).await?
      } {
        let mut matched_rows = Vec::with_capacity(found.len());
        for (handle, val_li) in found {
          let remapped = remap_row_if_needed(leaf_meta, &incoming.child, &val_li);
          let mut row: DataRow = child_full
            .iter()
            .map(|cid| col_value(&remapped, *cid))
            .collect();
          if child_pk.is_empty() {
            row.push(super::scan::handle_datum(&handle));
          }
          matched_rows.push(row);
        }
        if matched_rows.is_empty() {
          continue;
        }
        if _guard.is_none() {
          let mut state = cascade_state.borrow_mut();
          state.depth = state.depth.saturating_add(1);
          state.active_edge.insert(edge.clone());
          _guard = Some(CascadeFrameGuard {
            state: Rc::clone(cascade_state),
            edge: edge.clone(),
          });
        }
        cascade_state
          .borrow_mut()
          .note_mutated(leaf_meta.phys_table_id);

        let action_spec = CascadeActionSpec {
          child_meta: incoming.child.clone(),
          child_full: child_full.clone(),
          child_pk: child_pk.clone(),
          out_ty: out_ty.clone(),
          matched_rows,
          target_col_li: match op_spec {
            CascadeOpSpec::Delete => Vec::new(),
            _ => incoming.fk.col_li.clone(),
          },
          op: op_spec.clone(),
          where_pred: where_pred.clone(),
        };
        let owned = OwnedCascadeBridge::from_bridge(bridge);
        let shared_state = Rc::clone(cascade_state);
        bridge
          .trampoline
          .run_boxed(cold_boxed(move || async move {
            run_cascade_action(&owned.as_bridge(), action_spec, shared_state).await
          }))
          .await?;
      }
    }
  }

  // Pass 2: Enforce immediate `NO ACTION` constraints after cascades ran.
  let mut txn = None;
  for (idx, incoming) in incoming_li.iter().enumerate() {
    if fk_action(incoming) != FkAction::NoAction {
      continue;
    }
    let Some((resolved, old_val_li)) =
      resolve_incoming_slot(bridge, parent, incoming, &mut cache[idx], old_row, new_row)?
    else {
      continue;
    };
    let txn_guard = match txn.as_mut() {
      Some(guard) => guard,
      None => txn.insert(bridge.txn.lease().map_err(store_error_diag)?),
    };
    let exclude = (incoming.child.table_id == parent.table_id && is_delete)
      .then_some(self_handle)
      .flatten();
    for (_, leaf_meta, store) in &resolved.leaf_li {
      let req = RefMatchReq {
        ref_meta: &incoming.child,
        child_meta: leaf_meta,
        store,
        ref_col_li: &incoming.fk.col_li,
        fk_val_li: &old_val_li,
        exclude_handle: exclude,
      };
      if ref_match(txn_guard, req).await?.is_some() {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_FOREIGN_KEY_VIOLATION,
            format!(
              "update or delete on table \"{}\" violates foreign key constraint \"{}\" on table \"{}\"",
              parent.name.as_str(), incoming.fk.name.as_str(), incoming.child.name.as_str()
            ),
          )
          .with_table(parent.name.as_str())
          .with_constraint(incoming.fk.name.as_str()),
        ));
      }
    }
  }
  Ok(())
}

#[derive(Clone)]
enum CascadeOpSpec {
  Delete,
  Update(CascadeSet),
}

#[derive(Clone)]
enum CascadeSet {
  Assign(Vec<(usize, ScalarExpr)>),
  Default(Vec<usize>),
}

struct CascadeActionSpec {
  child_meta: TableMeta,
  child_full: Vec<ColId>,
  child_pk: Vec<ColId>,
  out_ty: Vec<SqlType>,
  matched_rows: Vec<DataRow>,
  target_col_li: Vec<ColId>,
  op: CascadeOpSpec,
  where_pred: Predicate,
}

fn build_cascade_op_spec(
  fk_col_li: &[ColId],
  child_full: &[ColId],
  action: FkAction,
  old_val_li: &[OwnedDatum],
  new_val_li: Option<&[OwnedDatum]>,
) -> PgResult<(CascadeOpSpec, Predicate)> {
  let len = fk_col_li.len();
  if old_val_li.len() != len || new_val_li.is_some_and(|v| v.len() != len) {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "foreign key parent column is missing",
    ));
  }
  let mut op = match action {
    FkAction::Cascade if new_val_li.is_none() => CascadeOpSpec::Delete,
    FkAction::Cascade | FkAction::SetNull => {
      CascadeOpSpec::Update(CascadeSet::Assign(Vec::with_capacity(len)))
    }
    FkAction::SetDefault => CascadeOpSpec::Update(CascadeSet::Default(Vec::with_capacity(len))),
    FkAction::NoAction | FkAction::Restrict => {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "unexpected non-mutating FK action in cascade",
      ));
    }
  };
  // Discover candidates at the statement snapshot, then check the entire
  // old key under lock before evaluating assignments, including defaults.
  let mut pred_li = Vec::with_capacity(len);
  for (idx, &col_id) in fk_col_li.iter().enumerate() {
    let Some(slot) = child_full.iter().position(|c| *c == col_id) else {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "foreign key child column is missing",
      ));
    };
    pred_li.push(Predicate::eq_col(slot, old_val_li[idx].clone()));
    match &mut op {
      CascadeOpSpec::Delete => {}
      CascadeOpSpec::Update(CascadeSet::Default(slot_li)) => slot_li.push(slot),
      CascadeOpSpec::Update(CascadeSet::Assign(set_li)) => {
        let value = match new_val_li {
          Some(values) if action == FkAction::Cascade => values[idx].clone(),
          _ => OwnedDatum::Null,
        };
        set_li.push((slot, ScalarExpr::Const(value)));
      }
    }
  }
  Ok((op, Predicate::And(pred_li)))
}

async fn run_cascade_action<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  spec: CascadeActionSpec,
  cascade_state: Rc<RefCell<CascadeState>>,
) -> PgResult<()> {
  let CascadeActionSpec {
    child_meta,
    child_full,
    child_pk,
    out_ty,
    matched_rows,
    target_col_li,
    op,
    where_pred,
  } = spec;
  let kind = match op {
    CascadeOpSpec::Delete => HostKind::Delete,
    _ => HostKind::Update,
  };
  let row_id_li = if kind == HostKind::Update
    && child_pk.is_empty()
    && bridge
      .engine
      .tier2
      .is_partitioned(child_meta.org_id, child_meta.db_id, child_meta.table_id)
  {
    reserve_row_id_li(bridge, &child_meta, matched_rows.len()).await?
  } else {
    Vec::new()
  };
  let handle = handle_col(&child_meta);
  let cfg = HostCfg {
    full_proj: child_full.clone(),
    table: child_meta.clone(),
    kind,
    target_col_li,
    conflict_update_col_li: Vec::new(),
    row_id_li,
    defer_autoid: false,
  };
  let mut host = EmbedDmlHost::new_with_cascade(bridge, cfg, cascade_state);
  let store = TableStore::new(child_meta, handle).map_err(store_error_diag)?;
  let input = values_exec(out_ty, matched_rows);
  let txn = bridge.txn.clone();
  let mut ctx = exec_context(bridge, None);
  if let CascadeOpSpec::Update(assignment) = op {
    let cfg = UpdateCfg {
      projection: child_full,
      pk_col_li: child_pk,
      out_ty: Vec::new(),
      where_pred: Some(where_pred),
    };
    let exec = UpdateExec::new(store, txn, input, cfg).map_err(exec_diag)?;
    let mut exec = match assignment {
      CascadeSet::Assign(set_li) => exec.with_assignment_li(set_li),
      CascadeSet::Default(slot_li) => exec.with_default_assignment_li(slot_li),
    };
    let _ = pull_exec(&mut exec, &mut host, &mut ctx).await?;
  } else {
    let cfg = DeleteCfg {
      projection: child_full,
      pk_col_li: child_pk,
      out_ty: Vec::new(),
      where_pred: Some(where_pred),
    };
    let mut exec = DeleteExec::new(store, txn, input, cfg);
    let _ = pull_exec(&mut exec, &mut host, &mut ctx).await?;
  }
  Ok(())
}
